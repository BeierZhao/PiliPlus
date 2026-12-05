import 'dart:async';

import 'package:PiliPlus/http/browser_ua.dart';
import 'package:PiliPlus/http/constants.dart';
import 'package:PiliPlus/models/common/video/cdn_type.dart';
import 'package:PiliPlus/utils/video_utils.dart';
import 'package:dio/dio.dart';
import 'package:flutter/foundation.dart' show kDebugMode, debugPrint;

/// 一个可用的播放地址组合：同一个 CDN 节点上的视频流和音频流
class CdnCandidate {
  const CdnCandidate({
    required this.service,
    required this.video,
    this.audio,
  });

  final CDNService service;
  final String video;
  final String? audio;

  String get name => service == CDNService.backupUrl ? '默认节点' : service.name;

  @override
  String toString() => 'CdnCandidate(${service.name}, $video)';
}

/// 自动 CDN：生成候选节点，并在播放前并发测速排序
abstract final class CdnSelector {
  /// 海外节点在前，内地节点在后；排序最终以测速结果为准
  static const _services = [
    CDNService.cosov,
    CDNService.aliov,
    CDNService.hwov,
    CDNService.hk_bcache,
    CDNService.akamai,
    CDNService.ali,
    CDNService.cos,
    CDNService.hw,
    CDNService.hw_08c,
    CDNService.coso1,
  ];

  /// 每个节点下载的测速数据量
  static const _probeBytes = 256 * 1024;

  /// 单个节点的测速上限
  static const _probeTimeout = Duration(seconds: 2);

  /// 第一个节点测完后，再等其他节点多久
  static const _grace = Duration(milliseconds: 300);

  static Dio? _dio;
  static Dio get _client => _dio ??= Dio(
    BaseOptions(
      connectTimeout: _probeTimeout,
      receiveTimeout: _probeTimeout,
      headers: {
        'user-agent': BrowserUa.pc,
        'referer': HttpString.baseUrl,
      },
    ),
  );

  /// 第一个候选是接口原始地址（等同于“备用URL”），其余为换域名后的地址
  static List<CdnCandidate> build(
    Iterable<String> videoUrls,
    Iterable<String>? audioUrls,
  ) {
    if (videoUrls.isEmpty) return const [];
    final hasAudio = audioUrls != null && audioUrls.isNotEmpty;
    // Akamai 地址有自己的签名，只有接口返回了 Akamai 地址时才可用
    final hasAkamai = videoUrls.any(
      (url) => Uri.tryParse(url)?.host == CDNService.akamai.host,
    );

    final result = <CdnCandidate>[];
    final seen = <String>{};
    for (final service in [CDNService.backupUrl, ..._services]) {
      if (service == CDNService.akamai && !hasAkamai) continue;
      final String video;
      final String? audio;
      try {
        video = VideoUtils.getCdnUrl(videoUrls, defaultCDNService: service);
        audio = hasAudio
            ? VideoUtils.getCdnUrl(
                audioUrls,
                defaultCDNService: service,
                isAudio: true,
              )
            : null;
      } catch (_) {
        continue;
      }
      if (seen.add(video)) {
        result.add(CdnCandidate(service: service, video: video, audio: audio));
      }
    }
    return result;
  }

  /// 并发向每个候选请求前 [_probeBytes] 字节，按完成时间排序。
  /// 测完的节点按耗时排在前面；没测完（慢）的节点保持原顺序居中；
  /// 出错（403、连不上等）的节点排在最后。
  static Future<List<CdnCandidate>> rank(List<CdnCandidate> candidates) async {
    if (candidates.length < 2) return candidates;

    final stopwatch = Stopwatch()..start();
    final tokens = List.generate(candidates.length, (_) => CancelToken());
    final times = List<int?>.filled(candidates.length, null);
    final failed = List<bool>.filled(candidates.length, false);
    final firstDone = Completer<void>();
    var settled = false;

    final probes = <Future<void>>[
      for (var i = 0; i < candidates.length; i++)
        _probe(candidates[i].video, tokens[i], stopwatch).then((time) {
          // 测速结束后被取消的请求不算失败
          if (settled) return;
          times[i] = time;
          failed[i] = time == null;
          if (time != null && !firstDone.isCompleted) firstDone.complete();
        }),
    ];
    final allDone = Future.wait(probes);

    await Future.any([
      allDone,
      firstDone.future.then(
        (_) => Future.any([allDone, Future.delayed(_grace)]),
      ),
      Future.delayed(_probeTimeout),
    ]);
    settled = true;
    for (final token in tokens) {
      token.cancel();
    }

    // 0：测完，1：没测完，2：出错
    int group(int i) => times[i] != null ? 0 : (failed[i] ? 2 : 1);
    final order = List.generate(candidates.length, (i) => i)
      ..sort((a, b) {
        final ga = group(a), gb = group(b);
        if (ga != gb) return ga.compareTo(gb);
        if (ga == 0) return times[a]!.compareTo(times[b]!);
        return a.compareTo(b);
      });

    if (kDebugMode) {
      String label(int i) => switch (group(i)) {
        0 => '${times[i]! ~/ 1000}ms',
        1 => 'slow',
        _ => 'failed',
      };
      debugPrint(
        'CdnSelector: ${[for (final i in order) '${candidates[i].name}=${label(i)}'].join(', ')}',
      );
    }
    return [for (final i in order) candidates[i]];
  }

  /// 返回下载完成时的耗时（微秒），失败返回 null
  static Future<int?> _probe(
    String url,
    CancelToken token,
    Stopwatch stopwatch,
  ) async {
    try {
      final response = await _client.get<ResponseBody>(
        url,
        cancelToken: token,
        options: Options(
          responseType: ResponseType.stream,
          headers: {'range': 'bytes=0-${_probeBytes - 1}'},
        ),
      );
      int received = 0;
      await for (final chunk in response.data!.stream) {
        received += chunk.length;
        if (received >= _probeBytes) break;
      }
      if (received == 0) return null;
      return stopwatch.elapsedMicroseconds;
    } catch (_) {
      return null;
    } finally {
      token.cancel();
    }
  }
}
