import 'package:PiliPlus/utils/cdn_selector.dart';
import 'package:PiliPlus/utils/path_utils.dart';
import 'package:path/path.dart' as path;

sealed class DataSource {
  final String videoSource;
  final String? audioSource;

  DataSource({
    required this.videoSource,
    required this.audioSource,
  });
}

class NetworkSource extends DataSource {
  NetworkSource({
    required super.videoSource,
    required super.audioSource,
    this.cdnCandidates,
    this.cdnIndex = 0,
  });

  /// 自动 CDN 模式下按测速排序的候选节点，[cdnIndex] 为当前使用的节点
  final List<CdnCandidate>? cdnCandidates;
  final int cdnIndex;

  /// 换到下一个候选节点，没有可用节点时返回 null
  NetworkSource? nextCdn() {
    final candidates = cdnCandidates;
    if (candidates == null || cdnIndex + 1 >= candidates.length) return null;
    final next = candidates[cdnIndex + 1];
    return NetworkSource(
      videoSource: next.video,
      audioSource: next.audio ?? audioSource,
      cdnCandidates: candidates,
      cdnIndex: cdnIndex + 1,
    );
  }

  bool get hasNextCdn =>
      cdnCandidates != null && cdnIndex + 1 < cdnCandidates!.length;

  CdnCandidate? get currentCdn => cdnCandidates?[cdnIndex];
}

class FileSource extends DataSource {
  final String dir;
  final bool isMp4;

  FileSource({
    required this.dir,
    required this.isMp4,
    required bool hasDashAudio,
    required String typeTag,
  }) : super(
         videoSource: path.join(
           dir,
           typeTag,
           isMp4 ? PathUtils.videoNameType1 : PathUtils.videoNameType2,
         ),
         audioSource: isMp4 || !hasDashAudio
             ? null
             : path.join(dir, typeTag, PathUtils.audioNameType2),
       );
}
