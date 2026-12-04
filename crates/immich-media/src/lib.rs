//! immich-media: Image decode/resize/ThumbHash, EXIF/XMP, pHash, non-destructive edits,
//! hardened FFmpeg/HLS, and Live Photo / Motion Photo handling.

pub mod edit;
pub mod hls;
pub mod image;
pub mod metadata;
pub mod motion;
pub mod video;

pub use edit::{
    AssetEditRow, EditOperation, MirrorAxis, apply_edits, apply_edits_to_image, delete_asset_edits,
    get_asset_edits, save_asset_edits,
};
pub use hls::{
    HlsPrincipal, HlsSegmentKind, HlsSegmentRecord, HlsSession, HlsVariantRecord, HlsVariantSpec,
    cleanup_expired_hls_sessions, compute_variant_ladder, create_hls_session,
    generate_hls_segment, generate_master_playlist, generate_media_playlist, get_hls_session,
    get_hls_variant_segments, revoke_hls_session, validate_segment_filename,
};
pub use image::{
    DecodedImage, GeneratedThumbnails, ImageDecoder, OutputImageFormat, ResizeAlgorithm,
    RustImageDecoder, ThumbnailConfig, apply_exif_orientation, compute_dhash64, compute_thumbhash,
    decode_and_orient, dhash_hamming_distance, encode_image, fit_dimensions,
    read_exif_orientation, resize_exact_image, resize_to_max_dim,
};
pub use metadata::{
    CompositeMetadataExtractor, ExiftoolSubprocessExtractor, ExtractedMetadata, KamadakExifExtractor,
    MetadataExtractor, XmpData, infer_mime_type, parse_xmp_sidecar, persist_asset_exif,
    read_xmp_sidecar, render_xmp_sidecar, sidecar_path_for, write_xmp_sidecar,
};
pub use motion::{
    LivePhotoPairResult, MotionPhotoExtraction, detect_motion_photo_offset,
    extract_motion_photo_mp4, pair_live_photo_by_cid,
};
pub use video::{
    AudioStreamInfo, KeyframeInfo, TranscodeLimiter, TranscodeOptions, TranscodePermit,
    VideoProbeInfo, build_ffmpeg_transcode_args, find_ffmpeg_binary, find_ffprobe_binary,
    harden_ffmpeg_input, hw_accel_input_args, parse_ffprobe_json, persist_video_probe,
    probe_video, transcode_video, validate_demuxer_name, video_encoder_name,
};
