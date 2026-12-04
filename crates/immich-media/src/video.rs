use immich_core::{
    ApiError, ApiResult, AssetId, TimeoutPolicy, TranscodeHwAccel, UserId, VideoCodec,
    with_timeout,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

const FORBIDDEN_SCHEMES: &[&str] = &[
    "http://",
    "https://",
    "rtmp://",
    "rtsp://",
    "rtp://",
    "udp://",
    "tcp://",
    "concat:",
    "hls:",
    "subfile:",
    "pipe:",
    "data:",
    "crypto:",
    "async:",
    "cache:",
];

const FORBIDDEN_EXTENSIONS: &[&str] = &["m3u8", "m3u", "pls"];

pub fn find_ffmpeg_binary() -> ApiResult<PathBuf> {
    find_binary("ffmpeg", "/opt/homebrew/bin/ffmpeg")
}

pub fn find_ffprobe_binary() -> ApiResult<PathBuf> {
    find_binary("ffprobe", "/opt/homebrew/bin/ffprobe")
}

fn find_binary(name: &str, homebrew_fallback: &str) -> ApiResult<PathBuf> {
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    let fb = PathBuf::from(homebrew_fallback);
    if fb.is_file() {
        return Ok(fb);
    }
    Err(ApiError::ServiceUnavailable(format!(
        "{name} binary not found on PATH or at {homebrew_fallback}"
    )))
}

/// Validate a local media input path and return a hardened `file:<canonical_path>` URI.
/// Rejects non-file URL schemes, playlist extensions, null bytes, and non-regular files.
pub fn harden_ffmpeg_input(path: &Path) -> ApiResult<String> {
    let raw = path.to_string_lossy();
    if raw.is_empty() || raw.contains('\0') {
        return Err(ApiError::BadRequest("invalid media input path".into()));
    }
    let lower = raw.to_ascii_lowercase();
    for scheme in FORBIDDEN_SCHEMES {
        if lower.starts_with(scheme) || lower.contains(scheme) {
            return Err(ApiError::BadRequest(format!(
                "forbidden media input scheme: {raw}"
            )));
        }
    }
    if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
        let ext_l = ext.to_ascii_lowercase();
        if FORBIDDEN_EXTENSIONS.contains(&ext_l.as_str()) {
            return Err(ApiError::BadRequest(format!(
                "forbidden playlist/hls extension: .{ext_l}"
            )));
        }
    }

    let canonical = std::fs::canonicalize(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            ApiError::NotFound(format!("media file not found: {}", path.display()))
        } else {
            ApiError::BadRequest(format!("invalid media file {}: {e}", path.display()))
        }
    })?;

    if !canonical.is_file() {
        return Err(ApiError::BadRequest(format!(
            "media input is not a regular file: {}",
            canonical.display()
        )));
    }

    Ok(format!("file:{}", canonical.display()))
}

/// Reject `hls` and `concat` demuxers reported by ffprobe or requested by callers.
pub fn validate_demuxer_name(format_name: &str) -> ApiResult<()> {
    for part in format_name.split(',') {
        let token = part.trim().to_ascii_lowercase();
        if token == "hls" || token == "concat" || token == "applehttp" {
            return Err(ApiError::BadRequest(format!(
                "forbidden media demuxer rejected: {format_name}"
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AudioStreamInfo {
    pub bitrate: i32,
    pub stream_index: i16,
    pub profile: Option<i16>,
    pub codec_name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VideoProbeInfo {
    pub format_name: String,
    pub format_long_name: String,
    pub duration_ms: Option<i32>,
    pub bitrate: i32,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub fps: Option<f64>,
    pub codec_name: String,
    pub profile: Option<i16>,
    pub level: Option<i16>,
    pub frame_count: i32,
    pub time_base: i32,
    pub stream_index: i16,
    pub pixel_format: String,
    pub color_primaries: i16,
    pub color_transfer: i16,
    pub color_matrix: i16,
    pub dv_profile: Option<i16>,
    pub dv_level: Option<i16>,
    pub dv_bl_signal_compatibility_id: Option<i16>,
    pub is_hdr: bool,
    pub is_fragmented: bool,
    pub audio: Option<AudioStreamInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct KeyframeInfo {
    pub pts: Vec<i32>,
    pub acc_duration: Vec<i32>,
    pub own_duration: Vec<i32>,
    pub total_duration: i32,
    pub packet_count: i32,
    pub output_frames: i32,
}

#[derive(Debug, Deserialize)]
struct FfprobeOutput {
    #[serde(default)]
    streams: Vec<FfprobeStream>,
    format: Option<FfprobeFormat>,
}

#[derive(Debug, Deserialize)]
struct FfprobeFormat {
    format_name: Option<String>,
    format_long_name: Option<String>,
    duration: Option<String>,
    bit_rate: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FfprobeStream {
    index: Option<i16>,
    codec_type: Option<String>,
    codec_name: Option<String>,
    profile: Option<serde_json::Value>,
    level: Option<i16>,
    width: Option<i32>,
    height: Option<i32>,
    pix_fmt: Option<String>,
    r_frame_rate: Option<String>,
    avg_frame_rate: Option<String>,
    time_base: Option<String>,
    duration: Option<String>,
    bit_rate: Option<String>,
    nb_frames: Option<String>,
    color_primaries: Option<String>,
    color_transfer: Option<String>,
    color_space: Option<String>,
    #[serde(default)]
    side_data_list: Vec<FfprobeSideData>,
}

#[derive(Debug, Deserialize)]
struct FfprobeSideData {
    side_data_type: Option<String>,
    dv_profile: Option<i16>,
    dv_level: Option<i16>,
    dv_bl_signal_compatibility_id: Option<i16>,
}

pub async fn probe_video(path: &Path, timeouts: &TimeoutPolicy) -> ApiResult<VideoProbeInfo> {
    let ffprobe = find_ffprobe_binary()?;
    let input_uri = harden_ffmpeg_input(path)?;

    let mut cmd = Command::new(&ffprobe);
    cmd.args([
        "-v",
        "quiet",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        "-protocol_whitelist",
        "file",
        "-i",
    ])
    .arg(&input_uri)
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    let output = with_timeout(timeouts.ffmpeg_probe(), "ffprobe", async {
        cmd.output()
            .await
            .map_err(|e| ApiError::Internal(format!("ffprobe failed to start: {e}")))
    })
    .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ApiError::BadRequest(format!(
            "ffprobe failed ({}): {}",
            output.status,
            stderr.trim()
        )));
    }

    parse_ffprobe_json(&output.stdout)
}

pub fn parse_ffprobe_json(json_bytes: &[u8]) -> ApiResult<VideoProbeInfo> {
    let parsed: FfprobeOutput = serde_json::from_slice(json_bytes)
        .map_err(|e| ApiError::BadRequest(format!("invalid ffprobe json: {e}")))?;

    let fmt = parsed
        .format
        .ok_or_else(|| ApiError::BadRequest("ffprobe output missing format block".into()))?;
    let format_name = fmt.format_name.unwrap_or_default();
    validate_demuxer_name(&format_name)?;

    let format_long_name = fmt.format_long_name.unwrap_or_else(|| format_name.clone());

    let video_stream = parsed
        .streams
        .iter()
        .find(|s| s.codec_type.as_deref() == Some("video"))
        .ok_or_else(|| ApiError::BadRequest("no video stream found in media".into()))?;

    let audio_stream = parsed
        .streams
        .iter()
        .find(|s| s.codec_type.as_deref() == Some("audio"));

    let duration_secs = video_stream
        .duration
        .as_deref()
        .or(fmt.duration.as_deref())
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|d| d.is_finite() && *d >= 0.0);
    let duration_ms = duration_secs.map(|d| (d * 1000.0).round() as i32);

    let fmt_bitrate = fmt
        .bit_rate
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(0);
    let video_bitrate = video_stream
        .bit_rate
        .as_deref()
        .and_then(|s| s.parse::<i64>().ok())
        .unwrap_or(fmt_bitrate)
        .clamp(0, i32::MAX as i64) as i32;

    let fps = video_stream
        .avg_frame_rate
        .as_deref()
        .and_then(parse_fraction)
        .or_else(|| {
            video_stream
                .r_frame_rate
                .as_deref()
                .and_then(parse_fraction)
        })
        .filter(|f| *f > 0.0 && *f < 1000.0);

    let frame_count = video_stream
        .nb_frames
        .as_deref()
        .and_then(|s| s.parse::<i32>().ok())
        .or_else(|| match (duration_secs, fps) {
            (Some(d), Some(f)) => Some((d * f).round() as i32),
            _ => None,
        })
        .unwrap_or(0);

    let time_base = video_stream
        .time_base
        .as_deref()
        .and_then(|tb| tb.split_once('/'))
        .and_then(|(_, den)| den.parse::<i32>().ok())
        .filter(|&d| d > 0)
        .unwrap_or(1000);

    let codec_name = video_stream
        .codec_name
        .clone()
        .unwrap_or_else(|| "unknown".into());
    let profile = parse_profile_code(&codec_name, video_stream.profile.as_ref());

    let color_primaries = h273_color_primaries(video_stream.color_primaries.as_deref());
    let color_transfer = h273_color_transfer(video_stream.color_transfer.as_deref());
    let color_matrix = h273_color_matrix(video_stream.color_space.as_deref());

    let dovi = video_stream.side_data_list.iter().find(|sd| {
        sd.side_data_type
            .as_deref()
            .is_some_and(|t| t.to_ascii_lowercase().contains("dovi"))
    });
    let dv_profile = dovi.and_then(|d| d.dv_profile);
    let dv_level = dovi.and_then(|d| d.dv_level);
    let dv_bl_signal_compatibility_id = dovi.and_then(|d| d.dv_bl_signal_compatibility_id);

    let is_hdr = color_transfer == 16 || color_transfer == 18 || dv_profile.is_some();

    let audio = audio_stream.map(|a| AudioStreamInfo {
        bitrate: a
            .bit_rate
            .as_deref()
            .and_then(|s| s.parse::<i64>().ok())
            .unwrap_or(0)
            .clamp(0, i32::MAX as i64) as i32,
        stream_index: a.index.unwrap_or(1),
        profile: parse_profile_code(a.codec_name.as_deref().unwrap_or(""), a.profile.as_ref()),
        codec_name: a.codec_name.clone().unwrap_or_else(|| "unknown".into()),
    });

    Ok(VideoProbeInfo {
        format_name,
        format_long_name,
        duration_ms,
        bitrate: video_bitrate,
        width: video_stream.width,
        height: video_stream.height,
        fps,
        codec_name,
        profile,
        level: video_stream.level,
        frame_count,
        time_base,
        stream_index: video_stream.index.unwrap_or(0),
        pixel_format: video_stream
            .pix_fmt
            .clone()
            .unwrap_or_else(|| "unknown".into()),
        color_primaries,
        color_transfer,
        color_matrix,
        dv_profile,
        dv_level,
        dv_bl_signal_compatibility_id,
        is_hdr,
        is_fragmented: false,
        audio,
    })
}

fn parse_fraction(raw: &str) -> Option<f64> {
    let (n_str, d_str) = raw.split_once('/')?;
    let n: f64 = n_str.trim().parse().ok()?;
    let d: f64 = d_str.trim().parse().ok()?;
    if d == 0.0 || !n.is_finite() || !d.is_finite() {
        return None;
    }
    Some(n / d)
}

fn parse_profile_code(codec: &str, val: Option<&serde_json::Value>) -> Option<i16> {
    let v = val?;
    if let Some(n) = v.as_i64() {
        return Some(n as i16);
    }
    let s = v.as_str()?.trim().to_ascii_lowercase();
    match (codec.to_ascii_lowercase().as_str(), s.as_str()) {
        ("h264", "constrained baseline") => Some(578),
        ("h264", "baseline") => Some(66),
        ("h264", "main") => Some(77),
        ("h264", "high") => Some(100),
        ("h264", "high 10") => Some(110),
        ("hevc", "main") => Some(1),
        ("hevc", "main 10") => Some(2),
        ("av1", "main") => Some(0),
        ("av1", "high") => Some(1),
        ("aac", "lc") => Some(1),
        ("aac", "he-aac") => Some(4),
        _ => None,
    }
}

fn h273_color_primaries(name: Option<&str>) -> i16 {
    match name.map(str::to_ascii_lowercase).as_deref() {
        Some("bt709") => 1,
        Some("bt470m") => 4,
        Some("bt470bg") => 5,
        Some("smpte170m") => 6,
        Some("smpte240m") => 7,
        Some("film") => 8,
        Some("bt2020") => 9,
        Some("smpte428") => 10,
        Some("smpte431") => 11,
        Some("smpte432") => 12,
        _ => 2,
    }
}

fn h273_color_transfer(name: Option<&str>) -> i16 {
    match name.map(str::to_ascii_lowercase).as_deref() {
        Some("bt709") => 1,
        Some("gamma22") => 4,
        Some("gamma28") => 5,
        Some("smpte170m") => 6,
        Some("smpte240m") => 7,
        Some("linear") => 8,
        Some("iec61966-2-1") => 13,
        Some("bt2020-10") => 14,
        Some("bt2020-12") => 15,
        Some("smpte2084") => 16,
        Some("smpte428") => 17,
        Some("arib-std-b67") => 18,
        _ => 2,
    }
}

fn h273_color_matrix(name: Option<&str>) -> i16 {
    match name.map(str::to_ascii_lowercase).as_deref() {
        Some("rgb") | Some("gbr") => 0,
        Some("bt709") => 1,
        Some("fcc") => 4,
        Some("bt470bg") => 5,
        Some("smpte170m") => 6,
        Some("smpte240m") => 7,
        Some("bt2020nc") => 9,
        Some("bt2020c") => 10,
        _ => 2,
    }
}

/// Persist probed video, audio, and optional keyframe metadata into PostgreSQL.
pub async fn persist_video_probe(
    db: &Db,
    asset_id: AssetId,
    probe: &VideoProbeInfo,
    keyframes: Option<&KeyframeInfo>,
) -> ApiResult<()> {
    let mut tx = db.begin().await?;
    let aid = asset_id.into_inner();

    sqlx::query(
        "UPDATE assets
         SET width = COALESCE($2, width),
             height = COALESCE($3, height),
             duration_ms = COALESCE($4, duration_ms)
         WHERE id = $1",
    )
    .bind(aid)
    .bind(probe.width)
    .bind(probe.height)
    .bind(probe.duration_ms)
    .execute(tx.as_conn())
    .await?;

    if let Some(fps) = probe.fps {
        sqlx::query(
            "INSERT INTO asset_exif (asset_id, fps) VALUES ($1, $2)
             ON CONFLICT (asset_id) DO UPDATE SET fps = EXCLUDED.fps",
        )
        .bind(aid)
        .bind(fps)
        .execute(tx.as_conn())
        .await?;
    }

    sqlx::query(
        "INSERT INTO asset_video (
            asset_id, bitrate, frame_count, time_base, stream_index,
            profile, level, color_primaries, color_transfer, color_matrix,
            dv_profile, dv_level, dv_bl_signal_compatibility_id,
            codec_name, format_name, format_long_name, pixel_format, is_fragmented
         ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18
         )
         ON CONFLICT (asset_id) DO UPDATE SET
            bitrate = EXCLUDED.bitrate,
            frame_count = EXCLUDED.frame_count,
            time_base = EXCLUDED.time_base,
            stream_index = EXCLUDED.stream_index,
            profile = EXCLUDED.profile,
            level = EXCLUDED.level,
            color_primaries = EXCLUDED.color_primaries,
            color_transfer = EXCLUDED.color_transfer,
            color_matrix = EXCLUDED.color_matrix,
            dv_profile = EXCLUDED.dv_profile,
            dv_level = EXCLUDED.dv_level,
            dv_bl_signal_compatibility_id = EXCLUDED.dv_bl_signal_compatibility_id,
            codec_name = EXCLUDED.codec_name,
            format_name = EXCLUDED.format_name,
            format_long_name = EXCLUDED.format_long_name,
            pixel_format = EXCLUDED.pixel_format,
            is_fragmented = EXCLUDED.is_fragmented",
    )
    .bind(aid)
    .bind(probe.bitrate)
    .bind(probe.frame_count)
    .bind(probe.time_base)
    .bind(probe.stream_index)
    .bind(probe.profile)
    .bind(probe.level)
    .bind(probe.color_primaries)
    .bind(probe.color_transfer)
    .bind(probe.color_matrix)
    .bind(probe.dv_profile)
    .bind(probe.dv_level)
    .bind(probe.dv_bl_signal_compatibility_id)
    .bind(&probe.codec_name)
    .bind(&probe.format_name)
    .bind(&probe.format_long_name)
    .bind(&probe.pixel_format)
    .bind(probe.is_fragmented)
    .execute(tx.as_conn())
    .await?;

    if let Some(ref audio) = probe.audio {
        sqlx::query(
            "INSERT INTO asset_audio (asset_id, bitrate, stream_index, profile, codec_name)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (asset_id) DO UPDATE SET
                bitrate = EXCLUDED.bitrate,
                stream_index = EXCLUDED.stream_index,
                profile = EXCLUDED.profile,
                codec_name = EXCLUDED.codec_name",
        )
        .bind(aid)
        .bind(audio.bitrate)
        .bind(audio.stream_index)
        .bind(audio.profile)
        .bind(&audio.codec_name)
        .execute(tx.as_conn())
        .await?;
    } else {
        sqlx::query("DELETE FROM asset_audio WHERE asset_id = $1")
            .bind(aid)
            .execute(tx.as_conn())
            .await?;
    }

    if let Some(kf) = keyframes {
        sqlx::query(
            "INSERT INTO asset_keyframes (
                asset_id, pts, acc_duration, own_duration, total_duration, packet_count, output_frames
             ) VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (asset_id) DO UPDATE SET
                pts = EXCLUDED.pts,
                acc_duration = EXCLUDED.acc_duration,
                own_duration = EXCLUDED.own_duration,
                total_duration = EXCLUDED.total_duration,
                packet_count = EXCLUDED.packet_count,
                output_frames = EXCLUDED.output_frames",
        )
        .bind(aid)
        .bind(&kf.pts)
        .bind(&kf.acc_duration)
        .bind(&kf.own_duration)
        .bind(kf.total_duration)
        .bind(kf.packet_count)
        .bind(kf.output_frames)
        .execute(tx.as_conn())
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

// ---------- Bounded Concurrency Semaphores & Transcoder ----------

/// Bounded global and per-user transcode concurrency limiter.
pub struct TranscodeLimiter {
    global: Arc<Semaphore>,
    per_user: Mutex<HashMap<UserId, Arc<Semaphore>>>,
    max_per_user: usize,
}

pub struct TranscodePermit {
    _user: OwnedSemaphorePermit,
    _global: OwnedSemaphorePermit,
}

impl TranscodeLimiter {
    pub fn new(max_global: usize, max_per_user: usize) -> Self {
        Self {
            global: Arc::new(Semaphore::new(max_global.max(1))),
            per_user: Mutex::new(HashMap::new()),
            max_per_user: max_per_user.max(1),
        }
    }

    pub async fn acquire(&self, user_id: UserId) -> ApiResult<TranscodePermit> {
        let user_sem = {
            let mut guard = self.per_user.lock().await;
            guard
                .entry(user_id)
                .or_insert_with(|| Arc::new(Semaphore::new(self.max_per_user)))
                .clone()
        };

        // Always acquire per-user permit before global permit so one user cannot starve others.
        let user_permit = user_sem
            .acquire_owned()
            .await
            .map_err(|_| ApiError::ServiceUnavailable("user transcode semaphore closed".into()))?;
        let global_permit = self
            .global
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::ServiceUnavailable("global transcode semaphore closed".into()))?;

        Ok(TranscodePermit {
            _user: user_permit,
            _global: global_permit,
        })
    }
}

#[derive(Debug, Clone)]
pub struct TranscodeOptions {
    pub user_id: UserId,
    pub input_path: PathBuf,
    pub output_path: PathBuf,
    pub target_codec: VideoCodec,
    pub target_height: Option<u16>,
    pub crf: u8,
    pub preset: String,
    pub threads: u8,
    pub max_bitrate: Option<String>,
    pub hw_accel: TranscodeHwAccel,
    pub tone_map_hdr: bool,
    pub max_wall_timeout: Option<Duration>,
}

impl TranscodeOptions {
    pub fn for_user(user_id: UserId, input_path: PathBuf, output_path: PathBuf) -> Self {
        Self {
            user_id,
            input_path,
            output_path,
            target_codec: VideoCodec::H264,
            target_height: Some(720),
            crf: 23,
            preset: "fast".into(),
            threads: 0,
            max_bitrate: None,
            hw_accel: TranscodeHwAccel::Disabled,
            tone_map_hdr: true,
            max_wall_timeout: None,
        }
    }
}

pub fn hw_accel_input_args(accel: TranscodeHwAccel) -> Vec<String> {
    match accel {
        TranscodeHwAccel::Nvenc => vec!["-hwaccel".into(), "cuda".into()],
        TranscodeHwAccel::Qsv => vec!["-hwaccel".into(), "qsv".into()],
        TranscodeHwAccel::Vaapi => vec![
            "-hwaccel".into(),
            "vaapi".into(),
            "-vaapi_device".into(),
            "/dev/dri/renderD128".into(),
        ],
        TranscodeHwAccel::Videotoolbox => vec!["-hwaccel".into(), "videotoolbox".into()],
        TranscodeHwAccel::Rkmpp => vec!["-hwaccel".into(), "rkmpp".into()],
        TranscodeHwAccel::Disabled => Vec::new(),
    }
}

pub fn video_encoder_name(codec: VideoCodec, accel: TranscodeHwAccel) -> &'static str {
    match (codec, accel) {
        (VideoCodec::H264, TranscodeHwAccel::Nvenc) => "h264_nvenc",
        (VideoCodec::H264, TranscodeHwAccel::Qsv) => "h264_qsv",
        (VideoCodec::H264, TranscodeHwAccel::Vaapi) => "h264_vaapi",
        (VideoCodec::H264, TranscodeHwAccel::Videotoolbox) => "h264_videotoolbox",
        (VideoCodec::H264, TranscodeHwAccel::Rkmpp) => "h264_rkmpp",
        (VideoCodec::H264, TranscodeHwAccel::Disabled) => "libx264",

        (VideoCodec::Hevc, TranscodeHwAccel::Nvenc) => "hevc_nvenc",
        (VideoCodec::Hevc, TranscodeHwAccel::Qsv) => "hevc_qsv",
        (VideoCodec::Hevc, TranscodeHwAccel::Vaapi) => "hevc_vaapi",
        (VideoCodec::Hevc, TranscodeHwAccel::Videotoolbox) => "hevc_videotoolbox",
        (VideoCodec::Hevc, TranscodeHwAccel::Rkmpp) => "hevc_rkmpp",
        (VideoCodec::Hevc, TranscodeHwAccel::Disabled) => "libx265",

        (VideoCodec::Vp9, TranscodeHwAccel::Vaapi) => "vp9_vaapi",
        (VideoCodec::Vp9, TranscodeHwAccel::Qsv) => "vp9_qsv",
        (VideoCodec::Vp9, _) => "libvpx-vp9",

        (VideoCodec::Av1, TranscodeHwAccel::Nvenc) => "av1_nvenc",
        (VideoCodec::Av1, TranscodeHwAccel::Qsv) => "av1_qsv",
        (VideoCodec::Av1, TranscodeHwAccel::Vaapi) => "av1_vaapi",
        (VideoCodec::Av1, _) => "libsvtav1",
    }
}

pub fn build_ffmpeg_transcode_args(
    opts: &TranscodeOptions,
    probe: Option<&VideoProbeInfo>,
) -> ApiResult<Vec<String>> {
    let input_uri = harden_ffmpeg_input(&opts.input_path)?;
    if opts.output_path.to_string_lossy().contains('\0') {
        return Err(ApiError::BadRequest("invalid output path".into()));
    }

    let mut args = vec!["-v".into(), "error".into(), "-y".into()];
    args.extend(hw_accel_input_args(opts.hw_accel));

    // Strict input protocol hardening
    args.push("-protocol_whitelist".into());
    args.push("file".into());
    args.push("-i".into());
    args.push(input_uri);

    if opts.threads > 0 {
        args.push("-threads".into());
        args.push(opts.threads.to_string());
    }

    let encoder = video_encoder_name(opts.target_codec, opts.hw_accel);
    args.push("-c:v".into());
    args.push(encoder.into());

    if matches!(opts.hw_accel, TranscodeHwAccel::Disabled) {
        args.push("-crf".into());
        args.push(opts.crf.to_string());
        if !opts.preset.is_empty() {
            args.push("-preset".into());
            args.push(opts.preset.clone());
        }
    }

    if let Some(ref maxrate) = opts.max_bitrate {
        let trimmed = maxrate.trim();
        if !trimmed.is_empty() && trimmed != "0" {
            args.push("-maxrate".into());
            args.push(trimmed.to_string());
            args.push("-bufsize".into());
            args.push(trimmed.to_string());
        }
    }

    let mut filters = Vec::new();
    let is_hdr = probe.is_some_and(|p| p.is_hdr);
    if opts.tone_map_hdr && is_hdr {
        filters.push(
            "zscale=t=linear:npl=100,format=gbrpf32le,zscale=p=bt709,tonemap=hable:desat=0,zscale=t=bt709:m=bt709:r=tv,format=yuv420p"
                .to_string(),
        );
    }
    if let Some(h) = opts.target_height {
        filters.push(format!("scale=-2:{h}"));
    }
    if !filters.is_empty() {
        args.push("-vf".into());
        args.push(filters.join(","));
    }

    args.extend([
        "-pix_fmt".into(),
        "yuv420p".into(),
        "-c:a".into(),
        "aac".into(),
        "-movflags".into(),
        "+faststart".into(),
        "-progress".into(),
        "pipe:1".into(),
        opts.output_path.to_string_lossy().into_owned(),
    ]);

    Ok(args)
}

/// Transcode a video using hardened FFmpeg, bounded global/per-user semaphores,
/// explicit idle & wall timeouts, and `kill_on_drop(true)`.
pub async fn transcode_video(
    opts: &TranscodeOptions,
    limiter: &TranscodeLimiter,
    timeouts: &TimeoutPolicy,
) -> ApiResult<()> {
    let probe = probe_video(&opts.input_path, timeouts).await?;
    let _permit = limiter.acquire(opts.user_id).await?;

    let ffmpeg = find_ffmpeg_binary()?;
    let args = build_ffmpeg_transcode_args(opts, Some(&probe))?;

    let mut cmd = Command::new(&ffmpeg);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let mut child = cmd
        .spawn()
        .map_err(|e| ApiError::Internal(format!("ffmpeg spawn failed: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| ApiError::Internal("missing ffmpeg stdout pipe".into()))?;
    let mut reader = BufReader::new(stdout).lines();

    let idle_limit = Duration::from_millis(timeouts.ffmpeg_transcode_idle_ms.max(100));
    let wall_limit = opts
        .max_wall_timeout
        .unwrap_or_else(|| idle_limit.saturating_mul(10));
    let started = Instant::now();

    loop {
        let elapsed = started.elapsed();
        if elapsed >= wall_limit {
            let _ = child.kill().await;
            return Err(ApiError::Timeout(format!(
                "ffmpeg transcode exceeded wall timeout ({}ms)",
                wall_limit.as_millis()
            )));
        }
        let step_timeout = idle_limit.min(wall_limit - elapsed);

        match tokio::time::timeout(step_timeout, reader.next_line()).await {
            Ok(Ok(Some(_line))) => continue,
            Ok(Ok(None)) => break,
            Ok(Err(e)) => {
                let _ = child.kill().await;
                return Err(ApiError::Internal(format!("ffmpeg stdout read error: {e}")));
            }
            Err(_) => {
                let _ = child.kill().await;
                return Err(ApiError::Timeout(format!(
                    "ffmpeg transcode idle timeout ({}ms)",
                    idle_limit.as_millis()
                )));
            }
        }
    }

    let status = with_timeout(idle_limit, "ffmpeg wait", async {
        child
            .wait()
            .await
            .map_err(|e| ApiError::Internal(format!("ffmpeg wait error: {e}")))
    })
    .await?;

    if !status.success() {
        return Err(ApiError::Internal(format!(
            "ffmpeg transcode exited with status {status}"
        )));
    }

    Ok(())
}
