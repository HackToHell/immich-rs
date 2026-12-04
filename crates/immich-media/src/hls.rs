use crate::video::{
    TranscodeLimiter, find_ffmpeg_binary, harden_ffmpeg_input, hw_accel_input_args, probe_video,
    video_encoder_name,
};
use bytes::Bytes;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use immich_core::{
    ApiError, ApiResult, AssetId, Principal, SharedLinkId, TimeoutPolicy, TranscodeHwAccel,
    UserId, VideoCodec, VideoStreamSessionId, with_timeout,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::path::Path;
use std::process::Stdio;
use tokio::process::Command;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "camelCase")]
pub enum HlsPrincipal {
    User(UserId),
    SharedLink(SharedLinkId),
}

impl From<&Principal> for HlsPrincipal {
    fn from(p: &Principal) -> Self {
        if let Some(ref link) = p.shared_link {
            Self::SharedLink(link.id)
        } else {
            Self::User(p.user_id)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HlsSegmentKind {
    Init,
    Media(u32),
}

/// Strictly validate an HLS segment filename: ONLY `init.mp4` or `seg_<digits>.m4s`.
/// Rejects path traversal, `.ts` segments, negative indices, or any arbitrary filename.
pub fn validate_segment_filename(filename: &str) -> ApiResult<HlsSegmentKind> {
    if filename == "init.mp4" {
        return Ok(HlsSegmentKind::Init);
    }
    if let Some(rest) = filename.strip_prefix("seg_")
        && let Some(digits) = rest.strip_suffix(".m4s")
        && !digits.is_empty()
        && digits.len() <= 10
        && digits.bytes().all(|b| b.is_ascii_digit())
    {
        let idx = digits
            .parse::<u32>()
            .map_err(|_| ApiError::BadRequest(format!("invalid HLS segment index: {filename}")))?;
        return Ok(HlsSegmentKind::Media(idx));
    }
    Err(ApiError::BadRequest(format!(
        "invalid HLS segment filename (expected init.mp4 or seg_<n>.m4s): {filename}"
    )))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HlsVariantSpec {
    pub resolution: i16,
    pub width: u32,
    pub height: u32,
    pub bitrate: i32,
    pub codec: VideoCodec,
}

impl HlsVariantSpec {
    pub fn codec_db_str(&self) -> &'static str {
        match self.codec {
            VideoCodec::H264 => "h264",
            VideoCodec::Hevc => "hevc",
            VideoCodec::Av1 => "av1",
            VideoCodec::Vp9 => "h264",
        }
    }

    pub fn rfc6381_codec(&self) -> &'static str {
        match self.codec {
            VideoCodec::H264 => "avc1.640028,mp4a.40.2",
            VideoCodec::Hevc => "hvc1.1.6.L120.B0,mp4a.40.2",
            VideoCodec::Av1 => "av01.0.08M.08,mp4a.40.2",
            VideoCodec::Vp9 => "avc1.640028,mp4a.40.2",
        }
    }
}

const LADDER_HEIGHTS: &[u32] = &[480, 720, 1080, 1440, 2160];

/// Compute adaptive HLS variant ladder (480p / 720p / 1080p / 1440p / 2160p) capped at source height.
pub fn compute_variant_ladder(
    source_width: u32,
    source_height: u32,
    codec: VideoCodec,
) -> Vec<HlsVariantSpec> {
    let normalized_codec = match codec {
        VideoCodec::Vp9 => VideoCodec::H264,
        other => other,
    };
    let src_w = source_width.max(1);
    let src_h = source_height.max(1);

    let mut selected: Vec<u32> = LADDER_HEIGHTS
        .iter()
        .copied()
        .filter(|&h| h <= src_h)
        .collect();
    if selected.is_empty() {
        selected.push(480);
    }

    selected
        .into_iter()
        .map(|h| {
            let raw_w = ((src_w as f64 * (h as f64 / src_h as f64)).round() as u32).max(2);
            let even_w = if raw_w.is_multiple_of(2) { raw_w } else { raw_w + 1 };
            let bitrate = match h {
                480 => 1_200_000,
                720 => 2_800_000,
                1080 => 5_500_000,
                1440 => 10_000_000,
                _ => 18_000_000,
            };
            HlsVariantSpec {
                resolution: h as i16,
                width: even_w,
                height: h,
                bitrate,
                codec: normalized_codec,
            }
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HlsVariantRecord {
    pub id: Uuid,
    pub session_id: VideoStreamSessionId,
    pub bitrate: i32,
    pub codec: String,
    pub resolution: i16,
    pub width: Option<u32>,
    pub height: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HlsSegmentRecord {
    pub variant_id: Uuid,
    pub segment_index: i32,
    pub duration_us: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HlsSession {
    pub id: VideoStreamSessionId,
    pub asset_id: AssetId,
    pub principal: HlsPrincipal,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub variants: Vec<HlsVariantRecord>,
}

pub fn generate_master_playlist(
    session_id: VideoStreamSessionId,
    variants: &[HlsVariantRecord],
    base_url_prefix: &str,
) -> String {
    let prefix = base_url_prefix.trim_end_matches('/');
    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    for v in variants {
        let h = v.height.unwrap_or(v.resolution as u32);
        let w = v.width.unwrap_or_else(|| ((h * 16) / 9) & !1);
        let codecs = match v.codec.as_str() {
            "hevc" => "hvc1.1.6.L120.B0,mp4a.40.2",
            "av1" => "av01.0.08M.08,mp4a.40.2",
            _ => "avc1.640028,mp4a.40.2",
        };
        out.push_str(&format!(
            "#EXT-X-STREAM-INF:BANDWIDTH={},RESOLUTION={}x{},CODECS=\"{}\"\n",
            v.bitrate, w, h, codecs
        ));
        if prefix.is_empty() {
            out.push_str(&format!("{session_id}/{}/index.m3u8\n", v.id));
        } else {
            out.push_str(&format!("{prefix}/{session_id}/{}/index.m3u8\n", v.id));
        }
    }
    out
}

pub fn generate_media_playlist(segments: &[HlsSegmentRecord]) -> String {
    let max_secs = segments
        .iter()
        .map(|s| ((s.duration_us as f64) / 1_000_000.0).ceil() as u32)
        .max()
        .unwrap_or(4)
        .max(1);

    let mut out = format!(
        "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-TARGETDURATION:{max_secs}\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:VOD\n#EXT-X-MAP:URI=\"init.mp4\"\n"
    );
    for seg in segments {
        let dur_secs = (seg.duration_us as f64) / 1_000_000.0;
        out.push_str(&format!("#EXTINF:{dur_secs:.6},\n"));
        out.push_str(&format!("seg_{}.m4s\n", seg.segment_index));
    }
    out.push_str("#EXT-X-ENDLIST\n");
    out
}

/// Create a principal-bound HLS session (`principal_user_id` XOR `shared_link_id`),
/// persisting its variant ladder and segment durations in PostgreSQL.
pub async fn create_hls_session(
    db: &Db,
    asset_id: AssetId,
    principal: HlsPrincipal,
    ttl: ChronoDuration,
    variants: &[HlsVariantSpec],
    segment_durations_us: &[i32],
    now: DateTime<Utc>,
) -> ApiResult<HlsSession> {
    if variants.is_empty() {
        return Err(ApiError::BadRequest(
            "HLS session requires at least one variant".into(),
        ));
    }
    let expires_at = now + ttl;
    let session_id = VideoStreamSessionId::new();
    let (principal_user_id, shared_link_id) = match principal {
        HlsPrincipal::User(uid) => (Some(uid.into_inner()), None),
        HlsPrincipal::SharedLink(lid) => (None, Some(lid.into_inner())),
    };

    let mut tx = db.begin().await?;

    let row = sqlx::query(
        "INSERT INTO video_stream_sessions (id, asset_id, principal_user_id, shared_link_id, expires_at)
         VALUES ($1, $2, $3, $4, $5)
         RETURNING created_at",
    )
    .bind(session_id.into_inner())
    .bind(asset_id.into_inner())
    .bind(principal_user_id)
    .bind(shared_link_id)
    .bind(expires_at)
    .fetch_one(tx.as_conn())
    .await?;

    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let mut variant_records = Vec::with_capacity(variants.len());

    for v in variants {
        let vid = Uuid::now_v7();
        let codec_str = v.codec_db_str();
        sqlx::query(
            "INSERT INTO video_stream_variants (id, session_id, bitrate, codec, resolution)
             VALUES ($1, $2, $3, $4, $5)",
        )
        .bind(vid)
        .bind(session_id.into_inner())
        .bind(v.bitrate)
        .bind(codec_str)
        .bind(v.resolution)
        .execute(tx.as_conn())
        .await?;

        for (idx, &dur_us) in segment_durations_us.iter().enumerate() {
            let safe_dur = dur_us.max(1);
            sqlx::query(
                "INSERT INTO video_stream_segments (variant_id, segment_index, duration_us)
                 VALUES ($1, $2, $3)",
            )
            .bind(vid)
            .bind(idx as i32)
            .bind(safe_dur)
            .execute(tx.as_conn())
            .await?;
        }

        variant_records.push(HlsVariantRecord {
            id: vid,
            session_id,
            bitrate: v.bitrate,
            codec: codec_str.to_string(),
            resolution: v.resolution,
            width: Some(v.width),
            height: Some(v.height),
        });
    }

    tx.commit().await?;

    Ok(HlsSession {
        id: session_id,
        asset_id,
        principal,
        expires_at,
        created_at,
        variants: variant_records,
    })
}

/// Fetch an HLS session strictly verifying that `caller` matches the bound principal
/// and the session has not expired.
pub async fn get_hls_session(
    db: &Db,
    session_id: VideoStreamSessionId,
    caller: HlsPrincipal,
    now: DateTime<Utc>,
) -> ApiResult<HlsSession> {
    let row = sqlx::query(
        "SELECT id, asset_id, principal_user_id, shared_link_id, expires_at, created_at
         FROM video_stream_sessions
         WHERE id = $1",
    )
    .bind(session_id.into_inner())
    .fetch_optional(db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound(format!("HLS session {session_id} not found")))?;

    let p_user: Option<Uuid> = row.try_get("principal_user_id")?;
    let p_link: Option<Uuid> = row.try_get("shared_link_id")?;
    let bound_principal = match (p_user, p_link) {
        (Some(u), None) => HlsPrincipal::User(UserId::from_uuid(u)),
        (None, Some(l)) => HlsPrincipal::SharedLink(SharedLinkId::from_uuid(l)),
        _ => {
            return Err(ApiError::Internal(
                "invalid HLS session principal invariant".into(),
            ));
        }
    };

    if bound_principal != caller {
        return Err(ApiError::Forbidden(
            "HLS session belongs to a different principal".into(),
        ));
    }

    let expires_at: DateTime<Utc> = row.try_get("expires_at")?;
    if expires_at <= now {
        return Err(ApiError::Unauthorized("HLS session expired".into()));
    }

    let variant_rows = sqlx::query(
        "SELECT id, bitrate, codec, resolution
         FROM video_stream_variants
         WHERE session_id = $1
         ORDER BY resolution ASC",
    )
    .bind(session_id.into_inner())
    .fetch_all(db.pool())
    .await?;

    let variants = variant_rows
        .into_iter()
        .map(|vr| {
            Ok(HlsVariantRecord {
                id: vr.try_get("id")?,
                session_id,
                bitrate: vr.try_get("bitrate")?,
                codec: vr.try_get("codec")?,
                resolution: vr.try_get("resolution")?,
                width: None,
                height: None,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;

    Ok(HlsSession {
        id: session_id,
        asset_id: AssetId::from_uuid(row.try_get("asset_id")?),
        principal: bound_principal,
        expires_at,
        created_at: row.try_get("created_at")?,
        variants,
    })
}

pub async fn get_hls_variant_segments(
    db: &Db,
    variant_id: Uuid,
) -> ApiResult<Vec<HlsSegmentRecord>> {
    let rows = sqlx::query(
        "SELECT variant_id, segment_index, duration_us
         FROM video_stream_segments
         WHERE variant_id = $1
         ORDER BY segment_index ASC",
    )
    .bind(variant_id)
    .fetch_all(db.pool())
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(HlsSegmentRecord {
            variant_id: r.try_get("variant_id")?,
            segment_index: r.try_get("segment_index")?,
            duration_us: r.try_get("duration_us")?,
        });
    }
    Ok(out)
}

pub async fn revoke_hls_session(
    db: &Db,
    session_id: VideoStreamSessionId,
    caller: HlsPrincipal,
) -> ApiResult<()> {
    let res = match caller {
        HlsPrincipal::User(uid) => {
            sqlx::query(
                "DELETE FROM video_stream_sessions WHERE id = $1 AND principal_user_id = $2",
            )
            .bind(session_id.into_inner())
            .bind(uid.into_inner())
            .execute(db.pool())
            .await?
        }
        HlsPrincipal::SharedLink(lid) => {
            sqlx::query(
                "DELETE FROM video_stream_sessions WHERE id = $1 AND shared_link_id = $2",
            )
            .bind(session_id.into_inner())
            .bind(lid.into_inner())
            .execute(db.pool())
            .await?
        }
    };

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound(format!(
            "HLS session {session_id} not found for principal"
        )));
    }
    Ok(())
}

pub async fn cleanup_expired_hls_sessions(db: &Db, now: DateTime<Utc>) -> ApiResult<u64> {
    let res = sqlx::query("DELETE FROM video_stream_sessions WHERE expires_at <= $1")
        .bind(now)
        .execute(db.pool())
        .await?;
    Ok(res.rows_affected())
}

struct TempDirGuard(std::path::PathBuf);

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Generate a single fMP4 HLS segment (`init.mp4` or `seg_<n>.m4s`) on the fly
/// using hardened FFmpeg (`-protocol_whitelist file`, `file:` input prefix, `kill_on_drop(true)`).
#[allow(clippy::too_many_arguments)]
pub async fn generate_hls_segment(
    input_path: &Path,
    user_id: UserId,
    variant: &HlsVariantSpec,
    segment_filename: &str,
    segment_start_secs: f64,
    segment_duration_secs: f64,
    hw_accel: TranscodeHwAccel,
    limiter: &TranscodeLimiter,
    timeouts: &TimeoutPolicy,
) -> ApiResult<Bytes> {
    let seg_kind = validate_segment_filename(segment_filename)?;
    let _probe = probe_video(input_path, timeouts).await?;
    let input_uri = harden_ffmpeg_input(input_path)?;
    let _permit = limiter.acquire(user_id).await?;

    let tmp_dir = std::env::temp_dir().join(format!("immich_hls_{}", Uuid::now_v7().simple()));
    tokio::fs::create_dir_all(&tmp_dir)
        .await
        .map_err(|e| ApiError::Internal(format!("create hls tmp dir failed: {e}")))?;
    let _guard = TempDirGuard(tmp_dir.clone());

    let ffmpeg = find_ffmpeg_binary()?;
    let encoder = video_encoder_name(variant.codec, hw_accel);
    let dur = segment_duration_secs.max(0.25);

    let mut args = vec!["-v".into(), "error".into(), "-y".into()];
    args.extend(hw_accel_input_args(hw_accel));
    args.extend(["-protocol_whitelist".into(), "file".into()]);

    match seg_kind {
        HlsSegmentKind::Init => {
            args.extend([
                "-ss".into(),
                "0".into(),
                "-t".into(),
                "0.5".into(),
                "-i".into(),
                input_uri,
            ]);
        }
        HlsSegmentKind::Media(_) => {
            args.extend([
                "-ss".into(),
                format!("{segment_start_secs:.3}"),
                "-t".into(),
                format!("{dur:.3}"),
                "-i".into(),
                input_uri,
            ]);
        }
    }

    let start_num = match seg_kind {
        HlsSegmentKind::Init => 0,
        HlsSegmentKind::Media(idx) => idx,
    };

    let seg_pattern = tmp_dir.join("seg_%d.m4s");
    let playlist_path = tmp_dir.join("index.m3u8");

    args.extend([
        "-vf".into(),
        format!("scale=-2:{}", variant.resolution),
        "-c:v".into(),
        encoder.into(),
        "-b:v".into(),
        format!("{}", variant.bitrate),
        "-pix_fmt".into(),
        "yuv420p".into(),
        "-c:a".into(),
        "aac".into(),
        "-f".into(),
        "hls".into(),
        "-hls_time".into(),
        format!("{dur:.3}"),
        "-hls_playlist_type".into(),
        "vod".into(),
        "-hls_segment_type".into(),
        "fmp4".into(),
        "-hls_fmp4_init_filename".into(),
        "init.mp4".into(),
        "-start_number".into(),
        start_num.to_string(),
        "-hls_segment_filename".into(),
        seg_pattern.to_string_lossy().into_owned(),
        playlist_path.to_string_lossy().into_owned(),
    ]);

    let mut cmd = Command::new(&ffmpeg);
    cmd.args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let output = with_timeout(timeouts.ffmpeg_hls_segment(), "ffmpeg hls segment", async {
        cmd.output()
            .await
            .map_err(|e| ApiError::Internal(format!("ffmpeg hls spawn failed: {e}")))
    })
    .await?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(ApiError::Internal(format!(
            "ffmpeg hls segment failed ({}): {}",
            output.status,
            stderr.trim()
        )));
    }

    let target_file = tmp_dir.join(segment_filename);
    let data = tokio::fs::read(&target_file).await.map_err(|e| {
        ApiError::NotFound(format!(
            "generated HLS segment {segment_filename} missing: {e}"
        ))
    })?;
    Ok(Bytes::from(data))
}
