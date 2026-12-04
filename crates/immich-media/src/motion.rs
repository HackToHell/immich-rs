use bytes::Bytes;
use immich_core::{ApiError, ApiResult, AssetId, AssetType, AssetVisibility, UserId};
use immich_db::Db;
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use sqlx::Row;
use std::sync::OnceLock;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct MotionPhotoExtraction {
    pub still_image_end: usize,
    pub mp4_offset: usize,
    pub mp4_bytes: Bytes,
    pub mp4_sha1: Vec<u8>,
    pub mp4_sha256: Vec<u8>,
}

const KNOWN_MP4_BRANDS: &[&[u8; 4]] = &[
    b"mp42", b"mp41", b"isom", b"iso2", b"iso5", b"iso6", b"avc1", b"M4V ", b"qt  ", b"MSNV",
    b"3gp4", b"3gp5",
];

/// Detect the byte offset of an embedded MP4 motion photo tail inside a JPEG payload.
///
/// Checks Google `GCamera:MicroVideoOffset`, `Camera:MotionPhoto` / `GCamera:MotionPhoto`
/// `Item:Length` XMP metadata in JPEG APP1 segments, and falls back to scanning for a
/// valid MP4 `ftyp` box after the JPEG SOI/EOI boundary.
pub fn detect_motion_photo_offset(jpeg_bytes: &[u8]) -> Option<usize> {
    if jpeg_bytes.len() < 16 || jpeg_bytes[0] != 0xFF || jpeg_bytes[1] != 0xD8 {
        return None;
    }

    // 1. Inspect JPEG APP1 XMP segments if present
    if let Some(xmp_xml) = extract_jpeg_xmp(jpeg_bytes)
        && let Some(offset) = offset_from_xmp(&xmp_xml, jpeg_bytes.len())
        && is_valid_mp4_ftyp_at(jpeg_bytes, offset)
    {
        return Some(offset);
    }

    // 2. Fallback: locate JPEG EOI (0xFF 0xD9) or scan for MP4 `ftyp` box header
    let search_start = find_jpeg_eoi(jpeg_bytes).unwrap_or(2);
    if let Some(offset) = scan_for_ftyp_box(jpeg_bytes, search_start) {
        return Some(offset);
    }
    if search_start > 2 {
        return scan_for_ftyp_box(jpeg_bytes, 2);
    }
    None
}

/// Extract the embedded MP4 tail from an Android Motion Photo JPEG, if present.
pub fn extract_motion_photo_mp4(jpeg_bytes: &[u8]) -> ApiResult<Option<MotionPhotoExtraction>> {
    let Some(mp4_offset) = detect_motion_photo_offset(jpeg_bytes) else {
        return Ok(None);
    };
    if mp4_offset >= jpeg_bytes.len() || mp4_offset < 4 {
        return Err(ApiError::BadRequest("invalid motion photo MP4 offset".into()));
    }

    let mp4_slice = &jpeg_bytes[mp4_offset..];
    let mut sha1_hasher = Sha1::new();
    sha1_hasher.update(mp4_slice);
    let mp4_sha1 = sha1_hasher.finalize().to_vec();

    let mut sha256_hasher = Sha256::new();
    sha256_hasher.update(mp4_slice);
    let mp4_sha256 = sha256_hasher.finalize().to_vec();

    let still_image_end = find_jpeg_eoi(&jpeg_bytes[..mp4_offset]).unwrap_or(mp4_offset);

    Ok(Some(MotionPhotoExtraction {
        still_image_end,
        mp4_offset,
        mp4_bytes: Bytes::copy_from_slice(mp4_slice),
        mp4_sha1,
        mp4_sha256,
    }))
}

fn extract_jpeg_xmp(bytes: &[u8]) -> Option<String> {
    const XMP_HEADER: &[u8] = b"http://ns.adobe.com/xap/1.0/\0";
    let mut i = 2usize;
    while i + 4 <= bytes.len() {
        if bytes[i] != 0xFF {
            break;
        }
        // Skip padding 0xFF bytes
        while i < bytes.len() && bytes[i] == 0xFF {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let marker = bytes[i];
        i += 1;
        // SOS (0xDA) or EOI (0xD9) ends header metadata scan
        if marker == 0xD9 || marker == 0xDA {
            break;
        }
        // Standalone markers (RST0..7, TEM)
        if marker == 0x01 || (0xD0..=0xD7).contains(&marker) {
            continue;
        }
        if i + 2 > bytes.len() {
            break;
        }
        let seg_len = u16::from_be_bytes([bytes[i], bytes[i + 1]]) as usize;
        if seg_len < 2 || i + seg_len > bytes.len() {
            break;
        }
        let payload = &bytes[i + 2..i + seg_len];
        if marker == 0xE1 && payload.starts_with(XMP_HEADER) {
            let xmp_bytes = &payload[XMP_HEADER.len()..];
            if let Ok(s) = std::str::from_utf8(xmp_bytes) {
                return Some(s.to_string());
            }
        }
        i += seg_len;
    }
    None
}

fn offset_from_xmp(xmp: &str, total_len: usize) -> Option<usize> {
    static MICRO_OFFSET_RE: OnceLock<Regex> = OnceLock::new();
    let micro_re = MICRO_OFFSET_RE.get_or_init(|| {
        Regex::new(r#"(?s)GCamera:MicroVideoOffset\s*=\s*"(\d+)"|<GCamera:MicroVideoOffset>(\d+)</GCamera:MicroVideoOffset>"#)
            .expect("valid regex")
    });
    if let Some(caps) = micro_re.captures(xmp) {
        let num_str = caps.get(1).or_else(|| caps.get(2))?.as_str();
        if let Ok(tail_len) = num_str.parse::<usize>()
            && let Some(offset) = total_len.checked_sub(tail_len)
        {
            return Some(offset);
        }
    }

    // Modern Google MotionPhoto Container:Directory Item:Length for MotionPhoto / video/mp4
    let is_motion_photo = xmp.contains("Camera:MotionPhoto=\"1\"")
        || xmp.contains("GCamera:MotionPhoto=\"1\"")
        || xmp.contains("<Camera:MotionPhoto>1</Camera:MotionPhoto>")
        || xmp.contains("<GCamera:MotionPhoto>1</GCamera:MotionPhoto>");
    if is_motion_photo {
        static ITEM_LEN_RE: OnceLock<Regex> = OnceLock::new();
        let item_re = ITEM_LEN_RE.get_or_init(|| {
            Regex::new(r#"(?s)Item:Mime\s*=\s*"video/mp4"[^>]*Item:Length\s*=\s*"(\d+)"|Item:Length\s*=\s*"(\d+)"[^>]*Item:Mime\s*=\s*"video/mp4""#)
                .expect("valid regex")
        });
        if let Some(caps) = item_re.captures(xmp) {
            let num_str = caps.get(1).or_else(|| caps.get(2))?.as_str();
            if let Ok(tail_len) = num_str.parse::<usize>()
                && let Some(offset) = total_len.checked_sub(tail_len)
            {
                return Some(offset);
            }
        }
    }
    None
}

fn find_jpeg_eoi(bytes: &[u8]) -> Option<usize> {
    let mut i = 2usize;
    while i + 1 < bytes.len() {
        if bytes[i] == 0xFF && bytes[i + 1] == 0xD9 {
            return Some(i + 2);
        }
        i += 1;
    }
    None
}

fn scan_for_ftyp_box(bytes: &[u8], start: usize) -> Option<usize> {
    if bytes.len() < start + 12 {
        return None;
    }
    let mut pos = start.max(4);
    while pos + 8 <= bytes.len() {
        if &bytes[pos..pos + 4] == b"ftyp" {
            let box_start = pos - 4;
            if is_valid_mp4_ftyp_at(bytes, box_start) {
                return Some(box_start);
            }
        }
        pos += 1;
    }
    None
}

fn is_valid_mp4_ftyp_at(bytes: &[u8], box_start: usize) -> bool {
    if box_start + 16 > bytes.len() {
        return false;
    }
    let box_size = u32::from_be_bytes([
        bytes[box_start],
        bytes[box_start + 1],
        bytes[box_start + 2],
        bytes[box_start + 3],
    ]) as usize;
    if !(16..=128).contains(&box_size) || box_start + box_size > bytes.len() {
        return false;
    }
    if &bytes[box_start + 4..box_start + 8] != b"ftyp" {
        return false;
    }
    let brand: &[u8; 4] = match bytes[box_start + 8..box_start + 12].try_into() {
        Ok(b) => b,
        Err(_) => return false,
    };
    KNOWN_MP4_BRANDS.contains(&brand)
}

// ---------- iOS Live Photo CID Pairing ----------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LivePhotoPairResult {
    pub image_asset_id: AssetId,
    pub video_asset_id: AssetId,
}

/// Pair an iOS Live Photo still image and motion video by matching `asset_exif.live_photo_cid`
/// strictly within the same `owner_id`. Updates `assets.live_photo_video_id` on the image asset
/// and hides the companion video (`visibility = 'hidden'`, preserving `'locked'` if locked).
pub async fn pair_live_photo_by_cid(
    db: &Db,
    owner_id: UserId,
    asset_id: AssetId,
    asset_type: AssetType,
    live_photo_cid: &str,
) -> ApiResult<Option<LivePhotoPairResult>> {
    let cid = live_photo_cid.trim();
    if cid.is_empty() {
        return Ok(None);
    }

    let partner_type = match asset_type {
        AssetType::Image => AssetType::Video,
        AssetType::Video => AssetType::Image,
        _ => return Ok(None),
    };

    let mut tx = db.begin().await?;

    let partner_row = sqlx::query(
        "SELECT a.id, a.visibility
         FROM assets a
         JOIN asset_exif e ON e.asset_id = a.id
         WHERE a.owner_id = $1
           AND a.id <> $2
           AND a.type = $3
           AND a.status <> 'deleted'
           AND e.live_photo_cid = $4
         ORDER BY a.created_at ASC
         LIMIT 1
         FOR UPDATE OF a",
    )
    .bind(owner_id.into_inner())
    .bind(asset_id.into_inner())
    .bind(partner_type.as_str())
    .bind(cid)
    .fetch_optional(tx.as_conn())
    .await?;

    let Some(partner_row) = partner_row else {
        tx.commit().await?;
        return Ok(None);
    };

    let partner_id = AssetId::from_uuid(partner_row.try_get::<Uuid, _>("id")?);
    let (image_id, video_id) = match asset_type {
        AssetType::Image => (asset_id, partner_id),
        AssetType::Video => (partner_id, asset_id),
        _ => unreachable!(),
    };

    sqlx::query(
        "UPDATE assets
         SET live_photo_video_id = $2
         WHERE id = $1 AND owner_id = $3 AND status <> 'deleted'",
    )
    .bind(image_id.into_inner())
    .bind(video_id.into_inner())
    .bind(owner_id.into_inner())
    .execute(tx.as_conn())
    .await?;

    // Hide the companion video from timeline while preserving 'locked' vault visibility
    sqlx::query(
        "UPDATE assets
         SET visibility = $2
         WHERE id = $1 AND owner_id = $3 AND visibility <> $4 AND status <> 'deleted'",
    )
    .bind(video_id.into_inner())
    .bind(AssetVisibility::Hidden.as_str())
    .bind(owner_id.into_inner())
    .bind(AssetVisibility::Locked.as_str())
    .execute(tx.as_conn())
    .await?;

    tx.commit().await?;

    Ok(Some(LivePhotoPairResult {
        image_asset_id: image_id,
        video_asset_id: video_id,
    }))
}
