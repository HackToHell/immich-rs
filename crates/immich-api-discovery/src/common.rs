use immich_core::dtos::{format_duration_ms, AssetExifDto, AssetResponseDto};
use immich_core::{
    ApiError, ApiResult, AssetId, AssetStatus, AssetType, AssetVisibility, LibraryId, StackId,
    UserId,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use std::fmt::Write as _;
use utoipa::ToSchema;
use uuid::Uuid;

pub fn bytes_to_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

pub fn encode_offset_cursor(offset: i64) -> String {
    format!("off:{offset}")
}

pub fn decode_offset_cursor(cursor: &str) -> ApiResult<i64> {
    let raw = cursor.trim();
    let num_str = raw.strip_prefix("off:").unwrap_or(raw);
    let parsed: i64 = num_str
        .parse()
        .map_err(|_| ApiError::BadRequest(format!("invalid search cursor: '{cursor}'")))?;
    if parsed < 0 {
        return Err(ApiError::BadRequest("search cursor offset cannot be negative".into()));
    }
    Ok(parsed)
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkIdsDto {
    pub ids: Vec<Uuid>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkIdResponseDto {
    pub id: Uuid,
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub async fn fetch_assets_dtos_ordered(
    pool: &PgPool,
    asset_ids: &[Uuid],
    show_exif: bool,
) -> ApiResult<Vec<AssetResponseDto>> {
    if asset_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT a.id, a.owner_id, a.library_id, a.stack_id, a.duplicate_id,
                a.live_photo_video_id, a.type, a.status, a.visibility,
                a.original_path, a.original_file_name, a.device_asset_id, a.device_id,
                a.checksum_sha1, a.is_favorite, a.is_offline, a.is_edited,
                a.thumbhash, a.duration_ms, a.width, a.height,
                a.file_created_at, a.file_modified_at, a.local_date_time,
                a.created_at, a.updated_at,
                e.asset_id AS exif_asset_id, e.make, e.model, e.lens_model,
                e.exif_image_width, e.exif_image_height, e.file_size_in_bytes AS exif_file_size,
                e.orientation, e.date_time_original, e.modify_date,
                e.f_number, e.focal_length, e.iso, e.exposure_time,
                e.latitude, e.longitude, e.city, e.state, e.country,
                e.description, e.rating, e.time_zone
           FROM assets a
           LEFT JOIN asset_exif e ON e.asset_id = a.id
          WHERE a.id = ANY($1) AND a.status <> 'deleted'",
    )
    .bind(asset_ids)
    .fetch_all(pool)
    .await?;

    let mut map: HashMap<Uuid, AssetResponseDto> = rows
        .iter()
        .map(|r| {
            let mut dto = row_to_asset_dto(r);
            if !show_exif {
                dto.exif_info = None;
            }
            (dto.id.into_inner(), dto)
        })
        .collect();

    Ok(asset_ids.iter().filter_map(|id| map.remove(id)).collect())
}

pub fn row_to_asset_dto(r: &sqlx::postgres::PgRow) -> AssetResponseDto {
    let type_str: String = r.get("type");
    let status_str: String = r.get("status");
    let vis_str: String = r.get("visibility");
    let checksum_bytes: Vec<u8> = r.get("checksum_sha1");
    let thumbhash_bytes: Option<Vec<u8>> = r.get("thumbhash");
    let duration_ms: Option<i32> = r.get("duration_ms");
    let exif_asset_id: Option<Uuid> = r.get("exif_asset_id");

    let exif_info = exif_asset_id.map(|_| AssetExifDto {
        make: r.get("make"),
        model: r.get("model"),
        lens_model: r.get("lens_model"),
        exif_image_width: r.get("exif_image_width"),
        exif_image_height: r.get("exif_image_height"),
        file_size_in_byte: r.get("exif_file_size"),
        orientation: r.get("orientation"),
        date_time_original: r.get("date_time_original"),
        modify_date: r.get("modify_date"),
        f_number: r.get("f_number"),
        focal_length: r.get("focal_length"),
        iso: r.get("iso"),
        exposure_time: r.get("exposure_time"),
        latitude: r.get("latitude"),
        longitude: r.get("longitude"),
        city: r.get("city"),
        state: r.get("state"),
        country: r.get("country"),
        description: r.get::<Option<String>, _>("description").unwrap_or_default(),
        rating: r.get("rating"),
        time_zone: r.get("time_zone"),
    });

    AssetResponseDto {
        id: AssetId::from_uuid(r.get("id")),
        owner_id: UserId::from_uuid(r.get("owner_id")),
        library_id: r.get::<Option<Uuid>, _>("library_id").map(LibraryId::from_uuid),
        stack_id: r.get::<Option<Uuid>, _>("stack_id").map(StackId::from_uuid),
        duplicate_id: r.get("duplicate_id"),
        live_photo_video_id: r
            .get::<Option<Uuid>, _>("live_photo_video_id")
            .map(AssetId::from_uuid),
        asset_type: AssetType::from_str_opt(&type_str).unwrap_or(AssetType::Other),
        status: parse_status(&status_str),
        visibility: parse_visibility(&vis_str),
        original_path: r.get("original_path"),
        original_file_name: r.get("original_file_name"),
        device_asset_id: r.get("device_asset_id"),
        device_id: r.get("device_id"),
        checksum: bytes_to_hex(&checksum_bytes),
        is_favorite: r.get("is_favorite"),
        is_offline: r.get("is_offline"),
        is_trashed: status_str == "trashed",
        is_edited: r.get("is_edited"),
        thumbhash: thumbhash_bytes.map(|b| bytes_to_hex(&b)),
        duration: format_duration_ms(duration_ms),
        width: r.get("width"),
        height: r.get("height"),
        file_created_at: r.get("file_created_at"),
        file_modified_at: r.get("file_modified_at"),
        local_date_time: r.get("local_date_time"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
        exif_info,
    }
}

fn parse_status(s: &str) -> AssetStatus {
    match s {
        "partial" => AssetStatus::Partial,
        "active" => AssetStatus::Active,
        "trashed" => AssetStatus::Trashed,
        _ => AssetStatus::Deleted,
    }
}

fn parse_visibility(s: &str) -> AssetVisibility {
    match s {
        "archive" => AssetVisibility::Archive,
        "hidden" => AssetVisibility::Hidden,
        "locked" => AssetVisibility::Locked,
        _ => AssetVisibility::Timeline,
    }
}
