use crate::dto::{client_ip_from_headers, deserialize_double_option, BulkIdsBody};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use chrono::{DateTime, Utc};
use immich_api_core::{
    require_permission, shared_link_cookie_token, AppState, AuthOrSharedLink, AuthUser, HttpResult,
    COOKIE_SHARED_LINK_TOKEN,
};
use immich_core::{
    AlbumId, ApiError, AssetExifDto, AssetId, AssetResponseDto, AssetStatus, AssetType,
    AssetVisibility, LibraryId, MemoryId, Permission, SharedLinkId, SharedLinkResponseDto,
    SharedLinkType, SmartAlbumId, StackId, UserId, format_duration_ms,
};
use immich_sharing::{
    CreateSharedLinkRequest, SharedLinkAuthResult, SharedLinkService, UpdateSharedLinkRequest,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListSharedLinksQuery {
    pub album_id: Option<AlbumId>,
    pub include_extended: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct GetMySharedLinkQuery {
    pub key: Option<String>,
    pub slug: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSharedLinkBody {
    #[serde(rename = "type")]
    pub link_type: SharedLinkType,
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    #[serde(default)]
    pub asset_ids: Vec<AssetId>,
    pub description: Option<String>,
    pub password: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub allow_upload: Option<bool>,
    pub allow_download: Option<bool>,
    pub show_exif: Option<bool>,
    pub show_people: Option<bool>,
    pub slug: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSharedLinkBody {
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub description: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub password: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<DateTime<Utc>>, nullable = true)]
    pub expires_at: Option<Option<DateTime<Utc>>>,
    pub allow_upload: Option<bool>,
    pub allow_download: Option<bool>,
    pub show_exif: Option<bool>,
    pub show_people: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub slug: Option<Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoginSharedLinkBody {
    #[serde(alias = "keyOrSlug")]
    pub key: Option<String>,
    pub slug: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SharedLinkAuthResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link: Option<SharedLinkResponseDto>,
    pub password_required: bool,
    pub authenticated: bool,
    pub asset_ids: Vec<AssetId>,
}

impl From<SharedLinkAuthResult> for SharedLinkAuthResponse {
    fn from(r: SharedLinkAuthResult) -> Self {
        if r.password_required && !r.authenticated {
            return Self {
                link: None,
                password_required: true,
                authenticated: false,
                asset_ids: Vec::new(),
            };
        }
        Self {
            link: Some(r.link),
            password_required: r.password_required,
            authenticated: r.authenticated,
            asset_ids: r.asset_ids,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SharedLinkMeResponse {
    #[serde(flatten)]
    pub link: SharedLinkResponseDto,
    pub assets: Vec<AssetResponseDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SharedLinkAssetStatusDto {
    pub asset_id: AssetId,
    pub success: bool,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_shared_links, create_shared_link))
        .routes(routes!(get_my_shared_link))
        .routes(routes!(login_shared_link))
        .routes(routes!(
            get_shared_link_by_id,
            update_shared_link,
            delete_shared_link
        ))
        .routes(routes!(add_shared_link_assets, remove_shared_link_assets))
}

#[utoipa::path(
    get,
    path = "/shared-links",
    tag = "Shared Links",
    params(ListSharedLinksQuery),
    responses((status = 200, description = "List shared links (legacy filters to ALBUM|INDIVIDUAL unless includeExtended=true)", body = [SharedLinkResponseDto]))
)]
pub async fn list_shared_links(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<ListSharedLinksQuery>,
) -> HttpResult<Json<Vec<SharedLinkResponseDto>>> {
    require_permission(&principal, Permission::SharedLinkRead)?;
    let legacy_only = !query.include_extended.unwrap_or(false);
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let links = svc.list(&principal, query.album_id, legacy_only).await?;
    Ok(Json(links))
}

#[utoipa::path(
    get,
    path = "/shared-links/me",
    tag = "Shared Links",
    params(GetMySharedLinkQuery),
    responses((status = 200, description = "Get current visitor's shared link", body = SharedLinkMeResponse))
)]
pub async fn get_my_shared_link(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(_query): Query<GetMySharedLinkQuery>,
) -> HttpResult<Json<SharedLinkMeResponse>> {
    let Some(ref link_ctx) = principal.shared_link else {
        return Err(ApiError::Forbidden("shared link credentials required".into()).into());
    };

    let row = sqlx::query(
        "SELECT id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                description, expires_at, allow_upload, allow_download, show_exif, show_people, created_at
           FROM shared_links
          WHERE id = $1",
    )
    .bind(link_ctx.id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("shared link not found".into()))?;

    let key_bytes: Vec<u8> = row.get("key");
    let link_dto = SharedLinkResponseDto {
        id: SharedLinkId::from_uuid(row.get("id")),
        user_id: UserId::from_uuid(row.get("user_id")),
        key: encode_hex(&key_bytes),
        slug: row.get("slug"),
        link_type: link_ctx.link_type,
        album_id: row.get::<Option<Uuid>, _>("album_id").map(AlbumId::from_uuid),
        smart_album_id: row
            .get::<Option<Uuid>, _>("smart_album_id")
            .map(SmartAlbumId::from_uuid),
        memory_id: row
            .get::<Option<Uuid>, _>("memory_id")
            .map(MemoryId::from_uuid),
        description: row.get("description"),
        expires_at: row.get("expires_at"),
        allow_upload: row.get("allow_upload"),
        allow_download: row.get("allow_download"),
        show_exif: row.get("show_exif"),
        show_people: row.get("show_people"),
        created_at: row.get("created_at"),
    };

    let assets = load_shared_link_assets(&state, &link_dto, principal.show_exif()).await?;
    Ok(Json(SharedLinkMeResponse {
        link: link_dto,
        assets,
    }))
}

#[utoipa::path(
    post,
    path = "/shared-links",
    tag = "Shared Links",
    request_body = CreateSharedLinkBody,
    responses((status = 201, description = "Create shared link", body = SharedLinkResponseDto))
)]
pub async fn create_shared_link(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreateSharedLinkBody>,
) -> HttpResult<(StatusCode, Json<SharedLinkResponseDto>)> {
    require_permission(&principal, Permission::SharedLinkCreate)?;
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let req = CreateSharedLinkRequest {
        link_type: body.link_type,
        album_id: body.album_id,
        smart_album_id: body.smart_album_id,
        memory_id: body.memory_id,
        asset_ids: body.asset_ids,
        description: body.description,
        password: body.password,
        expires_at: body.expires_at,
        allow_upload: body.allow_upload,
        allow_download: body.allow_download,
        show_exif: body.show_exif,
        show_people: body.show_people,
        slug: body.slug,
    };
    let created = svc.create(&principal, req).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[utoipa::path(
    post,
    path = "/shared-links/login",
    tag = "Shared Links",
    request_body = LoginSharedLinkBody,
    responses((status = 200, description = "Authenticate shared link and set immich_shared_link_token cookie", body = SharedLinkAuthResponse))
)]
pub async fn login_shared_link(
    State(state): State<AppState>,
    headers: HeaderMap,
    jar: CookieJar,
    Json(body): Json<LoginSharedLinkBody>,
) -> HttpResult<(CookieJar, Json<SharedLinkAuthResponse>)> {
    let key_or_slug = body
        .key
        .as_deref()
        .or(body.slug.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::BadRequest("key or slug is required".into()))?
        .to_string();

    // Always rate-limit on the shared link identifier itself (never bypassable via spoofed X-Forwarded-For)
    let _ = client_ip_from_headers(&headers);
    let rate_key = format!("link:{key_or_slug}");
    state.rate_limits.check_shared_link_auth(&rate_key)?;

    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let result = svc
        .login_by_key_or_slug(&key_or_slug, body.password.as_deref())
        .await?;

    let out_jar = if result.authenticated {
        let link_id = result.link.id.into_inner();
        let secret_row = sqlx::query(
            "SELECT password_hash, key FROM shared_links WHERE id = $1",
        )
        .bind(link_id)
        .fetch_optional(state.db.pool())
        .await?;
        if let Some(sr) = secret_row {
            let pw_hash: Option<String> = sr.get("password_hash");
            let key_bytes: Vec<u8> = sr.get("key");
            if let Some(ref hash) = pw_hash {
                let token = shared_link_cookie_token(link_id, hash, &key_bytes);
                let cookie = Cookie::build((COOKIE_SHARED_LINK_TOKEN, token))
                    .path("/")
                    .http_only(true)
                    .same_site(SameSite::Lax)
                    .build();
                jar.add(cookie)
            } else {
                jar
            }
        } else {
            jar
        }
    } else {
        jar
    };

    Ok((out_jar, Json(result.into())))
}

#[utoipa::path(
    get,
    path = "/shared-links/{id}",
    tag = "Shared Links",
    params(("id" = SharedLinkId, Path, description = "Shared Link ID")),
    responses((status = 200, description = "Get shared link by ID", body = SharedLinkResponseDto))
)]
pub async fn get_shared_link_by_id(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SharedLinkId>,
) -> HttpResult<Json<SharedLinkResponseDto>> {
    require_permission(&principal, Permission::SharedLinkRead)?;
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let link = svc.get_by_id(&principal, id).await?;
    Ok(Json(link))
}

#[utoipa::path(
    patch,
    path = "/shared-links/{id}",
    tag = "Shared Links",
    params(("id" = SharedLinkId, Path, description = "Shared Link ID")),
    request_body = UpdateSharedLinkBody,
    responses((status = 200, description = "Update shared link", body = SharedLinkResponseDto))
)]
pub async fn update_shared_link(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SharedLinkId>,
    Json(body): Json<UpdateSharedLinkBody>,
) -> HttpResult<Json<SharedLinkResponseDto>> {
    require_permission(&principal, Permission::SharedLinkUpdate)?;
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let req = UpdateSharedLinkRequest {
        description: body.description,
        password: body.password,
        expires_at: body.expires_at,
        allow_upload: body.allow_upload,
        allow_download: body.allow_download,
        show_exif: body.show_exif,
        show_people: body.show_people,
        slug: body.slug,
    };
    let updated = svc.update(&principal, id, req).await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/shared-links/{id}",
    tag = "Shared Links",
    params(("id" = SharedLinkId, Path, description = "Shared Link ID")),
    responses((status = 204, description = "Delete shared link"))
)]
pub async fn delete_shared_link(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SharedLinkId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SharedLinkDelete)?;
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/shared-links/{id}/assets",
    tag = "Shared Links",
    params(("id" = SharedLinkId, Path, description = "Shared Link ID")),
    request_body = BulkIdsBody,
    responses((status = 200, description = "Add assets to INDIVIDUAL shared link", body = [SharedLinkAssetStatusDto]))
)]
pub async fn add_shared_link_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SharedLinkId>,
    Json(body): Json<BulkIdsBody>,
) -> HttpResult<Json<Vec<SharedLinkAssetStatusDto>>> {
    require_permission(&principal, Permission::SharedLinkUpdate)?;
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let added = svc.add_assets(&principal, id, &body.ids).await?;
    let added_set: HashSet<AssetId> = added.into_iter().collect();
    Ok(Json(
        body.ids
            .into_iter()
            .map(|asset_id| SharedLinkAssetStatusDto {
                asset_id,
                success: added_set.contains(&asset_id),
            })
            .collect(),
    ))
}

#[utoipa::path(
    delete,
    path = "/shared-links/{id}/assets",
    tag = "Shared Links",
    params(("id" = SharedLinkId, Path, description = "Shared Link ID")),
    request_body = BulkIdsBody,
    responses((status = 200, description = "Remove assets from INDIVIDUAL shared link", body = [SharedLinkAssetStatusDto]))
)]
pub async fn remove_shared_link_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SharedLinkId>,
    Json(body): Json<BulkIdsBody>,
) -> HttpResult<Json<Vec<SharedLinkAssetStatusDto>>> {
    require_permission(&principal, Permission::SharedLinkUpdate)?;
    let svc = SharedLinkService::with_clock(state.db.clone(), state.clock.clone());
    let removed = svc.remove_assets(&principal, id, &body.ids).await?;
    let removed_set: HashSet<AssetId> = removed.into_iter().collect();
    Ok(Json(
        body.ids
            .into_iter()
            .map(|asset_id| SharedLinkAssetStatusDto {
                asset_id,
                success: removed_set.contains(&asset_id),
            })
            .collect(),
    ))
}

fn encode_hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

async fn load_shared_link_assets(
    state: &AppState,
    link: &SharedLinkResponseDto,
    show_exif: bool,
) -> Result<Vec<AssetResponseDto>, ApiError> {
    let rows = match link.link_type {
        SharedLinkType::Album => {
            let Some(aid) = link.album_id else {
                return Ok(Vec::new());
            };
            sqlx::query(
                "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                        e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                        e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                        e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                        e.rating, e.time_zone
                   FROM album_assets aa
                   JOIN albums al ON al.id = aa.album_id AND al.deleted_at IS NULL
                   JOIN assets a ON a.id = aa.asset_id
                   LEFT JOIN asset_exif e ON e.asset_id = a.id
                  WHERE aa.album_id = $1
                    AND a.status NOT IN ('partial','deleted')
                    AND a.visibility <> 'locked'
                  ORDER BY a.file_created_at DESC, a.id DESC",
            )
            .bind(aid.into_inner())
            .fetch_all(state.db.pool())
            .await?
        }
        SharedLinkType::Individual => {
            sqlx::query(
                "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                        e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                        e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                        e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                        e.rating, e.time_zone
                   FROM shared_link_assets sla
                   JOIN assets a ON a.id = sla.asset_id
                   LEFT JOIN asset_exif e ON e.asset_id = a.id
                  WHERE sla.shared_link_id = $1
                    AND a.status NOT IN ('partial','deleted')
                    AND a.visibility <> 'locked'
                  ORDER BY a.file_created_at DESC, a.id DESC",
            )
            .bind(link.id.into_inner())
            .fetch_all(state.db.pool())
            .await?
        }
        SharedLinkType::SmartAlbum => {
            let Some(said) = link.smart_album_id else {
                return Ok(Vec::new());
            };
            sqlx::query(
                "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                        e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                        e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                        e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                        e.rating, e.time_zone
                   FROM smart_album_assets saa
                   JOIN smart_albums sa ON sa.id = saa.smart_album_id
                    AND sa.deleted_at IS NULL
                    AND sa.evaluation_mode = 'materialized'
                   JOIN assets a ON a.id = saa.asset_id
                   LEFT JOIN asset_exif e ON e.asset_id = a.id
                  WHERE saa.smart_album_id = $1
                    AND a.status NOT IN ('partial','deleted')
                    AND a.visibility <> 'locked'
                  ORDER BY a.file_created_at DESC, a.id DESC",
            )
            .bind(said.into_inner())
            .fetch_all(state.db.pool())
            .await?
        }
        SharedLinkType::Memory => {
            let Some(mid) = link.memory_id else {
                return Ok(Vec::new());
            };
            sqlx::query(
                "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                        e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                        e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                        e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                        e.rating, e.time_zone
                   FROM memory_assets ma
                   JOIN memories m ON m.id = ma.memory_id AND m.deleted_at IS NULL
                   JOIN assets a ON a.id = ma.asset_id
                   LEFT JOIN asset_exif e ON e.asset_id = a.id
                  WHERE ma.memory_id = $1
                    AND a.status NOT IN ('partial','deleted')
                    AND a.visibility <> 'locked'
                  ORDER BY ma.rank ASC, a.file_created_at DESC",
            )
            .bind(mid.into_inner())
            .fetch_all(state.db.pool())
            .await?
        }
    };

    Ok(rows
        .iter()
        .map(|r| asset_dto_from_pg_row(r, show_exif))
        .collect())
}

fn asset_dto_from_pg_row(row: &sqlx::postgres::PgRow, show_exif: bool) -> AssetResponseDto {
    let type_str: String = row.get("type");
    let asset_type = AssetType::from_str_opt(&type_str).unwrap_or(AssetType::Other);
    let status_str: String = row.get("status");
    let status = match status_str.as_str() {
        "partial" => AssetStatus::Partial,
        "trashed" => AssetStatus::Trashed,
        "deleted" => AssetStatus::Deleted,
        _ => AssetStatus::Active,
    };
    let vis_str: String = row.get("visibility");
    let visibility = match vis_str.as_str() {
        "archive" => AssetVisibility::Archive,
        "hidden" => AssetVisibility::Hidden,
        "locked" => AssetVisibility::Locked,
        _ => AssetVisibility::Timeline,
    };
    let checksum_bytes: Vec<u8> = row.get("checksum_sha1");
    let thumbhash_bytes: Option<Vec<u8>> = row.get("thumbhash");
    let duration_ms: Option<i32> = row.get("duration_ms");
    let deleted_at: Option<DateTime<Utc>> = row.get("deleted_at");

    let exif_info = if show_exif {
        let exif_desc: Option<String> = row.get("exif_description");
        exif_desc.map(|description| AssetExifDto {
            make: row.get("make"),
            model: row.get("model"),
            lens_model: row.get("lens_model"),
            exif_image_width: row.get("exif_image_width"),
            exif_image_height: row.get("exif_image_height"),
            file_size_in_byte: row.get("exif_file_size"),
            orientation: row.get("orientation"),
            date_time_original: row.get("date_time_original"),
            modify_date: row.get("modify_date"),
            f_number: row.get("f_number"),
            focal_length: row.get("focal_length"),
            iso: row.get("iso"),
            exposure_time: row.get("exposure_time"),
            latitude: row.get("latitude"),
            longitude: row.get("longitude"),
            city: row.get("city"),
            state: row.get("state"),
            country: row.get("country"),
            description,
            rating: row.get("rating"),
            time_zone: row.get("time_zone"),
        })
    } else {
        None
    };

    AssetResponseDto {
        id: AssetId::from_uuid(row.get("id")),
        owner_id: UserId::from_uuid(row.get("owner_id")),
        library_id: row
            .get::<Option<Uuid>, _>("library_id")
            .map(LibraryId::from_uuid),
        stack_id: row
            .get::<Option<Uuid>, _>("stack_id")
            .map(StackId::from_uuid),
        duplicate_id: row.get("duplicate_id"),
        live_photo_video_id: row
            .get::<Option<Uuid>, _>("live_photo_video_id")
            .map(AssetId::from_uuid),
        asset_type,
        status,
        visibility,
        original_path: row.get("original_path"),
        original_file_name: row.get("original_file_name"),
        device_asset_id: row.get("device_asset_id"),
        device_id: row.get("device_id"),
        checksum: encode_hex(&checksum_bytes),
        is_favorite: row.get("is_favorite"),
        is_offline: row.get("is_offline"),
        is_trashed: status == AssetStatus::Trashed || deleted_at.is_some(),
        is_edited: row.get("is_edited"),
        thumbhash: thumbhash_bytes.map(|b| encode_hex(&b)),
        duration: format_duration_ms(duration_ms),
        width: row.get("width"),
        height: row.get("height"),
        file_created_at: row.get("file_created_at"),
        file_modified_at: row.get("file_modified_at"),
        local_date_time: row.get("local_date_time"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        exif_info,
    }
}
