use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::{
    AccessEvaluator, ApiError, AssetId, FaceId, Permission, PersonGroupId, PersonResponseDto,
    ResourceKind, SourceType,
};
use immich_sharing::UnifiedAccessEvaluator;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct GetFacesQuery {
    #[serde(alias = "assetId")]
    pub id: AssetId,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct DeleteFaceQuery {
    pub force: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeleteFaceBody {
    pub force: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateFaceBody {
    pub asset_id: AssetId,
    pub person_id: Option<PersonGroupId>,
    pub image_width: i32,
    pub image_height: i32,
    pub x: Option<i32>,
    pub y: Option<i32>,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub bounding_box_x1: Option<i32>,
    pub bounding_box_y1: Option<i32>,
    pub bounding_box_x2: Option<i32>,
    pub bounding_box_y2: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateFaceBody {
    #[serde(alias = "id")]
    pub person_id: Option<PersonGroupId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetFaceResponseDto {
    pub id: FaceId,
    pub asset_id: AssetId,
    pub person_id: Option<PersonGroupId>,
    pub image_width: i32,
    pub image_height: i32,
    pub bounding_box_x1: i32,
    pub bounding_box_y1: i32,
    pub bounding_box_x2: i32,
    pub bounding_box_y2: i32,
    pub source_type: SourceType,
    pub person: Option<PersonResponseDto>,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_faces, create_face))
        .routes(routes!(update_face, delete_face))
}

#[utoipa::path(
    get,
    path = "/faces",
    tag = "Faces",
    params(GetFacesQuery),
    responses((status = 200, description = "List asset faces", body = [AssetFaceResponseDto]))
)]
pub async fn get_faces(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(query): Query<GetFacesQuery>,
) -> HttpResult<Json<Vec<AssetFaceResponseDto>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::FaceRead)?;
    } else if !principal.show_people() {
        return Ok(Json(Vec::new()));
    }

    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::Asset,
            Permission::AssetRead,
            query.id.into_inner(),
        )
        .await?;
    if !allowed {
        return Err(ApiError::NotFound("asset not found or no access".into()).into());
    }

    let profile_owner = if let Some(ref link) = principal.shared_link {
        link.owner_id.into_inner()
    } else {
        principal.user_id.into_inner()
    };
    let elevated = principal.is_elevated(state.now());

    let rows = sqlx::query(
        "SELECT af.id, af.asset_id, af.person_group_id, af.image_width, af.image_height,
                af.bounding_box_x1, af.bounding_box_y1, af.bounding_box_x2, af.bounding_box_y2,
                af.source_type,
                pp.name AS person_name, pp.birth_date, pp.thumbnail_path, pp.is_hidden,
                pp.is_favorite, pp.color, pp.updated_at AS person_updated_at
           FROM asset_faces af
           LEFT JOIN person_profiles pp
             ON pp.person_group_id = af.person_group_id AND pp.owner_id = $2
          WHERE af.asset_id = $1
            AND af.deleted_at IS NULL
            AND af.is_visible = true
            AND af.asset_deleted_at IS NULL
            AND (af.asset_visibility <> 'locked' OR ($3 AND af.owner_id = $2))
          ORDER BY af.id ASC",
    )
    .bind(query.id.into_inner())
    .bind(profile_owner)
    .bind(elevated)
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(rows.iter().map(face_dto_from_row).collect()))
}

#[utoipa::path(
    post,
    path = "/faces",
    tag = "Faces",
    request_body = CreateFaceBody,
    responses((status = 201, description = "Create manual asset face", body = AssetFaceResponseDto))
)]
pub async fn create_face(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreateFaceBody>,
) -> HttpResult<(StatusCode, Json<AssetFaceResponseDto>)> {
    require_permission(&principal, Permission::FaceCreate)?;
    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::Asset,
            Permission::AssetUpdate,
            body.asset_id.into_inner(),
        )
        .await?;
    if !allowed {
        return Err(ApiError::Forbidden("no write access to asset".into()).into());
    }

    let (x1, y1, x2, y2) = match (
        body.bounding_box_x1,
        body.bounding_box_y1,
        body.bounding_box_x2,
        body.bounding_box_y2,
    ) {
        (Some(x1), Some(y1), Some(x2), Some(y2)) => (x1, y1, x2, y2),
        _ => {
            let x = body.x.unwrap_or(0);
            let y = body.y.unwrap_or(0);
            let w = body.width.unwrap_or(0);
            let h = body.height.unwrap_or(0);
            (x, y, x + w, y + h)
        }
    };

    let cg_id = principal.cluster_group_id.into_inner();
    if let Some(pg_id) = body.person_id {
        let valid_pg: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
        )
        .bind(pg_id.into_inner())
        .bind(cg_id)
        .fetch_one(state.db.pool())
        .await?;
        if !valid_pg {
            return Err(ApiError::NotFound("person not found in cluster group".into()).into());
        }
    }

    let face_id = FaceId::new();
    sqlx::query(
        "INSERT INTO asset_faces (
            id, asset_id, person_group_id, image_width, image_height,
            bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2,
            source_type
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'manual')",
    )
    .bind(face_id.into_inner())
    .bind(body.asset_id.into_inner())
    .bind(body.person_id.map(|p| p.into_inner()))
    .bind(body.image_width)
    .bind(body.image_height)
    .bind(x1)
    .bind(y1)
    .bind(x2)
    .bind(y2)
    .execute(state.db.pool())
    .await?;

    let face = load_face_dto(&state, face_id, principal.user_id.into_inner()).await?;
    Ok((StatusCode::CREATED, Json(face)))
}

#[utoipa::path(
    put,
    path = "/faces/{id}",
    tag = "Faces",
    params(("id" = FaceId, Path, description = "Face ID")),
    request_body = UpdateFaceBody,
    responses((status = 200, description = "Assign or reassign face to person", body = AssetFaceResponseDto))
)]
pub async fn update_face(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<FaceId>,
    Json(body): Json<UpdateFaceBody>,
) -> HttpResult<Json<AssetFaceResponseDto>> {
    require_permission(&principal, Permission::FaceUpdate)?;

    let row = sqlx::query(
        "SELECT asset_id, cluster_group_id, asset_visibility, deleted_at, asset_deleted_at
           FROM asset_faces
          WHERE id = $1",
    )
    .bind(id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("face not found".into()))?;

    let deleted_at: Option<chrono::DateTime<chrono::Utc>> = row.get("deleted_at");
    let asset_deleted_at: Option<chrono::DateTime<chrono::Utc>> = row.get("asset_deleted_at");
    if deleted_at.is_some() || asset_deleted_at.is_some() {
        return Err(ApiError::NotFound("face not found".into()).into());
    }

    let asset_id: Uuid = row.get("asset_id");
    let face_cg: Uuid = row.get("cluster_group_id");
    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::Asset,
            Permission::AssetUpdate,
            asset_id,
        )
        .await?;
    if !allowed {
        return Err(ApiError::Forbidden("no write access to face asset".into()).into());
    }

    let mut tx = state.db.begin().await?;
    let target_pg = match body.person_id {
        Some(pg_id) => {
            let valid_pg: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
            )
            .bind(pg_id.into_inner())
            .bind(face_cg)
            .fetch_one(tx.as_conn())
            .await?;
            if !valid_pg {
                return Err(ApiError::NotFound("person not found in cluster group".into()).into());
            }
            pg_id.into_inner()
        }
        None => {
            let new_pg = PersonGroupId::new().into_inner();
            sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
                .bind(new_pg)
                .bind(face_cg)
                .execute(tx.as_conn())
                .await?;
            sqlx::query(
                "INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, face_asset_id)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (owner_id, person_group_id) DO NOTHING",
            )
            .bind(principal.user_id.into_inner())
            .bind(new_pg)
            .bind(face_cg)
            .bind(id.into_inner())
            .execute(tx.as_conn())
            .await?;
            new_pg
        }
    };

    sqlx::query("UPDATE asset_faces SET person_group_id = $2 WHERE id = $1")
        .bind(id.into_inner())
        .bind(target_pg)
        .execute(tx.as_conn())
        .await?;

    tx.commit().await?;

    let face = load_face_dto(&state, id, principal.user_id.into_inner()).await?;
    Ok(Json(face))
}

#[utoipa::path(
    delete,
    path = "/faces/{id}",
    tag = "Faces",
    params(
        ("id" = FaceId, Path, description = "Face ID"),
        DeleteFaceQuery
    ),
    request_body(content = Option<DeleteFaceBody>, description = "Optional face deletion flags"),
    responses((status = 204, description = "Delete face"))
)]
pub async fn delete_face(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<FaceId>,
    Query(query): Query<DeleteFaceQuery>,
    body: Bytes,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::FaceDelete)?;
    let body_force = if body.is_empty() {
        None
    } else {
        let parsed: DeleteFaceBody = serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON body: {e}")))?;
        parsed.force
    };
    let force = body_force.or(query.force).unwrap_or(false);

    let asset_id: Option<Uuid> =
        sqlx::query_scalar("SELECT asset_id FROM asset_faces WHERE id = $1 AND deleted_at IS NULL")
            .bind(id.into_inner())
            .fetch_optional(state.db.pool())
            .await?;
    let Some(asset_id) = asset_id else {
        return Err(ApiError::NotFound("face not found".into()).into());
    };

    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::Asset,
            Permission::AssetUpdate,
            asset_id,
        )
        .await?;
    if !allowed {
        return Err(ApiError::Forbidden("no write access to face asset".into()).into());
    }

    if force {
        sqlx::query("DELETE FROM asset_faces WHERE id = $1")
            .bind(id.into_inner())
            .execute(state.db.pool())
            .await?;
    } else {
        sqlx::query(
            "UPDATE asset_faces SET deleted_at = clock_timestamp(), is_visible = false WHERE id = $1",
        )
        .bind(id.into_inner())
        .execute(state.db.pool())
        .await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

async fn load_face_dto(
    state: &AppState,
    face_id: FaceId,
    profile_owner: Uuid,
) -> Result<AssetFaceResponseDto, ApiError> {
    let row = sqlx::query(
        "SELECT af.id, af.asset_id, af.person_group_id, af.image_width, af.image_height,
                af.bounding_box_x1, af.bounding_box_y1, af.bounding_box_x2, af.bounding_box_y2,
                af.source_type,
                pp.name AS person_name, pp.birth_date, pp.thumbnail_path, pp.is_hidden,
                pp.is_favorite, pp.color, pp.updated_at AS person_updated_at
           FROM asset_faces af
           LEFT JOIN person_profiles pp
             ON pp.person_group_id = af.person_group_id AND pp.owner_id = $2
          WHERE af.id = $1",
    )
    .bind(face_id.into_inner())
    .bind(profile_owner)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("face not found".into()))?;

    Ok(face_dto_from_row(&row))
}

fn face_dto_from_row(row: &sqlx::postgres::PgRow) -> AssetFaceResponseDto {
    let pg_id: Option<Uuid> = row.get("person_group_id");
    let source_str: String = row.get("source_type");
    let source_type = match source_str.as_str() {
        "exif" => SourceType::Exif,
        "manual" => SourceType::Manual,
        _ => SourceType::MachineLearning,
    };

    let person = pg_id.and_then(|id| {
        let name: Option<String> = row.get("person_name");
        name.map(|name| PersonResponseDto {
            id: PersonGroupId::from_uuid(id),
            name,
            birth_date: row.get("birth_date"),
            thumbnail_path: row.get("thumbnail_path"),
            is_hidden: row.get("is_hidden"),
            is_favorite: row.get("is_favorite"),
            color: row.get("color"),
            updated_at: row.get("person_updated_at"),
        })
    });

    AssetFaceResponseDto {
        id: FaceId::from_uuid(row.get("id")),
        asset_id: AssetId::from_uuid(row.get("asset_id")),
        person_id: pg_id.map(PersonGroupId::from_uuid),
        image_width: row.get("image_width"),
        image_height: row.get("image_height"),
        bounding_box_x1: row.get("bounding_box_x1"),
        bounding_box_y1: row.get("bounding_box_y1"),
        bounding_box_x2: row.get("bounding_box_x2"),
        bounding_box_y2: row.get("bounding_box_y2"),
        source_type,
        person,
    }
}
