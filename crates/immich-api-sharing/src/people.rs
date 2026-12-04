use crate::dto::{deserialize_double_option, BulkIdStatusDto};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::IntoResponse;
use axum::Json;
use chrono::{DateTime, NaiveDate, Utc};
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::{
    AccessEvaluator, ApiError, FaceId, GrantId, GrantResponseDto, GrantRole, Permission,
    PersonGroupId, PersonResponseDto, PersonUpdateStrategy, Principal, ResourceKind, StorageKey,
    UserId,
};
use immich_db::{advisory_xact_lock, uuid_lock_key, LockNamespace};
use immich_sharing::{
    ClusterGroupAndPeopleService, GrantService, UnifiedAccessEvaluator, UpdatePersonRequest,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub enum ApiPersonUpdateStrategy {
    #[serde(rename = "self", alias = "selfonly", alias = "self_only")]
    SelfOnly,
    #[serde(rename = "everyone")]
    Everyone,
}

impl From<ApiPersonUpdateStrategy> for PersonUpdateStrategy {
    fn from(s: ApiPersonUpdateStrategy) -> Self {
        match s {
            ApiPersonUpdateStrategy::SelfOnly => Self::SelfOnly,
            ApiPersonUpdateStrategy::Everyone => Self::Everyone,
        }
    }
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListPeopleQuery {
    pub with_hidden: Option<bool>,
    pub page: Option<usize>,
    pub size: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PeopleResponseDto {
    pub people: Vec<PersonResponseDto>,
    pub total: usize,
    pub hidden: usize,
    pub has_next_page: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreatePersonBody {
    pub name: Option<String>,
    pub birth_date: Option<NaiveDate>,
    pub is_hidden: Option<bool>,
    pub is_favorite: Option<bool>,
    pub color: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePersonBody {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<NaiveDate>, nullable = true)]
    pub birth_date: Option<Option<NaiveDate>>,
    pub is_hidden: Option<bool>,
    pub is_favorite: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub color: Option<Option<String>>,
    pub feature_face_asset_id: Option<FaceId>,
    pub update_strategy: Option<ApiPersonUpdateStrategy>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePeopleItemBody {
    pub id: PersonGroupId,
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<NaiveDate>, nullable = true)]
    pub birth_date: Option<Option<NaiveDate>>,
    pub is_hidden: Option<bool>,
    pub is_favorite: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub color: Option<Option<String>>,
    pub feature_face_asset_id: Option<FaceId>,
    pub update_strategy: Option<ApiPersonUpdateStrategy>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePeopleBody {
    pub people: Vec<UpdatePeopleItemBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeletePeopleBody {
    pub ids: Vec<PersonGroupId>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListPersonUsersQuery {
    pub person_group_id: Option<PersonGroupId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PersonShareDto {
    pub person_group_id: PersonGroupId,
    pub shared_by_id: UserId,
    pub shared_with_id: UserId,
    pub role: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SharePersonBody {
    #[serde(alias = "personId")]
    pub person_group_id: PersonGroupId,
    #[serde(alias = "granteeUserId")]
    pub user_id: UserId,
    pub role: Option<GrantRole>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct UnsharePersonQuery {
    #[serde(alias = "personId")]
    pub person_group_id: Option<PersonGroupId>,
    #[serde(alias = "granteeUserId")]
    pub user_id: Option<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UnsharePersonBody {
    #[serde(alias = "personId")]
    pub person_group_id: PersonGroupId,
    #[serde(alias = "granteeUserId")]
    pub user_id: UserId,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MergePeopleBody {
    #[serde(alias = "targetPersonGroupId")]
    pub target_id: PersonGroupId,
    #[serde(alias = "ids")]
    pub source_ids: Vec<PersonGroupId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MergePersonByIdBody {
    #[serde(alias = "sourceIds")]
    pub ids: Vec<PersonGroupId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MergePeopleResponse {
    pub merge_ids: Vec<Uuid>,
    pub target_person_group_id: PersonGroupId,
    pub moved_faces: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UndoPersonMergeResponse {
    pub merge_id: Uuid,
    pub source_person_group_id: PersonGroupId,
    pub target_person_group_id: PersonGroupId,
    pub restored_faces: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PersonStatisticsResponse {
    pub assets: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReassignFacesBody {
    #[serde(default)]
    pub face_ids: Vec<FaceId>,
    pub id: Option<FaceId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProfileSnapshot {
    owner_id: Uuid,
    person_group_id: Uuid,
    cluster_group_id: Uuid,
    name: String,
    thumbnail_path: String,
    face_asset_id: Option<Uuid>,
    birth_date: Option<NaiveDate>,
    is_hidden: bool,
    is_favorite: bool,
    color: Option<String>,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(
            list_people,
            create_person,
            update_people_bulk,
            delete_people_bulk
        ))
        .routes(routes!(
            list_person_users,
            share_person_with_user,
            unshare_person_with_user
        ))
        .routes(routes!(merge_people_body))
        .routes(routes!(merge_person_by_id))
        .routes(routes!(undo_person_merge))
        .routes(routes!(get_person, update_person, delete_person))
        .routes(routes!(get_person_statistics))
        .routes(routes!(get_person_thumbnail))
        .routes(routes!(reassign_person_faces))
}

#[utoipa::path(
    get,
    path = "/people",
    tag = "People",
    params(ListPeopleQuery),
    responses((status = 200, description = "List people", body = PeopleResponseDto))
)]
pub async fn list_people(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(query): Query<ListPeopleQuery>,
) -> HttpResult<Json<PeopleResponseDto>> {
    if principal.is_shared_link() {
        return Err(ApiError::Forbidden("shared links cannot browse the people directory".into()).into());
    }
    require_permission(&principal, Permission::PersonRead)?;
    let with_hidden = query.with_hidden.unwrap_or(false);
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let all = svc.list_people(&principal, with_hidden).await?;

    let owner_id = if let Some(ref link) = principal.shared_link {
        link.owner_id.into_inner()
    } else {
        principal.user_id.into_inner()
    };
    let hidden: i64 = if principal.is_shared_link() && !principal.show_people() {
        0
    } else {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM person_profiles WHERE owner_id = $1 AND is_hidden = true",
        )
        .bind(owner_id)
        .fetch_one(state.db.pool())
        .await?
    };

    let total = all.len();
    let (people, has_next_page) = match (query.page, query.size) {
        (Some(page), Some(size)) if size > 0 => {
            let p = page.max(1) - 1;
            let start = p.saturating_mul(size);
            if start >= total {
                (Vec::new(), false)
            } else {
                let end = (start + size).min(total);
                (all[start..end].to_vec(), end < total)
            }
        }
        (None, Some(size)) if size > 0 => {
            let end = size.min(total);
            (all[..end].to_vec(), end < total)
        }
        _ => (all, false),
    };

    Ok(Json(PeopleResponseDto {
        people,
        total,
        hidden: hidden as usize,
        has_next_page,
    }))
}

#[utoipa::path(
    post,
    path = "/people",
    tag = "People",
    request_body = CreatePersonBody,
    responses((status = 201, description = "Create person", body = PersonResponseDto))
)]
pub async fn create_person(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    body: Bytes,
) -> HttpResult<(StatusCode, Json<PersonResponseDto>)> {
    require_permission(&principal, Permission::PersonCreate)?;
    let parsed: CreatePersonBody = if body.is_empty() {
        CreatePersonBody::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON body: {e}")))?
    };

    let pg_id = PersonGroupId::new();
    let uid = principal.user_id.into_inner();
    let cg_id = principal.cluster_group_id.into_inner();
    let name = parsed.name.unwrap_or_default();
    let is_hidden = parsed.is_hidden.unwrap_or(false);
    let is_favorite = parsed.is_favorite.unwrap_or(false);

    let mut tx = state.db.begin().await?;
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
        .bind(pg_id.into_inner())
        .bind(cg_id)
        .execute(tx.as_conn())
        .await?;

    let row = sqlx::query(
        "INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name, birth_date, is_hidden, is_favorite, color)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         RETURNING person_group_id, name, birth_date, thumbnail_path, is_hidden, is_favorite, color, updated_at",
    )
    .bind(uid)
    .bind(pg_id.into_inner())
    .bind(cg_id)
    .bind(name)
    .bind(parsed.birth_date)
    .bind(is_hidden)
    .bind(is_favorite)
    .bind(parsed.color)
    .fetch_one(tx.as_conn())
    .await?;

    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(person_dto_from_pg_row(&row))))
}

#[utoipa::path(
    put,
    path = "/people",
    tag = "People",
    request_body = UpdatePeopleBody,
    responses((status = 200, description = "Bulk update people", body = [BulkIdStatusDto]))
)]
pub async fn update_people_bulk(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<UpdatePeopleBody>,
) -> HttpResult<Json<Vec<BulkIdStatusDto>>> {
    require_permission(&principal, Permission::PersonUpdate)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let mut results = Vec::with_capacity(body.people.len());

    for item in body.people {
        let req = UpdatePersonRequest {
            name: item.name,
            birth_date: item.birth_date,
            is_hidden: item.is_hidden,
            is_favorite: item.is_favorite,
            color: item.color,
            feature_face_asset_id: item.feature_face_asset_id,
            update_strategy: item.update_strategy.map(Into::into),
        };
        match svc.update_person(&principal, item.id, req).await {
            Ok(_) => results.push(BulkIdStatusDto {
                id: item.id.into_inner(),
                success: true,
                error: None,
            }),
            Err(e) => results.push(BulkIdStatusDto {
                id: item.id.into_inner(),
                success: false,
                error: Some(e.to_string()),
            }),
        }
    }

    Ok(Json(results))
}

#[utoipa::path(
    delete,
    path = "/people",
    tag = "People",
    request_body = DeletePeopleBody,
    responses((status = 204, description = "Bulk delete people"))
)]
pub async fn delete_people_bulk(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<DeletePeopleBody>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PersonDelete)?;
    for pg_id in body.ids {
        let _ = delete_single_person(&state, &principal, pg_id).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/people/users",
    tag = "People",
    params(ListPersonUsersQuery),
    responses((status = 200, description = "List shared people grants in cluster group", body = [PersonShareDto]))
)]
pub async fn list_person_users(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<ListPersonUsersQuery>,
) -> HttpResult<Json<Vec<PersonShareDto>>> {
    require_permission(&principal, Permission::PersonRead)?;
    let uid = principal.user_id.into_inner();
    let rows = sqlx::query(
        "SELECT person_group_id, shared_by_id, shared_with_id, role, created_at, updated_at
           FROM v_person_shares
          WHERE (shared_by_id = $1 OR shared_with_id = $1)
            AND ($2::uuid IS NULL OR person_group_id = $2)
          ORDER BY created_at DESC",
    )
    .bind(uid)
    .bind(query.person_group_id.map(|p| p.into_inner()))
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(
        rows.into_iter()
            .map(|r| PersonShareDto {
                person_group_id: PersonGroupId::from_uuid(r.get("person_group_id")),
                shared_by_id: UserId::from_uuid(r.get("shared_by_id")),
                shared_with_id: UserId::from_uuid(r.get("shared_with_id")),
                role: r.get("role"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect(),
    ))
}

#[utoipa::path(
    put,
    path = "/people/users",
    tag = "People",
    request_body = SharePersonBody,
    responses((status = 200, description = "Share person with cluster group user", body = GrantResponseDto))
)]
pub async fn share_person_with_user(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<SharePersonBody>,
) -> HttpResult<Json<GrantResponseDto>> {
    require_permission(&principal, Permission::PersonUpdate)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let grant = svc
        .share_person(
            &principal,
            body.person_group_id,
            body.user_id,
            body.role.unwrap_or(GrantRole::Editor),
        )
        .await?;
    Ok(Json(grant))
}

#[utoipa::path(
    delete,
    path = "/people/users",
    tag = "People",
    params(UnsharePersonQuery),
    request_body(content = Option<UnsharePersonBody>, description = "Person share to remove"),
    responses((status = 204, description = "Unshare person with user"))
)]
pub async fn unshare_person_with_user(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<UnsharePersonQuery>,
    body: Bytes,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PersonDelete)?;
    let (pg_id, user_id) = if !body.is_empty() {
        let parsed: UnsharePersonBody = serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON body: {e}")))?;
        (parsed.person_group_id, parsed.user_id)
    } else {
        let pg = query
            .person_group_id
            .ok_or_else(|| ApiError::BadRequest("personGroupId is required".into()))?;
        let uid = query
            .user_id
            .ok_or_else(|| ApiError::BadRequest("userId is required".into()))?;
        (pg, uid)
    };

    let caller = principal.user_id.into_inner();
    let grant_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM resource_grants
          WHERE person_group_id = $1
            AND grantee_user_id = $2
            AND (granted_by_id = $3 OR grantee_user_id = $3)
          LIMIT 1",
    )
    .bind(pg_id.into_inner())
    .bind(user_id.into_inner())
    .bind(caller)
    .fetch_optional(state.db.pool())
    .await?;

    let Some(gid) = grant_id else {
        return Err(ApiError::NotFound("person share grant not found".into()).into());
    };

    let grant_svc = GrantService::with_clock(state.db.clone(), state.clock.clone());
    grant_svc
        .revoke_grant(&principal, GrantId::from_uuid(gid))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/people/merge",
    tag = "People",
    request_body = MergePeopleBody,
    responses((status = 200, description = "Merge source people into target person", body = MergePeopleResponse))
)]
pub async fn merge_people_body(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<MergePeopleBody>,
) -> HttpResult<Json<MergePeopleResponse>> {
    require_permission(&principal, Permission::PersonMerge)?;
    let res = execute_merge(&state, &principal, body.target_id, &body.source_ids).await?;
    Ok(Json(res))
}

#[utoipa::path(
    post,
    path = "/people/{id}/merge",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Target Person Group ID")),
    request_body = MergePersonByIdBody,
    responses((status = 200, description = "Merge source people into target person {id}", body = MergePeopleResponse))
)]
pub async fn merge_person_by_id(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PersonGroupId>,
    Json(body): Json<MergePersonByIdBody>,
) -> HttpResult<Json<MergePeopleResponse>> {
    require_permission(&principal, Permission::PersonMerge)?;
    let res = execute_merge(&state, &principal, id, &body.ids).await?;
    Ok(Json(res))
}

#[utoipa::path(
    post,
    path = "/people/merges/{mergeId}/undo",
    tag = "People",
    params(("mergeId" = Uuid, Path, description = "Merge ID from person_group_merges")),
    responses((status = 200, description = "Undo person merge (v2027)", body = UndoPersonMergeResponse))
)]
pub async fn undo_person_merge(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(merge_id): Path<Uuid>,
) -> HttpResult<Json<UndoPersonMergeResponse>> {
    require_permission(&principal, Permission::PersonMerge)?;
    let res = execute_undo_merge(&state, &principal, merge_id).await?;
    Ok(Json(res))
}

#[utoipa::path(
    get,
    path = "/people/{id}",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Person Group ID")),
    responses((status = 200, description = "Get person", body = PersonResponseDto))
)]
pub async fn get_person(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<PersonGroupId>,
) -> HttpResult<Json<PersonResponseDto>> {
    if principal.is_shared_link() {
        return Err(ApiError::Forbidden("shared links cannot browse the people directory".into()).into());
    }

    require_permission(&principal, Permission::PersonRead)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let person = svc.get_person(&principal, id).await?;
    Ok(Json(person))
}

#[utoipa::path(
    put,
    path = "/people/{id}",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Person Group ID")),
    request_body = UpdatePersonBody,
    responses((status = 200, description = "Update person", body = PersonResponseDto))
)]
pub async fn update_person(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PersonGroupId>,
    Json(body): Json<UpdatePersonBody>,
) -> HttpResult<Json<PersonResponseDto>> {
    require_permission(&principal, Permission::PersonUpdate)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let req = UpdatePersonRequest {
        name: body.name,
        birth_date: body.birth_date,
        is_hidden: body.is_hidden,
        is_favorite: body.is_favorite,
        color: body.color,
        feature_face_asset_id: body.feature_face_asset_id,
        update_strategy: body.update_strategy.map(Into::into),
    };
    let updated = svc.update_person(&principal, id, req).await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/people/{id}",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Person Group ID")),
    responses((status = 204, description = "Delete person"))
)]
pub async fn delete_person(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PersonGroupId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PersonDelete)?;
    let deleted = delete_single_person(&state, &principal, id).await?;
    if !deleted {
        return Err(ApiError::NotFound("person not found".into()).into());
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/people/{id}/statistics",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Person Group ID")),
    responses((status = 200, description = "Get person statistics", body = PersonStatisticsResponse))
)]
pub async fn get_person_statistics(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PersonGroupId>,
) -> HttpResult<Json<PersonStatisticsResponse>> {
    require_permission(&principal, Permission::PersonStatistics)?;
    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::PersonGroup,
            Permission::PersonRead,
            id.into_inner(),
        )
        .await?;
    if !allowed {
        return Err(ApiError::NotFound("person not found or no access".into()).into());
    }

    // Count only assets that the caller actually has read access to (own, partner, or shared album)
    let assets: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT af.asset_id)
           FROM asset_faces af
          WHERE af.person_group_id = $1
            AND af.cluster_group_id = $2
            AND af.deleted_at IS NULL
            AND af.is_visible = true
            AND af.asset_deleted_at IS NULL
            AND af.asset_visibility <> 'locked'
            AND (
                af.owner_id = $3
                OR EXISTS (
                    SELECT 1 FROM v_partners vp
                     WHERE vp.shared_by_id = af.owner_id AND vp.shared_with_id = $3
                )
                OR EXISTS (
                    SELECT 1 FROM album_assets aa
                    JOIN v_album_users vau ON vau.album_id = aa.album_id
                    WHERE aa.asset_id = af.asset_id AND vau.user_id = $3
                )
                OR EXISTS (
                    SELECT 1 FROM resource_grants rg
                     WHERE rg.asset_id = af.asset_id
                       AND (rg.expires_at IS NULL OR rg.expires_at > $4)
                       AND (
                           rg.grantee_user_id = $3
                           OR EXISTS (
                               SELECT 1 FROM user_group_members ugm
                               JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                               WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $3
                           )
                       )
                )
            )",
    )
    .bind(id.into_inner())
    .bind(principal.cluster_group_id.into_inner())
    .bind(principal.user_id.into_inner())
    .bind(state.now())
    .fetch_one(state.db.pool())
    .await?;

    Ok(Json(PersonStatisticsResponse { assets }))
}

#[utoipa::path(
    get,
    path = "/people/{id}/thumbnail",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Person Group ID")),
    responses((status = 200, description = "Get person thumbnail bytes", content_type = "image/jpeg"))
)]
pub async fn get_person_thumbnail(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<PersonGroupId>,
) -> HttpResult<impl IntoResponse> {
    if principal.is_shared_link() {
        return Err(ApiError::Forbidden("shared links cannot access person thumbnails directly".into()).into());
    }
    require_permission(&principal, Permission::PersonRead)?;
    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::PersonGroup,
            Permission::PersonRead,
            id.into_inner(),
        )
        .await?;
    if !allowed {
        return Err(ApiError::NotFound("person not found or no access".into()).into());
    }
    let owner_pref = principal.user_id.into_inner();

    let row = sqlx::query(
        "SELECT pp.thumbnail_path, af.asset_visibility
           FROM person_profiles pp
           LEFT JOIN asset_faces af ON af.id = pp.face_asset_id
          WHERE pp.person_group_id = $1 AND pp.cluster_group_id = $3
          ORDER BY CASE WHEN pp.owner_id = $2 THEN 0 ELSE 1 END ASC
          LIMIT 1",
    )
    .bind(id.into_inner())
    .bind(owner_pref)
    .bind(principal.cluster_group_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("person thumbnail not found".into()))?;

    let thumb_path: String = row.get("thumbnail_path");
    let vis: Option<String> = row.get("asset_visibility");
    if thumb_path.is_empty() || vis.as_deref() == Some("locked") {
        return Err(ApiError::NotFound("person thumbnail not found".into()).into());
    }

    let key = StorageKey::parse(&thumb_path)?;
    let bytes = state.storage.get_bytes(&key).await?;
    Ok(([(header::CONTENT_TYPE, "image/jpeg")], bytes))
}

#[utoipa::path(
    put,
    path = "/people/{id}/reassign",
    tag = "People",
    params(("id" = PersonGroupId, Path, description = "Target Person Group ID")),
    request_body = ReassignFacesBody,
    responses((status = 200, description = "Reassign faces to person", body = PersonResponseDto))
)]
pub async fn reassign_person_faces(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PersonGroupId>,
    Json(body): Json<ReassignFacesBody>,
) -> HttpResult<Json<PersonResponseDto>> {
    require_permission(&principal, Permission::PersonReassign)?;
    let mut face_uuids: Vec<Uuid> = body.face_ids.into_iter().map(|f| f.into_inner()).collect();
    if let Some(single) = body.id {
        face_uuids.push(single.into_inner());
    }
    if face_uuids.is_empty() {
        return Err(ApiError::BadRequest("faceIds or id is required".into()).into());
    }

    let cg_id = principal.cluster_group_id.into_inner();
    let uid = principal.user_id.into_inner();
    let target_pg = id.into_inner();

    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::PersonGroup,
            Permission::PersonUpdate,
            target_pg,
        )
        .await?;
    if !allowed {
        return Err(ApiError::Forbidden("no write access to target person".into()).into());
    }

    let mut tx = state.db.begin().await?;
    advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(cg_id)).await?;

    let valid_faces: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM asset_faces
          WHERE id = ANY($1)
            AND owner_id = $2
            AND cluster_group_id = $3
            AND deleted_at IS NULL
            AND asset_deleted_at IS NULL
            AND asset_visibility <> 'locked'",
    )
    .bind(&face_uuids)
    .bind(uid)
    .bind(cg_id)
    .fetch_all(tx.as_conn())
    .await?;

    if valid_faces.is_empty() {
        return Err(ApiError::NotFound("no matching faces found for reassignment".into()).into());
    }

    sqlx::query(
        "UPDATE asset_faces
            SET person_group_id = $1
          WHERE id = ANY($2)",
    )
    .bind(target_pg)
    .bind(&valid_faces)
    .execute(tx.as_conn())
    .await?;

    sqlx::query(
        "INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, face_asset_id)
         VALUES ($1, $2, $3, $4)
         ON CONFLICT (owner_id, person_group_id) DO NOTHING",
    )
    .bind(uid)
    .bind(target_pg)
    .bind(cg_id)
    .bind(valid_faces[0])
    .execute(tx.as_conn())
    .await?;

    let row = sqlx::query(
        "SELECT person_group_id, name, birth_date, thumbnail_path, is_hidden, is_favorite, color, updated_at
           FROM person_profiles
          WHERE owner_id = $1 AND person_group_id = $2",
    )
    .bind(uid)
    .bind(target_pg)
    .fetch_one(tx.as_conn())
    .await?;

    tx.commit().await?;
    Ok(Json(person_dto_from_pg_row(&row)))
}

async fn delete_single_person(
    state: &AppState,
    principal: &Principal,
    id: PersonGroupId,
) -> Result<bool, ApiError> {
    let uid = principal.user_id.into_inner();
    let cg_id = principal.cluster_group_id.into_inner();
    let pg_id = id.into_inner();

    let mut tx = state.db.begin().await?;
    advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(cg_id)).await?;

    let pg_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
    )
    .bind(pg_id)
    .bind(cg_id)
    .fetch_one(tx.as_conn())
    .await?;
    if !pg_exists {
        return Ok(false);
    }

    let del_profiles = sqlx::query(
        "DELETE FROM person_profiles WHERE person_group_id = $1 AND owner_id = $2",
    )
    .bind(pg_id)
    .bind(uid)
    .execute(tx.as_conn())
    .await?;

    let unassign_faces = sqlx::query(
        "UPDATE asset_faces SET person_group_id = NULL WHERE person_group_id = $1 AND owner_id = $2",
    )
    .bind(pg_id)
    .bind(uid)
    .execute(tx.as_conn())
    .await?;

    sqlx::query("DELETE FROM resource_grants WHERE person_group_id = $1 AND granted_by_id = $2")
        .bind(pg_id)
        .bind(uid)
        .execute(tx.as_conn())
        .await?;

    if del_profiles.rows_affected() == 0 && unassign_faces.rows_affected() == 0 {
        return Err(ApiError::Forbidden(
            "caller does not own faces or profile for this person".into(),
        ));
    }

    let remaining: bool = sqlx::query_scalar(
        "SELECT (
            EXISTS(SELECT 1 FROM person_profiles WHERE person_group_id = $1)
            OR EXISTS(SELECT 1 FROM asset_faces WHERE person_group_id = $1)
        )",
    )
    .bind(pg_id)
    .fetch_one(tx.as_conn())
    .await?;

    if !remaining {
        sqlx::query("DELETE FROM person_groups WHERE id = $1 AND cluster_group_id = $2")
            .bind(pg_id)
            .bind(cg_id)
            .execute(tx.as_conn())
            .await?;
    }

    tx.commit().await?;
    Ok(true)
}

async fn execute_merge(
    state: &AppState,
    principal: &Principal,
    target_id: PersonGroupId,
    source_ids: &[PersonGroupId],
) -> Result<MergePeopleResponse, ApiError> {
    if source_ids.is_empty() {
        return Err(ApiError::BadRequest(
            "at least one source person group is required".into(),
        ));
    }

    let mut dedup_sources: Vec<Uuid> = Vec::with_capacity(source_ids.len());
    let mut seen = HashSet::new();
    for &sid in source_ids {
        if sid == target_id {
            return Err(ApiError::BadRequest(
                "cannot merge a person group into itself".into(),
            ));
        }
        if seen.insert(sid.into_inner()) {
            dedup_sources.push(sid.into_inner());
        }
    }

    let cg_id = principal.cluster_group_id.into_inner();
    let target_uuid = target_id.into_inner();

    let mut tx = state.db.begin().await?;
    advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(cg_id)).await?;

    let target_ok: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
    )
    .bind(target_uuid)
    .bind(cg_id)
    .fetch_one(tx.as_conn())
    .await?;
    if !target_ok {
        return Err(ApiError::NotFound(format!(
            "target person group {target_id} not found in cluster group"
        )));
    }

    let valid_sources: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM person_groups WHERE id = ANY($1) AND cluster_group_id = $2",
    )
    .bind(&dedup_sources)
    .bind(cg_id)
    .fetch_one(tx.as_conn())
    .await?;
    if valid_sources as usize != dedup_sources.len() {
        return Err(ApiError::NotFound(
            "one or more source person groups not found in cluster group".into(),
        ));
    }

    let mut merge_ids = Vec::with_capacity(dedup_sources.len());
    let mut moved_faces = 0usize;

    for source_uuid in dedup_sources {
        let profile_rows = sqlx::query(
            "SELECT owner_id, person_group_id, cluster_group_id, name, thumbnail_path,
                    face_asset_id, birth_date, is_hidden, is_favorite, color
               FROM person_profiles
              WHERE person_group_id = $1 AND cluster_group_id = $2",
        )
        .bind(source_uuid)
        .bind(cg_id)
        .fetch_all(tx.as_conn())
        .await?;

        let snapshots: Vec<ProfileSnapshot> = profile_rows
            .into_iter()
            .map(|r| ProfileSnapshot {
                owner_id: r.get("owner_id"),
                person_group_id: r.get("person_group_id"),
                cluster_group_id: r.get("cluster_group_id"),
                name: r.get("name"),
                thumbnail_path: r.get("thumbnail_path"),
                face_asset_id: r.get("face_asset_id"),
                birth_date: r.get("birth_date"),
                is_hidden: r.get("is_hidden"),
                is_favorite: r.get("is_favorite"),
                color: r.get("color"),
            })
            .collect();

        let prev_profiles_json = serde_json::to_value(&snapshots)
            .map_err(|e| ApiError::Internal(format!("serialize profiles: {e}")))?;

        let merge_id = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO person_group_merges (
                id, cluster_group_id, source_person_group_id, target_person_group_id,
                merged_by_user_id, previous_profiles
             ) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(merge_id)
        .bind(cg_id)
        .bind(source_uuid)
        .bind(target_uuid)
        .bind(principal.user_id.into_inner())
        .bind(&prev_profiles_json)
        .execute(tx.as_conn())
        .await?;

        let face_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM asset_faces WHERE person_group_id = $1 AND cluster_group_id = $2",
        )
        .bind(source_uuid)
        .bind(cg_id)
        .fetch_all(tx.as_conn())
        .await?;

        if !face_ids.is_empty() {
            sqlx::query(
                "INSERT INTO person_group_merge_faces (merge_id, face_id, previous_person_group_id)
                 SELECT $1, fid, $2 FROM unnest($3::uuid[]) AS fid",
            )
            .bind(merge_id)
            .bind(source_uuid)
            .bind(&face_ids)
            .execute(tx.as_conn())
            .await?;

            sqlx::query("UPDATE asset_faces SET person_group_id = $1 WHERE id = ANY($2)")
                .bind(target_uuid)
                .bind(&face_ids)
                .execute(tx.as_conn())
                .await?;

            moved_faces += face_ids.len();
        }

        // Preserve other cluster-group users' person_profiles on target_uuid before deleting source_uuid
        for snap in &snapshots {
            sqlx::query(
                "INSERT INTO person_profiles (
                    owner_id, person_group_id, cluster_group_id, name, thumbnail_path,
                    face_asset_id, birth_date, is_hidden, is_favorite, color
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (owner_id, person_group_id) DO NOTHING",
            )
            .bind(snap.owner_id)
            .bind(target_uuid)
            .bind(cg_id)
            .bind(&snap.name)
            .bind(&snap.thumbnail_path)
            .bind(snap.face_asset_id)
            .bind(snap.birth_date)
            .bind(snap.is_hidden)
            .bind(snap.is_favorite)
            .bind(&snap.color)
            .execute(tx.as_conn())
            .await?;
        }

        sqlx::query("DELETE FROM person_groups WHERE id = $1 AND cluster_group_id = $2")
            .bind(source_uuid)
            .bind(cg_id)
            .execute(tx.as_conn())
            .await?;

        merge_ids.push(merge_id);
    }

    // Recompute person_group_centroids for target_uuid from remaining face_embeddings
    recompute_person_group_centroids(&mut tx, target_uuid).await?;

    tx.commit().await?;
    Ok(MergePeopleResponse {
        merge_ids,
        target_person_group_id: target_id,
        moved_faces,
    })
}

async fn recompute_person_group_centroids(
    tx: &mut immich_db::Tx<'_>,
    person_group_id: Uuid,
) -> Result<(), ApiError> {
    sqlx::query("DELETE FROM person_group_centroids WHERE person_group_id = $1")
        .bind(person_group_id)
        .execute(tx.as_conn())
        .await?;

    sqlx::query(
        "INSERT INTO person_group_centroids (person_group_id, embedding_space_id, centroid, sample_count, updated_at)
         SELECT af.person_group_id, fe.embedding_space_id, AVG(fe.embedding), COUNT(*)::int, clock_timestamp()
           FROM asset_faces af
           JOIN face_embeddings fe ON fe.face_id = af.id
          WHERE af.person_group_id = $1
            AND af.deleted_at IS NULL
            AND af.is_visible = true
          GROUP BY af.person_group_id, fe.embedding_space_id",
    )
    .bind(person_group_id)
    .execute(tx.as_conn())
    .await?;
    Ok(())
}

async fn execute_undo_merge(
    state: &AppState,
    principal: &Principal,
    merge_id: Uuid,
) -> Result<UndoPersonMergeResponse, ApiError> {
    let cg_id = principal.cluster_group_id.into_inner();
    let mut tx = state.db.begin().await?;
    advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(cg_id)).await?;

    let merge_row = sqlx::query(
        "SELECT source_person_group_id, target_person_group_id, previous_profiles
           FROM person_group_merges
          WHERE id = $1 AND cluster_group_id = $2
          FOR UPDATE",
    )
    .bind(merge_id)
    .bind(cg_id)
    .fetch_optional(tx.as_conn())
    .await?
    .ok_or_else(|| ApiError::NotFound(format!("merge {merge_id} not found")))?;

    let source_uuid: Uuid = merge_row.get("source_person_group_id");
    let target_uuid: Uuid = merge_row.get("target_person_group_id");
    let prev_profiles_json: serde_json::Value = merge_row.get("previous_profiles");

    sqlx::query(
        "INSERT INTO person_groups (id, cluster_group_id)
         VALUES ($1, $2)
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(source_uuid)
    .bind(cg_id)
    .execute(tx.as_conn())
    .await?;

    let restored = sqlx::query(
        "UPDATE asset_faces af
            SET person_group_id = pmf.previous_person_group_id
           FROM person_group_merge_faces pmf
          WHERE pmf.merge_id = $1
            AND af.id = pmf.face_id
            AND af.person_group_id = $2",
    )
    .bind(merge_id)
    .bind(target_uuid)
    .execute(tx.as_conn())
    .await?;

    if let Ok(snapshots) = serde_json::from_value::<Vec<ProfileSnapshot>>(prev_profiles_json) {
        for snap in snapshots {
            let user_ok: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM users WHERE id = $1 AND cluster_group_id = $2)",
            )
            .bind(snap.owner_id)
            .bind(cg_id)
            .fetch_one(tx.as_conn())
            .await?;
            if !user_ok {
                continue;
            }

            let valid_face: Option<Uuid> = if let Some(fid) = snap.face_asset_id {
                sqlx::query_scalar(
                    "SELECT id FROM asset_faces
                      WHERE id = $1 AND deleted_at IS NULL AND asset_visibility <> 'locked'",
                )
                .bind(fid)
                .fetch_optional(tx.as_conn())
                .await?
            } else {
                None
            };

            sqlx::query(
                "INSERT INTO person_profiles (
                    owner_id, person_group_id, cluster_group_id, name, thumbnail_path,
                    face_asset_id, birth_date, is_hidden, is_favorite, color
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                 ON CONFLICT (owner_id, person_group_id) DO NOTHING",
            )
            .bind(snap.owner_id)
            .bind(source_uuid)
            .bind(cg_id)
            .bind(snap.name)
            .bind(snap.thumbnail_path)
            .bind(valid_face)
            .bind(snap.birth_date)
            .bind(snap.is_hidden)
            .bind(snap.is_favorite)
            .bind(snap.color)
            .execute(tx.as_conn())
            .await?;
        }
    }

    sqlx::query("DELETE FROM person_group_merges WHERE id = $1")
        .bind(merge_id)
        .execute(tx.as_conn())
        .await?;

    // Recompute centroids for both restored source and updated target person groups
    recompute_person_group_centroids(&mut tx, source_uuid).await?;
    recompute_person_group_centroids(&mut tx, target_uuid).await?;

    tx.commit().await?;
    Ok(UndoPersonMergeResponse {
        merge_id,
        source_person_group_id: PersonGroupId::from_uuid(source_uuid),
        target_person_group_id: PersonGroupId::from_uuid(target_uuid),
        restored_faces: restored.rows_affected() as usize,
    })
}

fn person_dto_from_pg_row(row: &sqlx::postgres::PgRow) -> PersonResponseDto {
    PersonResponseDto {
        id: PersonGroupId::from_uuid(row.get("person_group_id")),
        name: row.get("name"),
        birth_date: row.get("birth_date"),
        thumbnail_path: row.get("thumbnail_path"),
        is_hidden: row.get("is_hidden"),
        is_favorite: row.get("is_favorite"),
        color: row.get("color"),
        updated_at: row.get("updated_at"),
    }
}
