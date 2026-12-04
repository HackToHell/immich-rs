use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, Permission, SharingDirection, UserId, UserResponseDto};
use immich_sharing::{PartnerResponseDto, PartnerService};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListPartnersQuery {
    pub direction: SharingDirection,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct CreatePartnerPathQuery {
    pub in_timeline: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreatePartnerBody {
    #[serde(alias = "partnerId")]
    pub shared_with_id: UserId,
    pub in_timeline: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OptionalInTimelineBody {
    pub in_timeline: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePartnerBody {
    pub in_timeline: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PartnerResponse {
    #[serde(flatten)]
    pub user: UserResponseDto,
    pub in_timeline: bool,
}

impl From<PartnerResponseDto> for PartnerResponse {
    fn from(d: PartnerResponseDto) -> Self {
        Self {
            user: d.user,
            in_timeline: d.in_timeline,
        }
    }
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_partners, create_partner_body))
        .routes(routes!(
            create_partner_path,
            update_partner,
            remove_partner
        ))
}

#[utoipa::path(
    get,
    path = "/partners",
    tag = "Partners",
    params(ListPartnersQuery),
    responses((status = 200, description = "List partners", body = [PartnerResponse]))
)]
pub async fn list_partners(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<ListPartnersQuery>,
) -> HttpResult<Json<Vec<PartnerResponse>>> {
    require_permission(&principal, Permission::PartnerRead)?;
    let svc = PartnerService::with_clock(state.db.clone(), state.clock.clone());
    let list = svc.list_partners(&principal, query.direction).await?;
    Ok(Json(list.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    post,
    path = "/partners",
    tag = "Partners",
    request_body = CreatePartnerBody,
    responses((status = 201, description = "Create partner", body = PartnerResponse))
)]
pub async fn create_partner_body(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreatePartnerBody>,
) -> HttpResult<(StatusCode, Json<PartnerResponse>)> {
    require_permission(&principal, Permission::PartnerCreate)?;
    let svc = PartnerService::with_clock(state.db.clone(), state.clock.clone());
    let created = svc
        .create_partner(&principal, body.shared_with_id, body.in_timeline)
        .await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

#[utoipa::path(
    post,
    path = "/partners/{id}",
    tag = "Partners",
    params(
        ("id" = UserId, Path, description = "Partner user ID"),
        CreatePartnerPathQuery
    ),
    request_body(content = Option<OptionalInTimelineBody>, description = "Optional partner preferences"),
    responses((status = 201, description = "Create partner by path ID", body = PartnerResponse))
)]
pub async fn create_partner_path(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserId>,
    Query(query): Query<CreatePartnerPathQuery>,
    body: Bytes,
) -> HttpResult<(StatusCode, Json<PartnerResponse>)> {
    require_permission(&principal, Permission::PartnerCreate)?;
    let body_in_timeline = if body.is_empty() {
        None
    } else {
        let parsed: OptionalInTimelineBody = serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON body: {e}")))?;
        parsed.in_timeline
    };
    let svc = PartnerService::with_clock(state.db.clone(), state.clock.clone());
    let created = svc
        .create_partner(&principal, id, body_in_timeline.or(query.in_timeline))
        .await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

#[utoipa::path(
    put,
    path = "/partners/{id}",
    tag = "Partners",
    params(("id" = UserId, Path, description = "Partner user ID (sharedById)")),
    request_body = UpdatePartnerBody,
    responses((status = 200, description = "Update partner inTimeline preference", body = PartnerResponse))
)]
pub async fn update_partner(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserId>,
    Json(body): Json<UpdatePartnerBody>,
) -> HttpResult<Json<PartnerResponse>> {
    require_permission(&principal, Permission::PartnerUpdate)?;
    let svc = PartnerService::with_clock(state.db.clone(), state.clock.clone());
    let updated = svc
        .update_partner_preferences(&principal, id, body.in_timeline)
        .await?;
    Ok(Json(updated.into()))
}

#[utoipa::path(
    delete,
    path = "/partners/{id}",
    tag = "Partners",
    params(("id" = UserId, Path, description = "Partner user ID (sharedWithId)")),
    responses((status = 204, description = "Remove partner"))
)]
pub async fn remove_partner(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PartnerDelete)?;
    let svc = PartnerService::with_clock(state.db.clone(), state.clock.clone());
    svc.remove_partner(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
