use crate::auth::{build_access_cookie, create_session_and_login_response};
use crate::dtos::{
    LoginResponseDto, PasskeyAuthStartDto, PasskeyResponseDto, PasskeyUpdateDto, USER_SELECT_COLS,
};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use axum_extra::extract::cookie::CookieJar;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, ApiResult, PasskeyId, Permission};
use serde::Deserialize;
use sqlx::Row;
use url::Url;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;
use webauthn_rs::prelude::*;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(start_registration))
        .routes(routes!(finish_registration))
        .routes(routes!(start_authentication))
        .routes(routes!(finish_authentication))
        .routes(routes!(search_passkeys))
        .routes(routes!(get_passkey, update_passkey, delete_passkey))
}

fn build_webauthn(state: &AppState) -> ApiResult<Webauthn> {
    let raw_url = &state.config.app.public_url;
    let parsed = Url::parse(raw_url)
        .unwrap_or_else(|_| Url::parse("http://localhost:2283").expect("valid fallback url"));
    let (rp_id, rp_origin) = match parsed.domain() {
        Some(domain) => (domain.to_string(), parsed),
        None => (
            "localhost".to_string(),
            Url::parse("http://localhost:2283").expect("valid fallback url"),
        ),
    };
    WebauthnBuilder::new(&rp_id, &rp_origin)
        .map_err(|e| ApiError::Internal(format!("webauthn config error: {e}")))?
        .rp_name("Immich")
        .allow_any_port(true)
        .build()
        .map_err(|e| ApiError::Internal(format!("webauthn build error: {e}")))
}

#[derive(Debug, Deserialize)]
struct ClientDataChallenge {
    challenge: String,
}

fn extract_challenge_from_client_data(client_data_bytes: &[u8]) -> ApiResult<String> {
    let parsed: ClientDataChallenge = serde_json::from_slice(client_data_bytes)
        .map_err(|e| ApiError::BadRequest(format!("invalid clientDataJSON: {e}")))?;
    Ok(parsed.challenge)
}

fn passkey_dto_from_row(row: &sqlx::postgres::PgRow) -> PasskeyResponseDto {
    PasskeyResponseDto {
        id: PasskeyId::from_uuid(row.get("id")),
        name: row.get("name"),
        credential_id: row.get("credential_id"),
        transports: row.get("transports"),
        backed_up: row.get("backed_up"),
        device_type: row.get("device_type"),
        used_at: row.get("used_at"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

#[utoipa::path(
    post,
    path = "/passkeys/registration/start",
    tag = "Passkeys",
    operation_id = "startRegistration",
    responses(
        (status = 200, description = "WebAuthn registration challenge", body = serde_json::Value)
    )
)]
pub async fn start_registration(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<serde_json::Value>> {
    if principal.session.is_none() {
        return Err(ApiError::Forbidden(
            "interactive session required to register passkeys".into(),
        )
        .into());
    }
    let webauthn = build_webauthn(&state)?;
    let uid = principal.user_id.into_inner();

    let user_row = sqlx::query("SELECT email, name FROM users WHERE id = $1 AND deleted_at IS NULL")
        .bind(uid)
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("user not found".into()))?;

    let email: String = user_row.get("email");
    let name: String = user_row.get("name");
    let display_name = if name.trim().is_empty() {
        email.as_str()
    } else {
        name.as_str()
    };

    let existing_creds: Vec<Vec<u8>> =
        sqlx::query_scalar("SELECT public_key FROM passkeys WHERE user_id = $1")
            .bind(uid)
            .fetch_all(state.db.pool())
            .await?;

    let exclude_ids: Vec<CredentialID> = existing_creds
        .iter()
        .filter_map(|bytes| serde_json::from_slice::<Passkey>(bytes).ok())
        .map(|pk| pk.cred_id().clone())
        .collect();
    let exclude = if exclude_ids.is_empty() {
        None
    } else {
        Some(exclude_ids)
    };

    let (ccr, reg_state) = webauthn
        .start_passkey_registration(uid, &email, display_name, exclude)
        .map_err(|e| ApiError::Internal(format!("failed to start passkey registration: {e}")))?;

    let challenge_b64 = URL_SAFE_NO_PAD.encode(&*ccr.public_key.challenge);
    let expires_at = state.now() + Duration::minutes(5);
    let state_json = serde_json::to_value(&reg_state)
        .map_err(|e| ApiError::Internal(format!("failed to serialize registration state: {e}")))?;

    sqlx::query(
        "INSERT INTO auth_challenges (type, challenge, user_id, payload, expires_at)
         VALUES ('PasskeyRegistration', $1, $2, $3, $4)",
    )
    .bind(&challenge_b64)
    .bind(uid)
    .bind(state_json)
    .bind(expires_at)
    .execute(state.db.pool())
    .await?;

    let ccr_json = serde_json::to_value(&ccr)
        .map_err(|e| ApiError::Internal(format!("failed to serialize challenge response: {e}")))?;
    Ok(Json(ccr_json))
}

#[utoipa::path(
    post,
    path = "/passkeys/registration/finish",
    tag = "Passkeys",
    operation_id = "finishRegistration",
    request_body = serde_json::Value,
    responses(
        (status = 201, description = "Passkey registered", body = PasskeyResponseDto),
        (status = 400, description = "Invalid passkey registration response")
    )
)]
pub async fn finish_registration(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(mut body): Json<serde_json::Value>,
) -> HttpResult<(StatusCode, Json<PasskeyResponseDto>)> {
    if principal.session.is_none() {
        return Err(ApiError::Forbidden(
            "interactive session required to register passkeys".into(),
        )
        .into());
    }
    let webauthn = build_webauthn(&state)?;
    let uid = principal.user_id.into_inner();
    let name: Option<String> = body
        .as_object_mut()
        .and_then(|map| map.remove("name"))
        .and_then(|v| v.as_str().map(str::to_string));

    let reg: RegisterPublicKeyCredential = serde_json::from_value(body)
        .map_err(|e| ApiError::BadRequest(format!("invalid RegisterPublicKeyCredential: {e}")))?;

    let challenge_b64 = extract_challenge_from_client_data(reg.response.client_data_json.as_ref())?;
    let now = state.now();

    let challenge_row = sqlx::query(
        "DELETE FROM auth_challenges
          WHERE type = 'PasskeyRegistration' AND user_id = $1 AND challenge = $2 AND expires_at > $3
         RETURNING payload",
    )
    .bind(uid)
    .bind(&challenge_b64)
    .bind(now)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::BadRequest("invalid or expired passkey registration challenge".into()))?;

    let payload_val: serde_json::Value = challenge_row.get("payload");
    let reg_state: PasskeyRegistration = serde_json::from_value(payload_val)
        .map_err(|e| ApiError::Internal(format!("corrupt registration state: {e}")))?;

    let passkey = webauthn
        .finish_passkey_registration(&reg, &reg_state)
        .map_err(|e| ApiError::BadRequest(format!("passkey verification failed: {e}")))?;

    let cred_id_str = URL_SAFE_NO_PAD.encode(&**passkey.cred_id());
    let public_key_bytes = serde_json::to_vec(&passkey)
        .map_err(|e| ApiError::Internal(format!("serialize passkey failed: {e}")))?;
    let transports: Vec<String> = reg
        .response
        .transports
        .as_ref()
        .map(|ts| ts.iter().map(|t| format!("{t:?}").to_lowercase()).collect())
        .unwrap_or_default();

    let pk_id = Uuid::now_v7();
    let row = sqlx::query(
        "INSERT INTO passkeys (id, user_id, name, credential_id, public_key, counter, transports, backed_up, device_type)
         VALUES ($1, $2, $3, $4, $5, 0, $6, false, 'multiDevice')
         RETURNING id, name, credential_id, transports, backed_up, device_type, used_at, created_at, updated_at",
    )
    .bind(pk_id)
    .bind(uid)
    .bind(name)
    .bind(&cred_id_str)
    .bind(&public_key_bytes)
    .bind(&transports)
    .fetch_one(state.db.pool())
    .await
    .map_err(|e| {
        if let sqlx::Error::Database(ref db_err) = e
            && db_err.code().as_deref() == Some("23505")
        {
            return ApiError::Conflict("passkey credential already registered".into());
        }
        ApiError::Database(e)
    })?;

    Ok((StatusCode::CREATED, Json(passkey_dto_from_row(&row))))
}

#[utoipa::path(
    post,
    path = "/passkeys/authentication/start",
    tag = "Passkeys",
    operation_id = "startAuthentication",
    request_body = Option<PasskeyAuthStartDto>,
    responses(
        (status = 200, description = "WebAuthn authentication challenge", body = serde_json::Value),
        (status = 400, description = "No passkeys found")
    )
)]
pub async fn start_authentication(
    State(state): State<AppState>,
    body: Option<Json<PasskeyAuthStartDto>>,
) -> HttpResult<Json<serde_json::Value>> {
    let webauthn = build_webauthn(&state)?;
    let email_opt = body.and_then(|Json(b)| b.email).map(|e| e.trim().to_lowercase());

    let (user_id_opt, key_blobs): (Option<Uuid>, Vec<Vec<u8>>) = if let Some(ref email) = email_opt {
        let uid: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM users WHERE LOWER(email) = $1 AND status = 'active' AND deleted_at IS NULL",
        )
        .bind(email)
        .fetch_optional(state.db.pool())
        .await?;
        let Some(uid) = uid else {
            return Err(ApiError::BadRequest("No passkeys found for user".into()).into());
        };
        let blobs: Vec<Vec<u8>> =
            sqlx::query_scalar("SELECT public_key FROM passkeys WHERE user_id = $1")
                .bind(uid)
                .fetch_all(state.db.pool())
                .await?;
        (Some(uid), blobs)
    } else {
        let blobs: Vec<Vec<u8>> = sqlx::query_scalar(
            "SELECT p.public_key
               FROM passkeys p
               JOIN users u ON u.id = p.user_id
              WHERE u.status = 'active' AND u.deleted_at IS NULL
              ORDER BY p.created_at DESC
              LIMIT 100",
        )
        .fetch_all(state.db.pool())
        .await?;
        (None, blobs)
    };

    let passkeys: Vec<Passkey> = key_blobs
        .iter()
        .filter_map(|b| serde_json::from_slice::<Passkey>(b).ok())
        .collect();
    if passkeys.is_empty() {
        return Err(ApiError::BadRequest("No passkeys available".into()).into());
    }

    let (rcr, auth_state) = webauthn
        .start_passkey_authentication(&passkeys)
        .map_err(|e| ApiError::Internal(format!("failed to start passkey authentication: {e}")))?;

    let challenge_b64 = URL_SAFE_NO_PAD.encode(&*rcr.public_key.challenge);
    let expires_at = state.now() + Duration::minutes(5);
    let state_json = serde_json::to_value(&auth_state)
        .map_err(|e| ApiError::Internal(format!("failed to serialize auth state: {e}")))?;

    sqlx::query(
        "INSERT INTO auth_challenges (type, challenge, user_id, payload, expires_at)
         VALUES ('PasskeyAuthentication', $1, $2, $3, $4)",
    )
    .bind(&challenge_b64)
    .bind(user_id_opt)
    .bind(state_json)
    .bind(expires_at)
    .execute(state.db.pool())
    .await?;

    let rcr_json = serde_json::to_value(&rcr)
        .map_err(|e| ApiError::Internal(format!("failed to serialize challenge: {e}")))?;
    Ok(Json(rcr_json))
}

#[utoipa::path(
    post,
    path = "/passkeys/authentication/finish",
    tag = "Passkeys",
    operation_id = "finishAuthentication",
    request_body = serde_json::Value,
    responses(
        (status = 201, description = "Passkey authentication succeeded", body = LoginResponseDto),
        (status = 401, description = "Invalid passkey assertion")
    )
)]
pub async fn finish_authentication(
    State(state): State<AppState>,
    jar: CookieJar,
    Json(body): Json<serde_json::Value>,
) -> HttpResult<(StatusCode, CookieJar, Json<LoginResponseDto>)> {
    let webauthn = build_webauthn(&state)?;
    let cred: PublicKeyCredential = serde_json::from_value(body)
        .map_err(|e| ApiError::BadRequest(format!("invalid PublicKeyCredential: {e}")))?;

    let challenge_b64 = extract_challenge_from_client_data(cred.response.client_data_json.as_ref())?;
    let now = state.now();

    let challenge_row = sqlx::query(
        "DELETE FROM auth_challenges
          WHERE type = 'PasskeyAuthentication' AND challenge = $1 AND expires_at > $2
         RETURNING payload",
    )
    .bind(&challenge_b64)
    .bind(now)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::Unauthorized("invalid or expired passkey challenge".into()))?;

    let payload_val: serde_json::Value = challenge_row.get("payload");
    let auth_state: PasskeyAuthentication = serde_json::from_value(payload_val)
        .map_err(|e| ApiError::Internal(format!("corrupt passkey auth state: {e}")))?;

    let auth_result = webauthn
        .finish_passkey_authentication(&cred, &auth_state)
        .map_err(|e| ApiError::Unauthorized(format!("passkey authentication failed: {e}")))?;

    let cred_id_str = URL_SAFE_NO_PAD.encode(&**auth_result.cred_id());
    let pk_row = sqlx::query(
        "SELECT id, user_id, public_key, counter FROM passkeys WHERE credential_id = $1",
    )
    .bind(&cred_id_str)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::Unauthorized("passkey not registered".into()))?;

    let pk_id: Uuid = pk_row.get("id");
    let user_id: Uuid = pk_row.get("user_id");
    let stored_counter: i64 = pk_row.get("counter");
    let new_counter = i64::from(auth_result.counter());
    if new_counter > 0 && new_counter <= stored_counter {
        return Err(ApiError::Unauthorized("passkey counter regression detected".into()).into());
    }

    let pk_bytes: Vec<u8> = pk_row.get("public_key");
    let mut passkey: Passkey = serde_json::from_slice(&pk_bytes)
        .map_err(|e| ApiError::Internal(format!("corrupt stored passkey: {e}")))?;
    let _ = passkey.update_credential(&auth_result);
    let updated_bytes = serde_json::to_vec(&passkey)
        .map_err(|e| ApiError::Internal(format!("serialize passkey failed: {e}")))?;

    sqlx::query(
        "UPDATE passkeys
            SET public_key = $2,
                counter = $3,
                backed_up = $4,
                used_at = $5
          WHERE id = $1",
    )
    .bind(pk_id)
    .bind(&updated_bytes)
    .bind(new_counter)
    .bind(auth_result.backup_state())
    .bind(now)
    .execute(state.db.pool())
    .await?;

    let sql = format!(
        "SELECT {USER_SELECT_COLS} FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL"
    );
    let user_row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(user_id)
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::Unauthorized("user account not active".into()))?;

    let (token, dto) = create_session_and_login_response(
        &state,
        &user_row,
        "Web",
        "Passkey",
        None,
        None,
        None,
    )
    .await?;

    let jar = jar.add(build_access_cookie(&state, token));
    Ok((StatusCode::CREATED, jar, Json(dto)))
}

#[utoipa::path(
    get,
    path = "/passkeys",
    tag = "Passkeys",
    operation_id = "searchPasskeys",
    responses(
        (status = 200, description = "User passkeys", body = [PasskeyResponseDto])
    )
)]
pub async fn search_passkeys(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<PasskeyResponseDto>>> {
    require_permission(&principal, Permission::PasskeyRead)?;

    let rows = sqlx::query(
        "SELECT id, name, credential_id, transports, backed_up, device_type, used_at, created_at, updated_at
           FROM passkeys
          WHERE user_id = $1
          ORDER BY created_at DESC",
    )
    .bind(principal.user_id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(rows.iter().map(passkey_dto_from_row).collect()))
}

#[utoipa::path(
    get,
    path = "/passkeys/{id}",
    tag = "Passkeys",
    operation_id = "getPasskey",
    params(
        ("id" = Uuid, Path, description = "Passkey ID")
    ),
    responses(
        (status = 200, description = "Passkey details", body = PasskeyResponseDto),
        (status = 404, description = "Passkey not found")
    )
)]
pub async fn get_passkey(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PasskeyId>,
) -> HttpResult<Json<PasskeyResponseDto>> {
    require_permission(&principal, Permission::PasskeyRead)?;

    let row = sqlx::query(
        "SELECT id, name, credential_id, transports, backed_up, device_type, used_at, created_at, updated_at
           FROM passkeys
          WHERE id = $1 AND user_id = $2",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("passkey not found".into()))?;

    Ok(Json(passkey_dto_from_row(&row)))
}

#[utoipa::path(
    patch,
    path = "/passkeys/{id}",
    tag = "Passkeys",
    operation_id = "updatePasskey",
    params(
        ("id" = Uuid, Path, description = "Passkey ID")
    ),
    request_body = PasskeyUpdateDto,
    responses(
        (status = 200, description = "Passkey updated", body = PasskeyResponseDto),
        (status = 404, description = "Passkey not found")
    )
)]
pub async fn update_passkey(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PasskeyId>,
    Json(req): Json<PasskeyUpdateDto>,
) -> HttpResult<Json<PasskeyResponseDto>> {
    require_permission(&principal, Permission::PasskeyUpdate)?;

    let row = sqlx::query(
        "UPDATE passkeys
            SET name = $3
          WHERE id = $1 AND user_id = $2
         RETURNING id, name, credential_id, transports, backed_up, device_type, used_at, created_at, updated_at",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .bind(req.name.trim())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("passkey not found".into()))?;

    Ok(Json(passkey_dto_from_row(&row)))
}

#[utoipa::path(
    delete,
    path = "/passkeys/{id}",
    tag = "Passkeys",
    operation_id = "deletePasskey",
    params(
        ("id" = Uuid, Path, description = "Passkey ID")
    ),
    responses(
        (status = 204, description = "Passkey deleted"),
        (status = 404, description = "Passkey not found")
    )
)]
pub async fn delete_passkey(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PasskeyId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PasskeyDelete)?;

    let res = sqlx::query("DELETE FROM passkeys WHERE id = $1 AND user_id = $2")
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound("passkey not found".into()).into());
    }

    Ok(StatusCode::NO_CONTENT)
}

#[allow(dead_code)]
fn _unused_dt(_dt: DateTime<Utc>) {}
