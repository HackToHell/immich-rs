use crate::dtos::{
    user_dto_from_row, AdminSignUpDto, AuthCodeExchangeDto, AuthCodeResponseDto,
    AuthStatusResponseDto, ChangePasswordDto, CreateAuthCodeDto, LoginCredentialDto,
    LoginResponseDto, LogoutResponseDto, OAuthAuthorizeResponseDto, OAuthBackchannelLogoutDto,
    OAuthCallbackDto, OAuthConfigDto, PinCodeChangeDto, PinCodeResetDto, PinCodeSetupDto,
    SessionUnlockDto, ValidateAccessTokenResponseDto, USER_SELECT_COLS,
};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Json;
use axum_extra::extract::cookie::{Cookie, CookieJar, SameSite};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Duration, Utc};
use immich_api_core::{
    generate_token, hash_secret, require_admin, require_permission, sha256_bytes, verify_secret,
    verify_secret_blocking, AdminUser, AppState, AuthUser, HttpError, HttpResult, OptionalAuth,
    COOKIE_ACCESS_TOKEN,
};
use immich_core::{ApiError, ApiResult, Permission, UserId};
use openidconnect::core::{
    CoreAuthenticationFlow, CoreClient, CoreProviderMetadata,
};
use openidconnect::{
    AsyncHttpClient, AuthorizationCode, ClientId, ClientSecret, CsrfToken, IssuerUrl, Nonce,
    OAuth2TokenResponse, PkceCodeChallenge, PkceCodeVerifier, RedirectUrl, Scope, TokenResponse,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use url::Url;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_auth_status))
        .routes(routes!(sign_up_admin))
        .routes(routes!(login))
        .routes(routes!(logout))
        .routes(routes!(validate_access_token))
        .routes(routes!(change_password))
        .routes(routes!(setup_pin_code, change_pin_code, reset_pin_code))
        .routes(routes!(lock_auth_session))
        .routes(routes!(unlock_auth_session))
        .routes(routes!(create_auth_code))
        .routes(routes!(exchange_auth_code))
        .routes(routes!(start_oauth))
        .routes(routes!(finish_oauth))
        .routes(routes!(link_oauth_account))
        .routes(routes!(unlink_oauth_account))
        .routes(routes!(redirect_oauth_to_mobile))
        .routes(routes!(logout_oauth))
        .routes(routes!(unlink_all_oauth_accounts_admin))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OAuthStatePayload {
    kind: String,
    pkce_verifier: String,
    nonce: String,
    redirect_uri: String,
}

#[derive(Debug, Clone)]
struct ReqwestOidcClient {
    client: reqwest::Client,
}

impl ReqwestOidcClient {
    fn new(state: &AppState) -> ApiResult<Self> {
        let client = reqwest::Client::builder()
            .timeout(state.config.app.timeouts.outbound_http())
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| ApiError::Internal(format!("failed to build HTTP client: {e}")))?;
        Ok(Self { client })
    }
}

#[derive(Debug)]
struct OidcHttpError(String);

impl std::fmt::Display for OidcHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "HTTP client error: {}", self.0)
    }
}

impl std::error::Error for OidcHttpError {}

impl<'c> AsyncHttpClient<'c> for ReqwestOidcClient {
    type Error = OidcHttpError;
    type Future = Pin<
        Box<dyn Future<Output = Result<openidconnect::HttpResponse, Self::Error>> + Send + 'c>,
    >;

    fn call(&'c self, request: openidconnect::HttpRequest) -> Self::Future {
        let client = self.client.clone();
        Box::pin(async move {
            let (parts, body) = request.into_parts();
            let method = reqwest::Method::from_bytes(parts.method.as_str().as_bytes())
                .map_err(|e| OidcHttpError(e.to_string()))?;
            let url = parts.uri.to_string();
            let mut req_builder = client.request(method, &url).body(body);
            for (name, val) in &parts.headers {
                if let Ok(v) = val.to_str() {
                    req_builder = req_builder.header(name.as_str(), v);
                }
            }
            let resp = req_builder
                .send()
                .await
                .map_err(|e| OidcHttpError(e.to_string()))?;
            let status = http::StatusCode::from_u16(resp.status().as_u16())
                .map_err(|e| OidcHttpError(e.to_string()))?;
            let mut builder = http::Response::builder().status(status);
            for (k, v) in resp.headers() {
                if let Ok(name) = http::header::HeaderName::from_bytes(k.as_str().as_bytes())
                    && let Ok(val) = http::HeaderValue::from_bytes(v.as_bytes())
                {
                    builder = builder.header(name, val);
                }
            }
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| OidcHttpError(e.to_string()))?
                .to_vec();
            builder
                .body(bytes)
                .map_err(|e| OidcHttpError(e.to_string()))
        })
    }
}

pub(crate) fn build_access_cookie(state: &AppState, token: String) -> Cookie<'static> {
    let secure = state.config.app.public_url.starts_with("https://");
    Cookie::build((COOKIE_ACCESS_TOKEN, token))
        .path("/")
        .http_only(true)
        .same_site(SameSite::Lax)
        .secure(secure)
        .build()
}

pub(crate) fn clear_access_cookie() -> Cookie<'static> {
    Cookie::build((COOKIE_ACCESS_TOKEN, ""))
        .path("/")
        .http_only(true)
        .build()
}

pub(crate) async fn create_session_and_login_response(
    state: &AppState,
    user_row: &sqlx::postgres::PgRow,
    device_type: &str,
    device_os: &str,
    app_version: Option<&str>,
    oauth_sid: Option<&str>,
    oauth_bearer_token: Option<&str>,
) -> ApiResult<(String, LoginResponseDto)> {
    let user_id: Uuid = user_row.get("id");
    let raw_token = generate_token();
    let token_hash = sha256_bytes(raw_token.as_bytes());
    let session_id = Uuid::now_v7();

    sqlx::query(
        "INSERT INTO sessions (id, user_id, token_hash, device_type, device_os, app_version, oauth_sid, oauth_bearer_token)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(session_id)
    .bind(user_id)
    .bind(&token_hash)
    .bind(device_type)
    .bind(device_os)
    .bind(app_version)
    .bind(oauth_sid)
    .bind(oauth_bearer_token)
    .execute(state.db.pool())
    .await?;

    let is_onboarded: bool = sqlx::query_scalar(
        "SELECT COALESCE((value->>'isOnboarded')::boolean, false) FROM user_metadata WHERE user_id = $1 AND key = 'onboarding'",
    )
    .bind(user_id)
    .fetch_optional(state.db.pool())
    .await?
    .unwrap_or(false);

    let dto = LoginResponseDto {
        access_token: raw_token.clone(),
        user_id: UserId::from_uuid(user_id),
        user_email: user_row.get("email"),
        name: user_row.get("name"),
        profile_image_path: user_row.get("profile_image_path"),
        is_admin: user_row.get("is_admin"),
        should_change_password: user_row.get("should_change_password"),
        is_onboarded,
    };

    Ok((raw_token, dto))
}

fn client_rate_key(headers: &HeaderMap, fallback: &str) -> String {
    if let Some(ip) = headers
        .get("x-forwarded-for")
        .or_else(|| headers.get("x-real-ip"))
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return format!("ip:{ip}");
    }
    fallback.to_string()
}

#[utoipa::path(
    get,
    path = "/auth/status",
    tag = "Authentication",
    operation_id = "getAuthStatus",
    responses(
        (status = 200, description = "Server and caller authentication status", body = AuthStatusResponseDto)
    )
)]
pub async fn get_auth_status(
    State(state): State<AppState>,
    OptionalAuth(maybe_principal): OptionalAuth,
) -> HttpResult<Json<AuthStatusResponseDto>> {
    let has_admin: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM users WHERE is_admin = true AND deleted_at IS NULL)",
    )
    .fetch_one(state.db.pool())
    .await?;

    let sys = state.config.system().await;

    let pin_code = if let Some(p) = maybe_principal {
        if p.is_shared_link() {
            false
        } else {
            sqlx::query_scalar::<_, bool>(
                "SELECT pin_code_hash IS NOT NULL FROM users WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(p.user_id.into_inner())
            .fetch_optional(state.db.pool())
            .await?
            .unwrap_or(false)
        }
    } else {
        false
    };

    Ok(Json(AuthStatusResponseDto {
        is_onboarded: has_admin,
        password_login: sys.password_login.enabled,
        pin_code,
    }))
}

#[utoipa::path(
    post,
    path = "/auth/admin-sign-up",
    tag = "Authentication",
    operation_id = "signUpAdmin",
    request_body = AdminSignUpDto,
    responses(
        (status = 201, description = "Initial admin user created", body = immich_core::UserResponseDto),
        (status = 400, description = "Admin already exists or invalid payload")
    )
)]
pub async fn sign_up_admin(
    State(state): State<AppState>,
    Json(req): Json<AdminSignUpDto>,
) -> HttpResult<(StatusCode, Json<immich_core::UserResponseDto>)> {
    let email = req.email.trim().to_lowercase();
    if email.is_empty() || !email.contains('@') {
        return Err(ApiError::BadRequest("invalid email address".into()).into());
    }
    if req.password.is_empty() {
        return Err(ApiError::BadRequest("password cannot be empty".into()).into());
    }

    let mut tx = state.db.begin().await?;
    // Serialize initial admin bootstrap across concurrent requests
    sqlx::query("SELECT pg_advisory_xact_lock(77112233)")
        .execute(tx.as_conn())
        .await?;

    let admin_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM users WHERE is_admin = true AND deleted_at IS NULL)",
    )
    .fetch_one(tx.as_conn())
    .await?;
    if admin_exists {
        return Err(ApiError::BadRequest("The server already has an admin".into()).into());
    }

    let pw_hash = hash_secret(&req.password).map_err(ApiError::Internal)?;
    let cg_id = Uuid::now_v7();
    sqlx::query("INSERT INTO cluster_groups (id, name) VALUES ($1, $2)")
        .bind(cg_id)
        .bind(Some("Default"))
        .execute(tx.as_conn())
        .await?;

    let uid = Uuid::now_v7();
    let sql = format!(
        "INSERT INTO users (id, email, password_hash, name, is_admin, should_change_password, status, cluster_group_id)
         VALUES ($1, $2, $3, $4, true, false, 'active', $5)
         RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(uid)
        .bind(&email)
        .bind(&pw_hash)
        .bind(req.name.trim())
        .bind(cg_id)
        .fetch_one(tx.as_conn())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23505")
            {
                return ApiError::Conflict("email already exists".into());
            }
            ApiError::Database(e)
        })?;

    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(user_dto_from_row(&row))))
}

#[utoipa::path(
    post,
    path = "/auth/login",
    tag = "Authentication",
    operation_id = "login",
    request_body = LoginCredentialDto,
    responses(
        (status = 201, description = "Login successful", body = LoginResponseDto),
        (status = 401, description = "Invalid credentials"),
        (status = 429, description = "Too many login attempts")
    )
)]
pub async fn login(
    State(state): State<AppState>,
    headers: HeaderMap,
    jar: CookieJar,
    Json(req): Json<LoginCredentialDto>,
) -> HttpResult<(StatusCode, CookieJar, Json<LoginResponseDto>)> {
    let sys = state.config.system().await;
    if !sys.password_login.enabled {
        return Err(ApiError::Forbidden("password login is disabled".into()).into());
    }

    let email = req.email.trim().to_lowercase();
    // Always rate-limit on the target account email (cannot be bypassed by spoofing X-Forwarded-For)
    let _ = client_rate_key(&headers, &format!("email:{email}"));
    state.rate_limits.check_login(&format!("email:{email}"))?;

    let sql = format!(
        "SELECT {USER_SELECT_COLS}, password_hash
           FROM users
          WHERE LOWER(email) = $1 AND status = 'active' AND deleted_at IS NULL"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&email)
        .fetch_optional(state.db.pool())
        .await?;

    let Some(user_row) = row else {
        return Err(ApiError::Unauthorized("Incorrect email or password".into()).into());
    };
    let password_hash: Option<String> = user_row.get("password_hash");
    let Some(hash) = password_hash else {
        return Err(ApiError::Unauthorized("Incorrect email or password".into()).into());
    };
    if !verify_secret_blocking(req.password.clone(), hash).await {
        return Err(ApiError::Unauthorized("Incorrect email or password".into()).into());
    }

    let device_type = req
        .device_type
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("Web");
    let device_os = req
        .device_os
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or("Unknown");

    let (token, dto) = create_session_and_login_response(
        &state,
        &user_row,
        device_type,
        device_os,
        req.app_version.as_deref(),
        None,
        None,
    )
    .await?;

    let jar = jar.add(build_access_cookie(&state, token));
    Ok((StatusCode::CREATED, jar, Json(dto)))
}

#[utoipa::path(
    post,
    path = "/auth/logout",
    tag = "Authentication",
    operation_id = "logout",
    responses(
        (status = 200, description = "Logged out", body = LogoutResponseDto)
    )
)]
pub async fn logout(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    jar: CookieJar,
) -> HttpResult<(CookieJar, Json<LogoutResponseDto>)> {
    if let Some(session) = principal.session {
        sqlx::query("DELETE FROM sessions WHERE id = $1 AND user_id = $2")
            .bind(session.id.into_inner())
            .bind(principal.user_id.into_inner())
            .execute(state.db.pool())
            .await?;
    }

    let jar = jar.remove(clear_access_cookie());
    Ok((
        jar,
        Json(LogoutResponseDto {
            successful: true,
            redirect_uri: "/auth/login?autoLaunch=0".to_string(),
        }),
    ))
}

#[utoipa::path(
    post,
    path = "/auth/validateToken",
    tag = "Authentication",
    operation_id = "validateAccessToken",
    responses(
        (status = 200, description = "Token is valid", body = ValidateAccessTokenResponseDto),
        (status = 401, description = "Invalid or expired token")
    )
)]
pub async fn validate_access_token(
    AuthUser(_principal): AuthUser,
) -> HttpResult<Json<ValidateAccessTokenResponseDto>> {
    Ok(Json(ValidateAccessTokenResponseDto { auth_status: true }))
}

#[utoipa::path(
    post,
    path = "/auth/change-password",
    tag = "Authentication",
    operation_id = "changePassword",
    request_body = ChangePasswordDto,
    responses(
        (status = 200, description = "Password updated", body = immich_core::UserResponseDto),
        (status = 400, description = "Invalid current password")
    )
)]
pub async fn change_password(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<ChangePasswordDto>,
) -> HttpResult<Json<immich_core::UserResponseDto>> {
    require_permission(&principal, Permission::AuthChangePassword)?;
    if req.new_password.is_empty() {
        return Err(ApiError::BadRequest("newPassword cannot be empty".into()).into());
    }

    let existing_hash: Option<String> = sqlx::query_scalar(
        "SELECT password_hash FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .flatten();

    if let Some(hash) = existing_hash
        && !verify_secret(&req.password, &hash)
    {
        return Err(ApiError::BadRequest("Wrong password".into()).into());
    }

    let new_hash = hash_secret(&req.new_password).map_err(ApiError::Internal)?;
    let sql = format!(
        "UPDATE users
            SET password_hash = $2, should_change_password = false
          WHERE id = $1 AND deleted_at IS NULL
         RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(principal.user_id.into_inner())
        .bind(new_hash)
        .fetch_one(state.db.pool())
        .await?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    post,
    path = "/auth/pin-code",
    tag = "Authentication",
    operation_id = "setupPinCode",
    request_body = PinCodeSetupDto,
    responses(
        (status = 204, description = "PIN code configured"),
        (status = 400, description = "PIN code already exists or invalid")
    )
)]
pub async fn setup_pin_code(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<PinCodeSetupDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PinCodeCreate)?;
    let pin = req.pin_code.trim();
    if pin.is_empty() {
        return Err(ApiError::BadRequest("pinCode cannot be empty".into()).into());
    }

    let has_pin: bool = sqlx::query_scalar(
        "SELECT pin_code_hash IS NOT NULL FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    if has_pin {
        return Err(ApiError::BadRequest("Pin code is already set".into()).into());
    }

    let pin_hash = hash_secret(pin).map_err(ApiError::Internal)?;
    sqlx::query("UPDATE users SET pin_code_hash = $2 WHERE id = $1")
        .bind(principal.user_id.into_inner())
        .bind(pin_hash)
        .execute(state.db.pool())
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/auth/pin-code",
    tag = "Authentication",
    operation_id = "changePinCode",
    request_body = PinCodeChangeDto,
    responses(
        (status = 204, description = "PIN code updated"),
        (status = 401, description = "Invalid password")
    )
)]
pub async fn change_pin_code(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<PinCodeChangeDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PinCodeUpdate)?;
    let pin = req.new_pin_code.trim();
    if pin.is_empty() {
        return Err(ApiError::BadRequest("newPinCode cannot be empty".into()).into());
    }

    let pw_hash: Option<String> = sqlx::query_scalar(
        "SELECT password_hash FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    if let Some(hash) = pw_hash
        && !verify_secret(&req.password, &hash)
    {
        return Err(ApiError::Unauthorized("Invalid password".into()).into());
    }

    let pin_hash = hash_secret(pin).map_err(ApiError::Internal)?;
    sqlx::query("UPDATE users SET pin_code_hash = $2 WHERE id = $1")
        .bind(principal.user_id.into_inner())
        .bind(pin_hash)
        .execute(state.db.pool())
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/auth/pin-code",
    tag = "Authentication",
    operation_id = "resetPinCode",
    request_body = Option<PinCodeResetDto>,
    responses(
        (status = 204, description = "PIN code removed"),
        (status = 401, description = "Invalid password")
    )
)]
pub async fn reset_pin_code(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    body: Option<Json<PinCodeResetDto>>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PinCodeDelete)?;
    let now = state.now();

    let pw_hash: Option<String> = sqlx::query_scalar(
        "SELECT password_hash FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    if let Some(Json(dto)) = body {
        if let Some(hash) = pw_hash
            && !verify_secret(&dto.password, &hash)
        {
            return Err(ApiError::Unauthorized("Invalid password".into()).into());
        }
    } else if pw_hash.is_some() && !principal.is_elevated(now) {
        return Err(ApiError::BadRequest(
            "password required to reset pin code when session is not PIN-unlocked".into(),
        )
        .into());
    }

    let mut tx = state.db.begin().await?;
    sqlx::query("UPDATE users SET pin_code_hash = NULL WHERE id = $1")
        .bind(principal.user_id.into_inner())
        .execute(tx.as_conn())
        .await?;
    sqlx::query("UPDATE sessions SET pin_expires_at = NULL WHERE user_id = $1")
        .bind(principal.user_id.into_inner())
        .execute(tx.as_conn())
        .await?;
    tx.commit().await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/auth/session/lock",
    tag = "Authentication",
    operation_id = "lockAuthSession",
    responses(
        (status = 204, description = "Session PIN lock enabled")
    )
)]
pub async fn lock_auth_session(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<StatusCode> {
    let Some(session) = principal.session else {
        return Err(ApiError::BadRequest("session token required".into()).into());
    };

    sqlx::query("UPDATE sessions SET pin_expires_at = NULL WHERE id = $1 AND user_id = $2")
        .bind(session.id.into_inner())
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/auth/session/unlock",
    tag = "Authentication",
    operation_id = "unlockAuthSession",
    request_body = SessionUnlockDto,
    responses(
        (status = 204, description = "Session PIN unlocked"),
        (status = 401, description = "Invalid PIN code"),
        (status = 429, description = "Too many PIN unlock attempts")
    )
)]
pub async fn unlock_auth_session(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<SessionUnlockDto>,
) -> HttpResult<StatusCode> {
    let Some(session) = principal.session else {
        return Err(ApiError::BadRequest("session token required".into()).into());
    };

    state
        .rate_limits
        .check_pin_unlock(&format!("user:{}", principal.user_id))?;

    let pin_hash: Option<String> = sqlx::query_scalar(
        "SELECT pin_code_hash FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    let Some(hash) = pin_hash else {
        return Err(ApiError::BadRequest("PIN code is not set".into()).into());
    };

    if !verify_secret(&req.pin_code, &hash) {
        return Err(ApiError::Unauthorized("Invalid PIN code".into()).into());
    }

    let ttl_secs = req.duration.unwrap_or(1800).clamp(60, 86_400);
    let expires_at = state.now() + Duration::seconds(ttl_secs);
    sqlx::query("UPDATE sessions SET pin_expires_at = $2 WHERE id = $1 AND user_id = $3")
        .bind(session.id.into_inner())
        .bind(expires_at)
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/auth/code",
    tag = "Authentication",
    operation_id = "createAuthCode",
    request_body = CreateAuthCodeDto,
    responses(
        (status = 201, description = "PKCE authorization code created", body = AuthCodeResponseDto)
    )
)]
pub async fn create_auth_code(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<CreateAuthCodeDto>,
) -> HttpResult<(StatusCode, Json<AuthCodeResponseDto>)> {
    if principal.session.is_none() {
        return Err(ApiError::Forbidden(
            "interactive session required to create auth codes".into(),
        )
        .into());
    }
    let challenge_trimmed = req.code_challenge.trim();
    if challenge_trimmed.is_empty() {
        return Err(ApiError::BadRequest("codeChallenge cannot be empty".into()).into());
    }
    let method = req
        .code_challenge_method
        .as_deref()
        .unwrap_or("S256")
        .to_string();
    if method != "S256" && method != "plain" {
        return Err(ApiError::BadRequest("unsupported codeChallengeMethod".into()).into());
    }

    let code = generate_token();
    let expires_at = state.now() + Duration::minutes(5);
    let payload = serde_json::json!({
        "kind": "app_login",
        "method": method,
    });

    sqlx::query(
        "INSERT INTO auth_challenges (type, challenge, user_id, code_challenge, payload, expires_at)
         VALUES ('AppLogin', $1, $2, $3, $4, $5)",
    )
    .bind(&code)
    .bind(principal.user_id.into_inner())
    .bind(challenge_trimmed)
    .bind(payload)
    .bind(expires_at)
    .execute(state.db.pool())
    .await?;

    Ok((
        StatusCode::CREATED,
        Json(AuthCodeResponseDto { code, expires_at }),
    ))
}

#[utoipa::path(
    post,
    path = "/auth/exchange",
    tag = "Authentication",
    operation_id = "exchangeAuthCode",
    request_body = AuthCodeExchangeDto,
    responses(
        (status = 201, description = "Authorization code exchanged for session", body = LoginResponseDto),
        (status = 401, description = "Invalid or expired code / verifier")
    )
)]
pub async fn exchange_auth_code(
    State(state): State<AppState>,
    jar: CookieJar,
    Json(req): Json<AuthCodeExchangeDto>,
) -> HttpResult<(StatusCode, CookieJar, Json<LoginResponseDto>)> {
    let now = state.now();
    let row = sqlx::query(
        "DELETE FROM auth_challenges
          WHERE type = 'AppLogin' AND challenge = $1 AND expires_at > $2
         RETURNING user_id, code_challenge, payload",
    )
    .bind(req.code.trim())
    .bind(now)
    .fetch_optional(state.db.pool())
    .await?;

    let Some(row) = row else {
        return Err(ApiError::Unauthorized("invalid or expired authorization code".into()).into());
    };

    let user_id: Option<Uuid> = row.get("user_id");
    let code_challenge: Option<String> = row.get("code_challenge");
    let payload: Option<serde_json::Value> = row.get("payload");

    let Some(uid) = user_id else {
        return Err(ApiError::Unauthorized("challenge is missing user binding".into()).into());
    };
    let Some(expected_challenge) = code_challenge else {
        return Err(ApiError::Unauthorized("challenge is missing PKCE binding".into()).into());
    };

    let method = payload
        .as_ref()
        .and_then(|p| p.get("method"))
        .and_then(|m| m.as_str())
        .unwrap_or("S256");

    let computed = if method == "plain" {
        req.code_verifier.clone()
    } else {
        URL_SAFE_NO_PAD.encode(sha256_bytes(req.code_verifier.as_bytes()))
    };

    if sha256_bytes(computed.as_bytes()) != sha256_bytes(expected_challenge.as_bytes()) {
        return Err(ApiError::Unauthorized("invalid PKCE code_verifier".into()).into());
    }

    let sql = format!(
        "SELECT {USER_SELECT_COLS} FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL"
    );
    let user_row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(uid)
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::Unauthorized("user account not active".into()))?;

    let device_type = req.device_type.as_deref().unwrap_or("Mobile");
    let device_os = req.device_os.as_deref().unwrap_or("Unknown");
    let (token, dto) = create_session_and_login_response(
        &state,
        &user_row,
        device_type,
        device_os,
        req.app_version.as_deref(),
        None,
        None,
    )
    .await?;

    let jar = jar.add(build_access_cookie(&state, token));
    Ok((StatusCode::CREATED, jar, Json(dto)))
}

#[utoipa::path(
    post,
    path = "/oauth/authorize",
    tag = "Authentication",
    operation_id = "startOAuth",
    request_body = OAuthConfigDto,
    responses(
        (status = 200, description = "OIDC authorization redirect URL", body = OAuthAuthorizeResponseDto),
        (status = 400, description = "OAuth disabled or invalid configuration")
    )
)]
pub async fn start_oauth(
    State(state): State<AppState>,
    Json(req): Json<OAuthConfigDto>,
) -> HttpResult<Json<OAuthAuthorizeResponseDto>> {
    let sys = state.config.system().await;
    if !sys.oauth.enabled {
        return Err(ApiError::BadRequest("OAuth login is disabled".into()).into());
    }
    if sys.oauth.issuer_url.trim().is_empty() || sys.oauth.client_id.trim().is_empty() {
        return Err(ApiError::BadRequest("OAuth issuerUrl or clientId is not configured".into()).into());
    }

    let http_client = ReqwestOidcClient::new(&state)?;
    let issuer = IssuerUrl::new(sys.oauth.issuer_url.clone())
        .map_err(|e| ApiError::BadRequest(format!("invalid issuerUrl: {e}")))?;
    let provider_metadata = CoreProviderMetadata::discover_async(issuer, &http_client)
        .await
        .map_err(|e| ApiError::ServiceUnavailable(format!("OIDC discovery failed: {e}")))?;

    let redirect_url = RedirectUrl::new(req.redirect_uri.clone())
        .map_err(|e| ApiError::BadRequest(format!("invalid redirectUri: {e}")))?;
    let client_secret = if sys.oauth.client_secret.is_empty() {
        None
    } else {
        Some(ClientSecret::new(sys.oauth.client_secret.clone()))
    };

    let client = CoreClient::from_provider_metadata(
        provider_metadata,
        ClientId::new(sys.oauth.client_id.clone()),
        client_secret,
    )
    .set_redirect_uri(redirect_url);

    let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();
    let csrf = match req.state {
        Some(s) if !s.trim().is_empty() => CsrfToken::new(s),
        _ => CsrfToken::new_random(),
    };
    let nonce = Nonce::new_random();

    let mut auth_req = client.authorize_url(
        CoreAuthenticationFlow::AuthorizationCode,
        move || csrf.clone(),
        move || nonce.clone(),
    );
    for scope_word in sys.oauth.scope.split_whitespace() {
        auth_req = auth_req.add_scope(Scope::new(scope_word.to_string()));
    }
    auth_req = auth_req.set_pkce_challenge(pkce_challenge);
    let (auth_url, csrf_token, nonce_val) = auth_req.url();

    let payload = OAuthStatePayload {
        kind: "oauth".to_string(),
        pkce_verifier: pkce_verifier.secret().to_string(),
        nonce: nonce_val.secret().to_string(),
        redirect_uri: req.redirect_uri,
    };
    let challenge_key = format!("oauth:{}", csrf_token.secret());
    let expires_at = state.now() + Duration::minutes(10);

    sqlx::query(
        "INSERT INTO auth_challenges (type, challenge, code_challenge, payload, expires_at)
         VALUES ('AppLogin', $1, $2, $3, $4)",
    )
    .bind(&challenge_key)
    .bind(req.code_challenge)
    .bind(serde_json::to_value(&payload).map_err(|e| ApiError::Internal(e.to_string()))?)
    .bind(expires_at)
    .execute(state.db.pool())
    .await?;

    Ok(Json(OAuthAuthorizeResponseDto {
        url: auth_url.to_string(),
    }))
}

async fn exchange_oidc_callback(
    state: &AppState,
    req: &OAuthCallbackDto,
) -> ApiResult<(String, Option<String>, Option<String>, Option<String>, Option<String>)> {
    let sys = state.config.system().await;
    if !sys.oauth.enabled {
        return Err(ApiError::BadRequest("OAuth login is disabled".into()));
    }

    let (code, state_param, parsed_redirect_uri) = if let Some(ref callback_url) = req.url {
        let parsed = Url::parse(callback_url)
            .map_err(|e| ApiError::BadRequest(format!("invalid callback url: {e}")))?;
        let params: HashMap<String, String> = parsed.query_pairs().into_owned().collect();
        let code = params
            .get("code")
            .cloned()
            .ok_or_else(|| ApiError::BadRequest("callback url missing code parameter".into()))?;
        let state_val = params
            .get("state")
            .cloned()
            .ok_or_else(|| ApiError::BadRequest("callback url missing state parameter".into()))?;
        let base_redirect = format!(
            "{}://{}{}{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or_default(),
            parsed.port().map(|p| format!(":{p}")).unwrap_or_default(),
            parsed.path()
        );
        (code, state_val, Some(base_redirect))
    } else {
        let code = req
            .code
            .clone()
            .ok_or_else(|| ApiError::BadRequest("missing code or url".into()))?;
        let state_val = req
            .state
            .clone()
            .ok_or_else(|| ApiError::BadRequest("missing state or url".into()))?;
        (code, state_val, None)
    };

    let now = state.now();
    let challenge_key = format!("oauth:{state_param}");
    let row = sqlx::query(
        "DELETE FROM auth_challenges
          WHERE type = 'AppLogin' AND challenge = $1 AND expires_at > $2
         RETURNING payload",
    )
    .bind(&challenge_key)
    .bind(now)
    .fetch_optional(state.db.pool())
    .await?;

    let Some(row) = row else {
        return Err(ApiError::Unauthorized("invalid or expired OAuth state".into()));
    };
    let payload_val: serde_json::Value = row.get("payload");
    let payload: OAuthStatePayload = serde_json::from_value(payload_val)
        .map_err(|e| ApiError::Internal(format!("corrupt OAuth state payload: {e}")))?;

    let redirect_str = parsed_redirect_uri.unwrap_or(payload.redirect_uri);
    let redirect_url = RedirectUrl::new(redirect_str)
        .map_err(|e| ApiError::BadRequest(format!("invalid redirectUri: {e}")))?;

    let http_client = ReqwestOidcClient::new(state)?;
    let issuer = IssuerUrl::new(sys.oauth.issuer_url.clone())
        .map_err(|e| ApiError::BadRequest(format!("invalid issuerUrl: {e}")))?;
    let provider_metadata = CoreProviderMetadata::discover_async(issuer, &http_client)
        .await
        .map_err(|e| ApiError::ServiceUnavailable(format!("OIDC discovery failed: {e}")))?;

    let client_secret = if sys.oauth.client_secret.is_empty() {
        None
    } else {
        Some(ClientSecret::new(sys.oauth.client_secret.clone()))
    };

    let client = CoreClient::from_provider_metadata(
        provider_metadata,
        ClientId::new(sys.oauth.client_id.clone()),
        client_secret,
    )
    .set_redirect_uri(redirect_url);

    let token_res = client
        .exchange_code(AuthorizationCode::new(code))
        .map_err(|e| ApiError::BadRequest(format!("token endpoint missing: {e}")))?
        .set_pkce_verifier(PkceCodeVerifier::new(payload.pkce_verifier))
        .request_async(&http_client)
        .await
        .map_err(|e| ApiError::Unauthorized(format!("OAuth token exchange failed: {e}")))?;

    let id_token = token_res
        .id_token()
        .ok_or_else(|| ApiError::Unauthorized("OIDC provider did not return an id_token".into()))?;
    let verifier = client.id_token_verifier();
    let claims = id_token
        .claims(&verifier, &Nonce::new(payload.nonce))
        .map_err(|e| ApiError::Unauthorized(format!("ID token verification failed: {e}")))?;

    let sub = claims.subject().as_str().to_string();
    let email = claims.email().map(|e| e.as_str().to_lowercase());
    let name = claims
        .name()
        .and_then(|n| n.get(None))
        .map(|n| n.as_str().to_string());
    let sid = token_res
        .id_token()
        .and_then(|t| serde_json::to_string(t).ok())
        .and_then(|jwt| {
            let payload_b64 = jwt.trim_matches('"').split('.').nth(1)?;
            let bytes = URL_SAFE_NO_PAD.decode(payload_b64).ok()?;
            let v: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
            v.get("sid").and_then(|s| s.as_str()).map(str::to_string)
        });
    let bearer = Some(token_res.access_token().secret().to_string());

    Ok((sub, email, name, sid, bearer))
}

#[utoipa::path(
    post,
    path = "/oauth/callback",
    tag = "Authentication",
    operation_id = "finishOAuth",
    request_body = OAuthCallbackDto,
    responses(
        (status = 201, description = "OAuth login completed", body = LoginResponseDto),
        (status = 401, description = "OAuth callback failed")
    )
)]
pub async fn finish_oauth(
    State(state): State<AppState>,
    jar: CookieJar,
    Json(req): Json<OAuthCallbackDto>,
) -> HttpResult<(StatusCode, CookieJar, Json<LoginResponseDto>)> {
    let sys = state.config.system().await;
    let (oauth_id, email_opt, name_opt, sid, bearer) = exchange_oidc_callback(&state, &req).await?;

    let sql_by_oauth = format!(
        "SELECT {USER_SELECT_COLS} FROM users WHERE oauth_id = $1 AND status = 'active' AND deleted_at IS NULL"
    );
    let existing = sqlx::query(sqlx::AssertSqlSafe(sql_by_oauth))
        .bind(&oauth_id)
        .fetch_optional(state.db.pool())
        .await?;

    let user_row = if let Some(row) = existing {
        row
    } else if let Some(ref email) = email_opt {
        let sql_by_email = format!(
            "SELECT {USER_SELECT_COLS} FROM users WHERE LOWER(email) = $1 AND status = 'active' AND deleted_at IS NULL"
        );
        if let Some(row) = sqlx::query(sqlx::AssertSqlSafe(sql_by_email))
            .bind(email)
            .fetch_optional(state.db.pool())
            .await?
        {
            let uid: Uuid = row.get("id");
            let update_sql = format!(
                "UPDATE users SET oauth_id = $2 WHERE id = $1 RETURNING {USER_SELECT_COLS}"
            );
            sqlx::query(sqlx::AssertSqlSafe(update_sql))
                .bind(uid)
                .bind(&oauth_id)
                .fetch_one(state.db.pool())
                .await?
        } else if sys.oauth.auto_register {
            let mut tx = state.db.begin().await?;
            let cg_id = Uuid::now_v7();
            sqlx::query("INSERT INTO cluster_groups (id) VALUES ($1)")
                .bind(cg_id)
                .execute(tx.as_conn())
                .await?;
            let uid = Uuid::now_v7();
            let display_name = name_opt.as_deref().unwrap_or(email.as_str());
            let ins_sql = format!(
                "INSERT INTO users (id, email, name, oauth_id, is_admin, should_change_password, status, cluster_group_id)
                 VALUES ($1, $2, $3, $4, false, false, 'active', $5)
                 RETURNING {USER_SELECT_COLS}"
            );
            let created = sqlx::query(sqlx::AssertSqlSafe(ins_sql))
                .bind(uid)
                .bind(email)
                .bind(display_name)
                .bind(&oauth_id)
                .bind(cg_id)
                .fetch_one(tx.as_conn())
                .await?;
            tx.commit().await?;
            created
        } else {
            return Err(ApiError::Unauthorized(
                "No Immich account linked to this OAuth user and auto-register is disabled".into(),
            )
            .into());
        }
    } else {
        return Err(ApiError::Unauthorized("OAuth provider did not supply an email".into()).into());
    };

    let (token, dto) = create_session_and_login_response(
        &state,
        &user_row,
        "Web",
        "OAuth",
        None,
        sid.as_deref(),
        bearer.as_deref(),
    )
    .await?;

    let jar = jar.add(build_access_cookie(&state, token));
    Ok((StatusCode::CREATED, jar, Json(dto)))
}

#[utoipa::path(
    post,
    path = "/oauth/link",
    tag = "Authentication",
    operation_id = "linkOAuthAccount",
    request_body = OAuthCallbackDto,
    responses(
        (status = 200, description = "OAuth account linked", body = immich_core::UserResponseDto),
        (status = 409, description = "OAuth account already linked to another user")
    )
)]
pub async fn link_oauth_account(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<OAuthCallbackDto>,
) -> HttpResult<Json<immich_core::UserResponseDto>> {
    if principal.session.is_none() {
        return Err(ApiError::Forbidden(
            "interactive session required to link OAuth accounts".into(),
        )
        .into());
    }
    let (oauth_id, _, _, _, _) = exchange_oidc_callback(&state, &req).await?;

    let taken: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM users WHERE oauth_id = $1 AND id <> $2 AND deleted_at IS NULL)",
    )
    .bind(&oauth_id)
    .bind(principal.user_id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    if taken {
        return Err(ApiError::Conflict(
            "this OAuth account is already linked to another user".into(),
        )
        .into());
    }

    let sql = format!(
        "UPDATE users SET oauth_id = $2 WHERE id = $1 AND deleted_at IS NULL RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(principal.user_id.into_inner())
        .bind(&oauth_id)
        .fetch_one(state.db.pool())
        .await?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    post,
    path = "/oauth/unlink",
    tag = "Authentication",
    operation_id = "unlinkOAuthAccount",
    responses(
        (status = 200, description = "OAuth account unlinked", body = immich_core::UserResponseDto),
        (status = 400, description = "Cannot unlink OAuth without password set")
    )
)]
pub async fn unlink_oauth_account(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<immich_core::UserResponseDto>> {
    if principal.session.is_none() {
        return Err(ApiError::Forbidden(
            "interactive session required to unlink OAuth accounts".into(),
        )
        .into());
    }
    let has_pw: bool = sqlx::query_scalar(
        "SELECT password_hash IS NOT NULL FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    if !has_pw {
        return Err(ApiError::BadRequest(
            "cannot unlink OAuth account when no password is set".into(),
        )
        .into());
    }

    let sql = format!(
        "UPDATE users SET oauth_id = NULL WHERE id = $1 AND deleted_at IS NULL RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(principal.user_id.into_inner())
        .fetch_one(state.db.pool())
        .await?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    get,
    path = "/oauth/mobile-redirect",
    tag = "Authentication",
    operation_id = "redirectOAuthToMobile",
    responses(
        (status = 302, description = "Redirects to mobile app OAuth callback"),
        (status = 400, description = "OAuth or mobile redirect disabled")
    )
)]
pub async fn redirect_oauth_to_mobile(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> HttpResult<Response> {
    let sys = state.config.system().await;
    if !sys.oauth.enabled {
        return Err(ApiError::BadRequest("OAuth is disabled".into()).into());
    }

    let base = if sys.oauth.mobile_override_enabled && !sys.oauth.mobile_redirect_uri.trim().is_empty()
    {
        sys.oauth.mobile_redirect_uri.clone()
    } else {
        "app.immich:///oauth-callback".to_string()
    };

    let mut target = Url::parse(&base)
        .map_err(|e| ApiError::BadRequest(format!("invalid mobile redirect uri: {e}")))?;
    {
        let mut pairs = target.query_pairs_mut();
        for (k, v) in &params {
            pairs.append_pair(k, v);
        }
    }

    Ok(Redirect::temporary(target.as_str()).into_response())
}

#[utoipa::path(
    post,
    path = "/oauth/backchannel-logout",
    tag = "Authentication",
    operation_id = "logoutOAuth",
    request_body = OAuthBackchannelLogoutDto,
    responses(
        (status = 204, description = "Backchannel logout processed"),
        (status = 400, description = "Invalid logout token")
    )
)]
pub async fn logout_oauth(
    State(state): State<AppState>,
    Json(req): Json<OAuthBackchannelLogoutDto>,
) -> HttpResult<StatusCode> {
    let parts: Vec<&str> = req.logout_token.split('.').collect();
    if parts.len() != 3 {
        return Err(ApiError::BadRequest("malformed logout_token JWT".into()).into());
    }

    let claims_bytes = URL_SAFE_NO_PAD
        .decode(parts[1])
        .map_err(|e| ApiError::BadRequest(format!("invalid logout_token payload: {e}")))?;
    let claims: serde_json::Value = serde_json::from_slice(&claims_bytes)
        .map_err(|e| ApiError::BadRequest(format!("invalid logout_token JSON: {e}")))?;

    if let Some(sid) = claims.get("sid").and_then(|v| v.as_str()) {
        sqlx::query("DELETE FROM sessions WHERE oauth_sid = $1")
            .bind(sid)
            .execute(state.db.pool())
            .await?;
    } else if let Some(sub) = claims.get("sub").and_then(|v| v.as_str()) {
        sqlx::query(
            "DELETE FROM sessions WHERE user_id IN (SELECT id FROM users WHERE oauth_id = $1)",
        )
        .bind(sub)
        .execute(state.db.pool())
        .await?;
    } else {
        return Err(ApiError::BadRequest("logout_token missing sid and sub claims".into()).into());
    }

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/admin/auth/unlink-all",
    tag = "Authentication (admin)",
    operation_id = "unlinkAllOAuthAccountsAdmin",
    responses(
        (status = 204, description = "All OAuth links removed"),
        (status = 403, description = "Admin privileges required")
    )
)]
pub async fn unlink_all_oauth_accounts_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<StatusCode> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminAuthUnlinkAll)?;

    sqlx::query("UPDATE users SET oauth_id = NULL WHERE oauth_id IS NOT NULL")
        .execute(state.db.pool())
        .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[allow(dead_code)]
fn _unused_http_error_check(_e: HttpError, _dt: DateTime<Utc>) {}
