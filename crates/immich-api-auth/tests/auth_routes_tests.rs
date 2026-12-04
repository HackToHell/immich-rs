use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use immich_api_auth::router as auth_router;
use immich_api_core::{sha256_bytes, AppState};
use immich_core::{AssetVisibility, ClusterGroupId, UserId};
use immich_testkit::{
    create_album, create_asset, create_user, make_test_state, TestDb,
};
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::BTreeSet;
use tower::ServiceExt;
use uuid::Uuid;

fn build_app(state: AppState) -> Router {
    let (router, _openapi) = auth_router().with_state(state).split_for_parts();
    router
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    bearer: Option<&str>,
    api_key: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = bearer {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    if let Some(key) = api_key {
        builder = builder.header("x-api-key", key);
    }
    let req = if let Some(b) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        builder
            .body(Body::from(serde_json::to_vec(&b).expect("json body")))
            .expect("request")
    } else {
        builder.body(Body::empty()).expect("request")
    };

    let resp = app.clone().oneshot(req).await.expect("oneshot");
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024)
        .await
        .expect("read body");
    let val = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
    };
    (status, headers, val)
}

#[tokio::test]
async fn test_admin_signup_login_validate_change_password_and_logout_flow() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    // 1. Initial auth status: not onboarded
    let (st, _, status_body) = send_json(&app, Method::GET, "/auth/status", None, None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status_body["isOnboarded"], false);

    // 2. Admin sign-up
    let (st, _, admin_body) = send_json(
        &app,
        Method::POST,
        "/auth/admin-sign-up",
        None,
        None,
        Some(json!({
            "email": "admin@example.com",
            "password": "AdminPassword123!",
            "name": "Admin User"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(admin_body["isAdmin"], true);
    assert_eq!(admin_body["email"], "admin@example.com");

    // 3. Duplicate admin sign-up must fail
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/admin-sign-up",
        None,
        None,
        Some(json!({
            "email": "admin2@example.com",
            "password": "Secret",
            "name": "Admin 2"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 4. Auth status now onboarded
    let (st, _, status_body) = send_json(&app, Method::GET, "/auth/status", None, None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status_body["isOnboarded"], true);

    // 5. Login sets HttpOnly cookie and returns accessToken
    let (st, headers, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({
            "email": "admin@example.com",
            "password": "AdminPassword123!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let token = login_body["accessToken"].as_str().expect("accessToken").to_string();
    assert!(!token.is_empty());
    let set_cookie = headers
        .get(header::SET_COOKIE)
        .expect("Set-Cookie header")
        .to_str()
        .expect("cookie utf8");
    assert!(set_cookie.contains("immich_access_token="));
    assert!(set_cookie.contains("HttpOnly"));

    // 6. Validate token
    let (st, _, val_body) =
        send_json(&app, Method::POST, "/auth/validateToken", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(val_body["authStatus"], true);

    // 7. Change password
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/change-password",
        Some(&token),
        None,
        Some(json!({
            "password": "AdminPassword123!",
            "newPassword": "NewAdminPassword456!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Old password rejected, new password accepted
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({
            "email": "admin@example.com",
            "password": "AdminPassword123!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let (st, _, login2) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({
            "email": "admin@example.com",
            "password": "NewAdminPassword456!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let token2 = login2["accessToken"].as_str().expect("accessToken2");

    // 8. Logout invalidates session
    let (st, _, logout_body) =
        send_json(&app, Method::POST, "/auth/logout", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(logout_body["successful"], true);

    let (st, _, _) =
        send_json(&app, Method::POST, "/auth/validateToken", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // Second session still valid
    let (st, _, _) =
        send_json(&app, Method::POST, "/auth/validateToken", Some(token2), None, None).await;
    assert_eq!(st, StatusCode::OK);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_pin_setup_unlock_lock_and_rate_limit() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let _user = create_user(&test_db.db, "pin@example.com", "Pass123!", false, None).await;
    let (st, _, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "pin@example.com", "password": "Pass123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let token = login_body["accessToken"].as_str().expect("token").to_string();

    // Setup PIN
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/pin-code",
        Some(&token),
        None,
        Some(json!({ "pinCode": "123456" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, status_body) =
        send_json(&app, Method::GET, "/auth/status", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(status_body["pinCode"], true);

    // Unlock session with valid PIN -> sets sessions.pin_expires_at
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/session/unlock",
        Some(&token),
        None,
        Some(json!({ "pinCode": "123456" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let token_hash = sha256_bytes(token.as_bytes());
    let pin_exp: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT pin_expires_at FROM sessions WHERE token_hash = $1",
    )
    .bind(&token_hash)
    .fetch_one(test_db.pool())
    .await
    .expect("query session");
    assert!(pin_exp.is_some());

    // Lock session -> clears pin_expires_at
    let (st, _, _) =
        send_json(&app, Method::POST, "/auth/session/lock", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let pin_exp_after: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(
        "SELECT pin_expires_at FROM sessions WHERE token_hash = $1",
    )
    .bind(&token_hash)
    .fetch_one(test_db.pool())
    .await
    .expect("query session");
    assert!(pin_exp_after.is_none());

    // Change PIN and verify rate limit triggers after default 5/min quota (1 already used above)
    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/auth/pin-code",
        Some(&token),
        None,
        Some(json!({ "password": "Pass123!", "newPinCode": "654321" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let mut saw_429 = false;
    for _ in 0..6 {
        let (st, _, _) = send_json(
            &app,
            Method::POST,
            "/auth/session/unlock",
            Some(&token),
            None,
            Some(json!({ "pinCode": "000000" })),
        )
        .await;
        if st == StatusCode::TOO_MANY_REQUESTS {
            saw_429 = true;
            break;
        }
        assert_eq!(st, StatusCode::UNAUTHORIZED);
    }
    assert!(saw_429, "PIN unlock rate limiter should return 429");

    // Delete PIN
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        "/auth/pin-code",
        Some(&token),
        None,
        Some(json!({ "password": "Pass123!" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_pkce_auth_code_exchange_flow() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let _user = create_user(&test_db.db, "pkce@example.com", "Pass123!", false, None).await;
    let (_, _, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "pkce@example.com", "password": "Pass123!" })),
    )
    .await;
    let token = login_body["accessToken"].as_str().expect("token").to_string();

    let verifier = "my-super-secret-pkce-verifier-string-123456";
    let challenge = URL_SAFE_NO_PAD.encode(sha256_bytes(verifier.as_bytes()));

    let (st, _, code_body) = send_json(
        &app,
        Method::POST,
        "/auth/code",
        Some(&token),
        None,
        Some(json!({ "codeChallenge": challenge })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let code = code_body["code"].as_str().expect("code").to_string();

    // Wrong verifier consumes and fails
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/exchange",
        None,
        None,
        Some(json!({ "code": code, "codeVerifier": "wrong-verifier" })),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // Re-issue a code and exchange with right verifier
    let (st, _, code_body2) = send_json(
        &app,
        Method::POST,
        "/auth/code",
        Some(&token),
        None,
        Some(json!({ "codeChallenge": URL_SAFE_NO_PAD.encode(sha256_bytes(verifier.as_bytes())) })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let code2 = code_body2["code"].as_str().expect("code2").to_string();

    let (st, _, exch_body) = send_json(
        &app,
        Method::POST,
        "/auth/exchange",
        None,
        None,
        Some(json!({ "code": code2, "codeVerifier": verifier })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(!exch_body["accessToken"].as_str().expect("tok").is_empty());

    // Replay rejected
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/auth/exchange",
        None,
        None,
        Some(json!({ "code": code2, "codeVerifier": verifier })),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_api_key_lifecycle_and_granular_permissions() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let _user = create_user(&test_db.db, "keyuser@example.com", "Pass123!", false, None).await;
    let (_, _, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "keyuser@example.com", "password": "Pass123!" })),
    )
    .await;
    let token = login_body["accessToken"].as_str().expect("token").to_string();

    // Create key with ONLY user.read and apiKey.read
    let (st, _, create_body) = send_json(
        &app,
        Method::POST,
        "/api-keys",
        Some(&token),
        None,
        Some(json!({
            "name": "ReadOnly Key",
            "permissions": ["user.read", "apiKey.read"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let secret = create_body["secret"].as_str().expect("secret").to_string();
    let key_id = create_body["apiKey"]["id"].as_str().expect("key id").to_string();

    // Authenticate with granular permission -> GET /users/me and GET /api-keys/me succeed
    let (st, _, me_body) =
        send_json(&app, Method::GET, "/users/me", None, Some(&secret), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(me_body["email"], "keyuser@example.com");

    let (st, _, my_key) =
        send_json(&app, Method::GET, "/api-keys/me", None, Some(&secret), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(my_key["id"], key_id);

    // Unauthorized permission -> PUT /users/me rejected with 403
    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/users/me",
        None,
        Some(&secret),
        Some(json!({ "name": "Hacked" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Update API key
    let (st, _, upd_key) = send_json(
        &app,
        Method::PUT,
        &format!("/api-keys/{key_id}"),
        Some(&token),
        None,
        Some(json!({ "name": "Renamed Key", "permissions": ["user.read", "apiKey.read"] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(upd_key["name"], "Renamed Key");

    // Rotate API key -> old secret fails, new secret succeeds
    let (st, _, rot_body) = send_json(
        &app,
        Method::POST,
        &format!("/api-keys/{key_id}/rotate"),
        Some(&token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let new_secret = rot_body["secret"].as_str().expect("new secret").to_string();
    assert_ne!(secret, new_secret);

    let (st, _, _) = send_json(&app, Method::GET, "/users/me", None, Some(&secret), None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let (st, _, _) = send_json(&app, Method::GET, "/users/me", None, Some(&new_secret), None).await;
    assert_eq!(st, StatusCode::OK);

    // Delete API key
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/api-keys/{key_id}"),
        Some(&token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, list_keys) =
        send_json(&app, Method::GET, "/api-keys", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_keys.as_array().expect("arr").len(), 0);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_sessions_admin_users_and_user_metadata_routes() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let admin = create_user(&test_db.db, "adm@example.com", "Admin123!", true, None).await;
    let (_, _, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "adm@example.com", "password": "Admin123!" })),
    )
    .await;
    let admin_token = login_body["accessToken"].as_str().expect("token").to_string();

    // Sessions CRUD
    let (st, _, created_sess) = send_json(
        &app,
        Method::POST,
        "/sessions",
        Some(&admin_token),
        None,
        Some(json!({ "deviceType": "CLI", "deviceOs": "macOS", "duration": 3600 })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sess_id = created_sess["id"].as_str().expect("sess id").to_string();

    let (st, _, sess_list) =
        send_json(&app, Method::GET, "/sessions", Some(&admin_token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sess_list.as_array().expect("arr").len(), 2);

    let (st, _, upd_sess) = send_json(
        &app,
        Method::PUT,
        &format!("/sessions/{sess_id}"),
        Some(&admin_token),
        None,
        Some(json!({ "isPendingSyncReset": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(upd_sess["isPendingSyncReset"], true);

    let (st, _, _) = send_json(
        &app,
        Method::POST,
        &format!("/sessions/{sess_id}/lock"),
        Some(&admin_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // DELETE /sessions deletes non-current sessions but keeps current session
    let (st, _, _) =
        send_json(&app, Method::DELETE, "/sessions", Some(&admin_token), None, None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, sess_after) =
        send_json(&app, Method::GET, "/sessions", Some(&admin_token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sess_after.as_array().expect("arr").len(), 1);
    assert_eq!(sess_after[0]["current"], true);

    // Admin User CRUD + restore + statistics
    let (st, _, created_user) = send_json(
        &app,
        Method::POST,
        "/admin/users",
        Some(&admin_token),
        None,
        Some(json!({
            "email": "bob@example.com",
            "password": "BobPassword1!",
            "name": "Bob",
            "quotaSizeInBytes": 1000000,
            "isAdmin": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let bob_id_str = created_user["id"].as_str().expect("bob id").to_string();
    let bob_id = UserId::from_uuid(Uuid::parse_str(&bob_id_str).expect("uuid"));

    // Create an asset for Bob to verify statistics & calendar heatmap
    let _asset = create_asset(&test_db.db, bob_id, "holiday.jpg", AssetVisibility::Timeline).await;

    let (st, _, stats) = send_json(
        &app,
        Method::GET,
        &format!("/admin/users/{bob_id_str}/statistics"),
        Some(&admin_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(stats["images"], 1);
    assert_eq!(stats["totalBytes"], 1024);

    let (st, _, heatmap) = send_json(
        &app,
        Method::GET,
        &format!("/admin/users/{bob_id_str}/calendar-heatmap"),
        Some(&admin_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(heatmap.as_array().expect("arr").len(), 1);

    // Soft delete + restore
    let (st, _, del_user) = send_json(
        &app,
        Method::DELETE,
        &format!("/admin/users/{bob_id_str}"),
        Some(&admin_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(del_user["status"], "removing");

    let (st, _, rest_user) = send_json(
        &app,
        Method::POST,
        &format!("/admin/users/{bob_id_str}/restore"),
        Some(&admin_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rest_user["status"], "active");

    // User preferences, onboarding, license, heatmap
    let (st, _, prefs) = send_json(
        &app,
        Method::PUT,
        "/users/me/preferences",
        Some(&admin_token),
        None,
        Some(json!({ "ratings": { "enabled": true } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(prefs["ratings"]["enabled"], true);

    let (st, _, onb) = send_json(
        &app,
        Method::PUT,
        "/users/me/onboarding",
        Some(&admin_token),
        None,
        Some(json!({ "isOnboarded": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(onb["isOnboarded"], true);

    let (st, _, lic) = send_json(
        &app,
        Method::PUT,
        "/users/me/license",
        Some(&admin_token),
        None,
        Some(json!({ "licenseKey": "IMSV-1234", "activationKey": "ACT-5678" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(lic["licenseKey"], "IMSV-1234");

    let _admin_asset =
        create_asset(&test_db.db, admin.id, "adm.jpg", AssetVisibility::Timeline).await;
    let (st, _, my_hm) = send_json(
        &app,
        Method::GET,
        "/users/me/calendar-heatmap",
        Some(&admin_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(my_hm.as_array().expect("arr").len(), 1);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_user_groups_owner_only_enforcement_and_unified_grants() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let cg: ClusterGroupId = immich_testkit::create_cluster_group(&test_db.db, Some("CG")).await;
    let owner = create_user(&test_db.db, "owner@example.com", "Pass123!", false, Some(cg)).await;
    let member = create_user(&test_db.db, "member@example.com", "Pass123!", false, Some(cg)).await;
    let admin = create_user(&test_db.db, "admin@example.com", "Pass123!", true, Some(cg)).await;

    let (_, _, own_login) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "owner@example.com", "password": "Pass123!" })),
    )
    .await;
    let owner_token = own_login["accessToken"].as_str().expect("tok").to_string();

    let (_, _, adm_login) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "admin@example.com", "password": "Pass123!" })),
    )
    .await;
    let admin_token = adm_login["accessToken"].as_str().expect("tok").to_string();

    let (_, _, mem_login) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "member@example.com", "password": "Pass123!" })),
    )
    .await;
    let member_token = mem_login["accessToken"].as_str().expect("tok").to_string();

    // Owner creates user group
    let (st, _, grp) = send_json(
        &app,
        Method::POST,
        "/user-groups",
        Some(&owner_token),
        None,
        Some(json!({
            "name": "Family",
            "description": "Close family",
            "memberIds": []
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let gid = grp["id"].as_str().expect("gid").to_string();

    // Admin (non-owner) MUST be rejected when trying to mutate membership!
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        &format!("/user-groups/{gid}/members"),
        Some(&admin_token),
        None,
        Some(json!({ "userIds": [admin.id.to_string()] })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Owner adds member
    let (st, _, members) = send_json(
        &app,
        Method::POST,
        &format!("/user-groups/{gid}/members"),
        Some(&owner_token),
        None,
        Some(json!({ "userIds": [member.id.to_string()], "role": "member" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(members.as_array().expect("arr").len(), 1);

    // Member can GET group details and list their groups
    let (st, _, detail) = send_json(
        &app,
        Method::GET,
        &format!("/user-groups/{gid}"),
        Some(&member_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail["name"], "Family");

    // Unified Sharing Grants CRUD on an album owned by `owner`
    let album_id = create_album(&test_db.db, owner.id, "Shared Trip").await;
    let (st, _, grant_body) = send_json(
        &app,
        Method::POST,
        "/sharing/grants",
        Some(&owner_token),
        None,
        Some(json!({
            "resourceType": "album",
            "resourceId": album_id.to_string(),
            "granteeGroupId": gid,
            "role": "viewer",
            "canDownload": true,
            "canUpload": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let grant_id = grant_body["id"].as_str().expect("grant id").to_string();

    // Member lists grants for self -> sees group grant
    let (st, _, user_grants) = send_json(
        &app,
        Method::GET,
        "/sharing/grants",
        Some(&member_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(user_grants.as_array().expect("arr").len(), 1);

    // Owner patches grant role to editor
    let (st, _, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/sharing/grants/{grant_id}"),
        Some(&owner_token),
        None,
        Some(json!({ "role": "editor", "canUpload": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(patched["role"], "editor");
    assert_eq!(patched["canUpload"], true);

    // Owner revokes grant
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/sharing/grants/{grant_id}"),
        Some(&owner_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Owner transfers ownership to member, then member deletes group
    let (st, _, xfer) = send_json(
        &app,
        Method::POST,
        &format!("/user-groups/{gid}/transfer-ownership"),
        Some(&owner_token),
        None,
        Some(json!({ "newOwnerId": member.id.to_string() })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(xfer["ownerId"], member.id.to_string());

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/user-groups/{gid}"),
        Some(&member_token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_passkeys_and_oauth_helper_endpoints() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let user = create_user(&test_db.db, "pk@example.com", "Pass123!", false, None).await;
    let (_, _, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "pk@example.com", "password": "Pass123!" })),
    )
    .await;
    let token = login_body["accessToken"].as_str().expect("tok").to_string();

    // Start passkey registration -> creates PasskeyRegistration challenge
    let (st, _, ccr) = send_json(
        &app,
        Method::POST,
        "/passkeys/registration/start",
        Some(&token),
        None,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(ccr["publicKey"]["challenge"].as_str().is_some());

    let cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM auth_challenges WHERE user_id = $1 AND type = 'PasskeyRegistration'",
    )
    .bind(user.id.into_inner())
    .fetch_one(test_db.pool())
    .await
    .expect("count");
    assert_eq!(cnt, 1);

    let (st, _, list_pk) =
        send_json(&app, Method::GET, "/passkeys", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list_pk.as_array().expect("arr").len(), 0);

    // No passkeys yet -> authentication start returns 400
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/passkeys/authentication/start",
        None,
        None,
        Some(json!({ "email": "pk@example.com" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // OAuth mobile redirect when disabled returns 400; backchannel logout with invalid JWT returns 400
    let (st, _, _) =
        send_json(&app, Method::GET, "/oauth/mobile-redirect?code=1", None, None, None).await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/oauth/backchannel-logout",
        None,
        None,
        Some(json!({ "logoutToken": "not-a-jwt" })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_profile_image_upload_fetch_delete_and_admin_unlink_all() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let app = build_app(state);

    let admin = create_user(&test_db.db, "pimg@example.com", "Pass123!", true, None).await;
    sqlx::query("UPDATE users SET oauth_id = 'sub-123' WHERE id = $1")
        .bind(admin.id.into_inner())
        .execute(test_db.pool())
        .await
        .expect("set oauth_id");

    let (_, _, login_body) = send_json(
        &app,
        Method::POST,
        "/auth/login",
        None,
        None,
        Some(json!({ "email": "pimg@example.com", "password": "Pass123!" })),
    )
    .await;
    let token = login_body["accessToken"].as_str().expect("tok").to_string();

    // Multipart profile image upload
    let boundary = "----immichTestBoundary";
    let body_bytes = format!(
        "--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"avatar.jpg\"\r\nContent-Type: image/jpeg\r\n\r\nFAKEJPEG\r\n--{boundary}--\r\n"
    );
    let req = Request::builder()
        .method(Method::POST)
        .uri("/users/profile-image")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(body_bytes))
        .expect("multipart req");
    let resp = app.clone().oneshot(req).await.expect("upload");
    assert_eq!(resp.status(), StatusCode::CREATED);

    // Fetch profile image
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("/users/{}/profile-image", admin.id))
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .expect("get img");
    let resp = app.clone().oneshot(req).await.expect("get");
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = to_bytes(resp.into_body(), 1024).await.expect("bytes");
    assert_eq!(&bytes[..], b"FAKEJPEG");

    // Delete profile image
    let (st, _, _) =
        send_json(&app, Method::DELETE, "/users/profile-image", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Admin unlink-all clears oauth_id
    let (st, _, _) =
        send_json(&app, Method::POST, "/admin/auth/unlink-all", Some(&token), None, None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let oauth_id: Option<String> = sqlx::query_scalar("SELECT oauth_id FROM users WHERE id = $1")
        .bind(admin.id.into_inner())
        .fetch_one(test_db.pool())
        .await
        .expect("query oauth_id");
    assert!(oauth_id.is_none());

    test_db.cleanup().await;
}

#[tokio::test]
async fn test_openapi_spec_contains_all_80_auth_routes() {
    let test_db = TestDb::new().await;
    let state = make_test_state(&test_db);
    let (_router, openapi): (Router, _) = auth_router().with_state(state).split_for_parts();

    let json_spec = serde_json::to_value(&openapi).expect("serialize openapi");
    assert!(json_spec["paths"].is_object());

    let mut actual: BTreeSet<(String, String)> = BTreeSet::new();
    for (path, item) in &openapi.paths.paths {
        if item.get.is_some() {
            actual.insert(("GET".into(), path.clone()));
        }
        if item.post.is_some() {
            actual.insert(("POST".into(), path.clone()));
        }
        if item.put.is_some() {
            actual.insert(("PUT".into(), path.clone()));
        }
        if item.patch.is_some() {
            actual.insert(("PATCH".into(), path.clone()));
        }
        if item.delete.is_some() {
            actual.insert(("DELETE".into(), path.clone()));
        }
    }

    let expected = [
        // Authentication (20)
        ("GET", "/auth/status"),
        ("POST", "/auth/admin-sign-up"),
        ("POST", "/auth/login"),
        ("POST", "/auth/logout"),
        ("POST", "/auth/validateToken"),
        ("POST", "/auth/change-password"),
        ("POST", "/auth/pin-code"),
        ("PUT", "/auth/pin-code"),
        ("DELETE", "/auth/pin-code"),
        ("POST", "/auth/session/lock"),
        ("POST", "/auth/session/unlock"),
        ("POST", "/auth/code"),
        ("POST", "/auth/exchange"),
        ("POST", "/oauth/authorize"),
        ("POST", "/oauth/callback"),
        ("POST", "/oauth/link"),
        ("POST", "/oauth/unlink"),
        ("GET", "/oauth/mobile-redirect"),
        ("POST", "/oauth/backchannel-logout"),
        ("POST", "/admin/auth/unlink-all"),
        // Passkeys (8)
        ("POST", "/passkeys/registration/start"),
        ("POST", "/passkeys/registration/finish"),
        ("POST", "/passkeys/authentication/start"),
        ("POST", "/passkeys/authentication/finish"),
        ("GET", "/passkeys"),
        ("GET", "/passkeys/{id}"),
        ("PATCH", "/passkeys/{id}"),
        ("DELETE", "/passkeys/{id}"),
        // Sessions (6)
        ("GET", "/sessions"),
        ("POST", "/sessions"),
        ("PUT", "/sessions/{id}"),
        ("DELETE", "/sessions"),
        ("DELETE", "/sessions/{id}"),
        ("POST", "/sessions/{id}/lock"),
        // API keys (7)
        ("GET", "/api-keys"),
        ("GET", "/api-keys/me"),
        ("GET", "/api-keys/{id}"),
        ("POST", "/api-keys"),
        ("PUT", "/api-keys/{id}"),
        ("DELETE", "/api-keys/{id}"),
        ("POST", "/api-keys/{id}/rotate"),
        // Users (16)
        ("GET", "/users"),
        ("GET", "/users/me"),
        ("PUT", "/users/me"),
        ("GET", "/users/{id}"),
        ("POST", "/users/profile-image"),
        ("DELETE", "/users/profile-image"),
        ("GET", "/users/{id}/profile-image"),
        ("GET", "/users/me/preferences"),
        ("PUT", "/users/me/preferences"),
        ("GET", "/users/me/onboarding"),
        ("PUT", "/users/me/onboarding"),
        ("DELETE", "/users/me/onboarding"),
        ("GET", "/users/me/license"),
        ("PUT", "/users/me/license"),
        ("DELETE", "/users/me/license"),
        ("GET", "/users/me/calendar-heatmap"),
        // Users (admin) (11)
        ("GET", "/admin/users"),
        ("POST", "/admin/users"),
        ("GET", "/admin/users/{id}"),
        ("PUT", "/admin/users/{id}"),
        ("DELETE", "/admin/users/{id}"),
        ("POST", "/admin/users/{id}/restore"),
        ("GET", "/admin/users/{id}/preferences"),
        ("PUT", "/admin/users/{id}/preferences"),
        ("GET", "/admin/users/{id}/sessions"),
        ("GET", "/admin/users/{id}/statistics"),
        ("GET", "/admin/users/{id}/calendar-heatmap"),
        // User Groups & Unified Sharing Grants (12)
        ("GET", "/user-groups"),
        ("POST", "/user-groups"),
        ("GET", "/user-groups/{id}"),
        ("PUT", "/user-groups/{id}"),
        ("DELETE", "/user-groups/{id}"),
        ("POST", "/user-groups/{id}/members"),
        ("DELETE", "/user-groups/{id}/members/{userId}"),
        ("POST", "/user-groups/{id}/transfer-ownership"),
        ("GET", "/sharing/grants"),
        ("POST", "/sharing/grants"),
        ("PATCH", "/sharing/grants/{id}"),
        ("DELETE", "/sharing/grants/{id}"),
    ];

    assert_eq!(expected.len(), 80);
    for (method, path) in expected {
        assert!(
            actual.contains(&(method.to_string(), path.to_string())),
            "missing OpenAPI operation: {method} {path}"
        );
    }
    assert_eq!(actual.len(), 80);

    // Ensure no unused row import warning
    let _ = |r: &sqlx::postgres::PgRow| -> i64 { r.get(0) };

    test_db.cleanup().await;
}
