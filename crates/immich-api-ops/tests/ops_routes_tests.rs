use axum::body::{to_bytes, Body};
use axum::Router;
use chrono::Utc;
use http::{header, Method, Request, StatusCode};
use immich_api_core::AppState;
use immich_core::{
    AssetVisibility, IntegrityReportType, Job, NotificationLevel, NotificationType, QueueName,
    SyncEntityType, SyncRequestType,
};
use immich_storage::IntegrityScanner;
use immich_sync::{MaintenanceService, SyncStreamEvent};
use immich_testkit::{
    create_asset, create_session_token, create_user, make_test_state, TestDb,
};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

fn build_app(state: AppState) -> Router {
    let (router, _) = immich_api_ops::router().split_for_parts();
    router.with_state(state)
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, http::HeaderMap, Vec<u8>) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    let req_body = if let Some(val) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(serde_json::to_vec(&val).unwrap())
    } else {
        Body::empty()
    };
    let req = builder.body(req_body).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), 10 * 1024 * 1024).await.unwrap();
    (status, headers, bytes.to_vec())
}

fn json_val(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap_or_else(|e| {
        panic!(
            "invalid JSON ({e}): {}",
            String::from_utf8_lossy(bytes)
        )
    })
}

#[tokio::test]
async fn server_routes_and_admin_guards() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state.clone());

    let admin = create_user(&tdb.db, "admin-srv@test.local", "pw123", true, None).await;
    let user = create_user(&tdb.db, "user-srv@test.local", "pw123", false, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;
    let (_, user_tok) = create_session_token(&tdb.db, user.id, None).await;
    let _asset = create_asset(&tdb.db, user.id, "photo1.jpg", AssetVisibility::Timeline).await;

    // 1. Public server endpoints
    let (st, _, body) = send_json(&app, Method::GET, "/server/ping", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body), json!({ "res": "pong" }));

    let (st, _, body) = send_json(&app, Method::GET, "/server/version", None, None).await;
    assert_eq!(st, StatusCode::OK);
    let ver = json_val(&body);
    assert_eq!(ver["major"], 3);
    assert_eq!(ver["minor"], 4);
    assert_eq!(ver["patch"], 2);

    let (st, _, body) = send_json(&app, Method::GET, "/server/features", None, None).await;
    assert_eq!(st, StatusCode::OK);
    let feat = json_val(&body);
    assert_eq!(feat["search"], true);
    assert_eq!(feat["realtimeTranscoding"], true);

    let (st, _, body) = send_json(&app, Method::GET, "/server/config", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["isInitialized"], true);

    let (st, _, body) = send_json(&app, Method::GET, "/server/media-types", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(json_val(&body)["image"].as_array().unwrap().len() >= 5);

    let (st, _, body) = send_json(&app, Method::GET, "/server/version-history", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!json_val(&body).as_array().unwrap().is_empty());

    // 2. Authenticated user routes
    let (st, _, body) = send_json(&app, Method::GET, "/server/about", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["version"], "v3.4.2");

    let (st, _, _) = send_json(&app, Method::GET, "/server/apk-links", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    // 3. Admin guard on /server/statistics, /server/storage, /server/version-check, /server/license
    let (st, _, _) = send_json(&app, Method::GET, "/server/statistics", None, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let (st, _, _) = send_json(&app, Method::GET, "/server/statistics", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _, body) =
        send_json(&app, Method::GET, "/server/statistics", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let stats = json_val(&body);
    assert_eq!(stats["photos"], 1);
    assert_eq!(stats["usage"], 1024);

    let (st, _, _) = send_json(&app, Method::GET, "/server/storage", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) =
        send_json(&app, Method::GET, "/server/version-check", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    // License lifecycle
    let (st, _, _) = send_json(&app, Method::GET, "/server/license", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        "/server/license",
        Some(&admin_tok),
        Some(json!({
            "activationKey": "act-123",
            "licenseKey": "IMSV-AAAA-BBBB-CCCC-DDDD-EEEE-FFFF-1111-2222"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        json_val(&body)["licenseKey"],
        "IMSV-AAAA-BBBB-CCCC-DDDD-EEEE-FFFF-1111-2222"
    );

    let (st, _, _) = send_json(&app, Method::GET, "/server/license", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) =
        send_json(&app, Method::DELETE, "/server/license", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn layered_config_system_metadata_and_storage_template_preview() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state);

    let admin = create_user(&tdb.db, "admin-cfg@test.local", "pw123", true, None).await;
    let user = create_user(&tdb.db, "user-cfg@test.local", "pw123", false, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;
    let (_, user_tok) = create_session_token(&tdb.db, user.id, None).await;

    // Public config & defaults
    let (st, _, body) = send_json(&app, Method::GET, "/public/config", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["passwordLoginEnabled"], true);

    let (st, _, _) = send_json(&app, Method::GET, "/public/config/defaults", None, None).await;
    assert_eq!(st, StatusCode::OK);

    // User config & defaults
    let (st, _, _) = send_json(&app, Method::GET, "/config", None, None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
    let (st, _, _) = send_json(&app, Method::GET, "/config", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = send_json(&app, Method::GET, "/config/defaults", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    // Admin config forbidden for non-admin
    let (st, _, _) = send_json(&app, Method::GET, "/admin/config", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _, body) = send_json(&app, Method::GET, "/admin/config", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let mut sys_cfg = json_val(&body);
    sys_cfg["server"]["loginPageMessage"] = json!("Welcome to Rust Immich");
    sys_cfg["trash"]["days"] = json!(45);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        "/admin/config",
        Some(&admin_tok),
        Some(sys_cfg),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["trash"]["days"], 45);

    // Public layer reflects updated admin config!
    let (st, _, body) = send_json(&app, Method::GET, "/public/config", None, None).await;
    assert_eq!(st, StatusCode::OK);
    let pub_cfg = json_val(&body);
    assert_eq!(pub_cfg["loginPageMessage"], "Welcome to Rust Immich");
    assert_eq!(pub_cfg["trashDays"], 45);

    // Admin defaults & storage template & preview
    let (st, _, _) =
        send_json(&app, Method::GET, "/admin/config/defaults", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/admin/config/storage-template",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!json_val(&body)["options"].as_array().unwrap().is_empty());

    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/config/storage-template/preview",
        Some(&admin_tok),
        Some(json!({
            "template": "{{y}}/{{MM}}/{{album}}/{{filename}}",
            "filename": "../evil:photo",
            "ext": "jpg",
            "album": "Trip / 2026",
            "date": "2026-12-02T10:00:00Z"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let preview_path = json_val(&body)["path"].as_str().unwrap().to_string();
    assert!(!preview_path.contains(".."));
    assert!(preview_path.starts_with("2026/12/Trip _ 2026/"));
    assert!(preview_path.ends_with(".jpg"));

    // System config + system metadata
    let (st, _, _) = send_json(&app, Method::GET, "/system-config", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) =
        send_json(&app, Method::GET, "/system-config/defaults", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let (st, _, _) = send_json(
        &app,
        Method::GET,
        "/system-config/storage-template-options",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/system-metadata/admin-onboarding",
        Some(&admin_tok),
        Some(json!({ "isOnboarded": true })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/system-metadata/admin-onboarding",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["isOnboarded"], true);

    let (st, _, _) = send_json(
        &app,
        Method::GET,
        "/system-metadata/reverse-geocoding-state",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = send_json(
        &app,
        Method::GET,
        "/system-metadata/version-check-state",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    tdb.cleanup().await;
}

#[tokio::test]
async fn queues_lifecycle_and_legacy_jobs() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state.clone());

    let admin = create_user(&tdb.db, "admin-q@test.local", "pw123", true, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;
    let asset = create_asset(&tdb.db, admin.id, "q.jpg", AssetVisibility::Timeline).await;

    // Seed waiting job
    state
        .jobs
        .enqueue_now(
            &Job::GenerateThumbnails {
                asset_id: asset,
                force: false,
            },
            0,
            None,
        )
        .await
        .unwrap();

    // 1. List queues
    let (st, _, body) = send_json(&app, Method::GET, "/queues", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let queues = json_val(&body);
    let thumb = queues
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["name"] == "thumbnailGeneration")
        .unwrap();
    assert_eq!(thumb["statistics"]["waiting"], 1);
    assert_eq!(thumb["isPaused"], false);

    // 2. Pause -> Resume
    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        "/queues/thumbnailGeneration",
        Some(&admin_tok),
        Some(json!({ "isPaused": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["isPaused"], true);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        "/queues/thumbnailGeneration",
        Some(&admin_tok),
        Some(json!({ "isPaused": false })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["isPaused"], false);

    // List jobs in queue
    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/queues/thumbnailGeneration/jobs",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    // 3. Empty queue
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        "/queues/thumbnailGeneration/jobs",
        Some(&admin_tok),
        Some(json!({ "failed": false })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/queues/thumbnailGeneration",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["statistics"]["waiting"], 0);

    // Retry failed
    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/queues/thumbnailGeneration/retry-failed",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["retried"], 0);

    // 4. Legacy POST /jobs -> GET /jobs -> PUT /jobs/{name}
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/jobs",
        Some(&admin_tok),
        Some(json!({ "name": "backup-database" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = send_json(&app, Method::GET, "/jobs", Some(&admin_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["backupDatabase"]["jobCounts"]["waiting"], 1);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        "/jobs/backupDatabase",
        Some(&admin_tok),
        Some(json!({ "command": "pause" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["queueStatus"]["isPaused"], true);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        "/jobs/backupDatabase",
        Some(&admin_tok),
        Some(json!({ "command": "empty" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["jobCounts"]["waiting"], 0);

    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/jobs/backupDatabase",
        Some(&admin_tok),
        Some(json!({ "command": "resume" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    tdb.cleanup().await;
}

#[tokio::test]
async fn workflows_crud_triggers_logs_share_and_plugins() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state);

    let admin = create_user(&tdb.db, "admin-wf@test.local", "pw123", true, None).await;
    let user = create_user(&tdb.db, "user-wf@test.local", "pw123", false, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;
    let (_, user_tok) = create_session_token(&tdb.db, user.id, None).await;

    // 1. Triggers
    let (st, _, body) = send_json(&app, Method::GET, "/workflows/triggers", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(json_val(&body).as_array().unwrap().len() >= 5);

    // 2. Create workflow
    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/workflows",
        Some(&user_tok),
        Some(json!({
            "trigger": "AssetUpload",
            "name": "Auto Favorite",
            "description": "Marks uploads favorite",
            "enabled": true,
            "logging": true,
            "steps": [{
                "builtinAction": "action.webhook",
                "enabled": true,
                "config": {
                    "url": "https://api.example.com/hook",
                    "apiKey": "super-secret-value",
                    "albumId": Uuid::now_v7()
                }
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let wf = json_val(&body);
    let wf_id = wf["id"].as_str().unwrap().to_string();

    // 3. List, get, update
    let (st, _, body) = send_json(&app, Method::GET, "/workflows", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    let (st, _, _) =
        send_json(&app, Method::GET, &format!("/workflows/{wf_id}"), Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        &format!("/workflows/{wf_id}"),
        Some(&user_tok),
        Some(json!({ "name": "Auto Favorite v2" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["name"], "Auto Favorite v2");

    // 4. Logs + share export (sanitizes secrets & internal IDs)
    let (st, _, body) = send_json(
        &app,
        Method::GET,
        &format!("/workflows/{wf_id}/logs"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(json_val(&body).as_array().unwrap().is_empty());

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        &format!("/workflows/{wf_id}/share"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let share = json_val(&body);
    assert_eq!(share["steps"][0]["config"]["apiKey"], "[REDACTED]");
    assert!(share["steps"][0]["config"].get("albumId").is_none());

    // 5. Delete workflow
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/workflows/{wf_id}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // 6. Plugins register (admin only), list, methods, templates, get, delete
    let minimal_wasm: Vec<u8> = vec![
        0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00,
        0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,
        0x03, 0x02, 0x01, 0x00,
        0x07, 0x07, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x00,
        0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x00, 0x0b,
    ];
    let plugin_payload = json!({
        "enabled": true,
        "name": "sample-plugin",
        "version": "1.0.0",
        "title": "Sample Plugin",
        "description": "Test WASM plugin",
        "author": "immich-rs",
        "wasmBytes": minimal_wasm,
        "templates": [{"title": "Sample Template"}],
        "methods": [{
            "name": "run",
            "title": "Run Method",
            "description": "Runs plugin",
            "types": ["AssetV1"]
        }]
    });

    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/plugins",
        Some(&user_tok),
        Some(plugin_payload.clone()),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/plugins",
        Some(&admin_tok),
        Some(plugin_payload),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let plugin_id = json_val(&body)["id"].as_str().unwrap().to_string();

    let (st, _, body) = send_json(&app, Method::GET, "/plugins", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    let (st, _, body) =
        send_json(&app, Method::GET, "/plugins/methods", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    let (st, _, body) =
        send_json(&app, Method::GET, "/plugins/templates", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    let (st, _, _) = send_json(
        &app,
        Method::GET,
        &format!("/plugins/{plugin_id}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/plugins/{plugin_id}"),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn notifications_crud_and_admin_template_preview() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state);

    let admin = create_user(&tdb.db, "admin-n@test.local", "pw123", true, None).await;
    let user = create_user(&tdb.db, "user-n@test.local", "pw123", false, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;
    let (_, user_tok) = create_session_token(&tdb.db, user.id, None).await;

    // 1. Admin creates notification for user
    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/notifications",
        Some(&admin_tok),
        Some(json!({
            "userId": user.id,
            "level": NotificationLevel::Info,
            "type": NotificationType::SystemMessage,
            "title": "Welcome",
            "description": "Account ready"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let notif_id = json_val(&body)["id"].as_str().unwrap().to_string();

    // 2. List, get, mark read, bulk unread, delete
    let (st, _, body) = send_json(&app, Method::GET, "/notifications", Some(&user_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    let (st, _, _) = send_json(
        &app,
        Method::GET,
        &format!("/notifications/{notif_id}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, body) = send_json(
        &app,
        Method::PUT,
        &format!("/notifications/{notif_id}"),
        Some(&user_tok),
        Some(json!({ "readAt": Utc::now().to_rfc3339() })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(json_val(&body)["readAt"].is_string());

    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/notifications",
        Some(&user_tok),
        Some(json!({ "ids": [notif_id], "readAt": null })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/notifications?unread=true",
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body).as_array().unwrap().len(), 1);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/notifications/{notif_id}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // 3. Admin template render & preview
    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/notifications/templates/album-invite/preview",
        Some(&admin_tok),
        Some(json!({
            "inviterName": "Alice",
            "albumName": "Summer 2026",
            "albumUrl": "https://immich.local/albums/1"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let preview = json_val(&body);
    assert!(preview["subject"].as_str().unwrap().contains("Summer 2026"));
    assert!(preview["html"].as_str().unwrap().contains("Alice"));

    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/notifications/templates/album-invite",
        Some(&admin_tok),
        Some(json!({
            "inviterName": "Alice",
            "albumName": "Summer 2026"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["name"], "album-invite");

    tdb.cleanup().await;
}

#[tokio::test]
async fn sync_v2_ndjson_stream_and_acks_roundtrip() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state);

    let user = create_user(&tdb.db, "sync-http@test.local", "pw123", false, None).await;
    let (_, tok) = create_session_token(&tdb.db, user.id, None).await;
    let asset = create_asset(&tdb.db, user.id, "sync_photo.jpg", AssetVisibility::Timeline).await;

    // 1. POST /sync/stream -> application/jsonlines+json NDJSON
    let (st, headers, body) = send_json(
        &app,
        Method::POST,
        "/sync/stream",
        Some(&tok),
        Some(json!({
            "types": [SyncRequestType::AuthUsersV2, SyncRequestType::AssetsV2]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/jsonlines+json")
    );

    let text = std::str::from_utf8(&body).unwrap();
    let events: Vec<SyncStreamEvent> = text
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(events
        .iter()
        .any(|e| e.entity_type == SyncEntityType::AssetV2 && e.data["id"] == asset.to_string()));
    assert_eq!(
        events.last().map(|e| e.entity_type),
        Some(SyncEntityType::SyncCompleteV1)
    );

    // 2. POST /sync/ack -> GET /sync/ack -> DELETE /sync/ack
    let acks: Vec<String> = events.iter().map(|e| e.ack.clone()).collect();
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/sync/ack",
        Some(&tok),
        Some(json!({ "acks": acks })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = send_json(&app, Method::GET, "/sync/ack", Some(&tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(!json_val(&body).as_array().unwrap().is_empty());

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        "/sync/ack",
        Some(&tok),
        Some(json!({ "types": [SyncEntityType::AssetV2] })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, body) = send_json(&app, Method::GET, "/sync/ack", Some(&tok), None).await;
    assert_eq!(st, StatusCode::OK);
    let remaining = json_val(&body);
    assert!(!remaining
        .as_array()
        .unwrap()
        .iter()
        .any(|a| a["type"] == "AssetV2"));

    // Delete all remaining acks with empty body
    let (st, _, _) = send_json(&app, Method::DELETE, "/sync/ack", Some(&tok), None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn maintenance_integrity_backups_and_hls_security() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = build_app(state.clone());

    let admin = create_user(&tdb.db, "admin-ops@test.local", "pw123", true, None).await;
    let user = create_user(&tdb.db, "user-ops@test.local", "pw123", false, None).await;
    let other_user = create_user(&tdb.db, "other-ops@test.local", "pw123", false, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;
    let (_, user_tok) = create_session_token(&tdb.db, user.id, None).await;
    let (_, other_tok) = create_session_token(&tdb.db, other_user.id, None).await;

    // 1. Maintenance status/toggle + token login + detect-install
    let (st, _, body) = send_json(&app, Method::GET, "/admin/maintenance/status", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["active"], false);

    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/maintenance",
        Some(&admin_tok),
        Some(json!({ "action": "start" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(json_val(&body)["active"], true);

    let maint_svc = MaintenanceService::new(
        tdb.db.clone(),
        state.config.app.media_location.clone(),
    );
    let mtok = maint_svc.issue_maintenance_token("admin-ops").await.unwrap();
    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/maintenance/login",
        None,
        Some(json!({ "token": mtok })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(json_val(&body)["username"], "maintenance");

    let (st, _, body) = send_json(
        &app,
        Method::POST,
        "/admin/maintenance",
        Some(&admin_tok),
        Some(json!({ "action": "end" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(json_val(&body)["active"], false);

    let (st, _, _) = send_json(
        &app,
        Method::GET,
        "/admin/maintenance/detect-install",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 2. Integrity summary + report + CSV + delete
    let asset = create_asset(&tdb.db, user.id, "missing.mp4", AssetVisibility::Timeline).await;
    let scanner = IntegrityScanner::new(tdb.db.clone(), state.storage.clone());
    let summary = scanner.scan(false).await.unwrap();
    assert_eq!(summary.missing_file, 1);

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/admin/integrity/summary",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(json_val(&body)["missing_file"], 1);

    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/admin/integrity/report?type=missing_file",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let report_id = json_val(&body)["items"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, headers, csv_bytes) = send_json(
        &app,
        Method::GET,
        "/admin/integrity/report/missing_file/csv",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(headers
        .get(header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .starts_with("text/csv"));
    let csv_str = std::str::from_utf8(&csv_bytes).unwrap();
    assert!(csv_str.contains("missing.mp4"));
    let _ = IntegrityReportType::MissingFile;
    let _ = QueueName::BackupDatabase;

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/admin/integrity/report/{report_id}"),
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // 3. HLS adaptive playlists + principal binding + segment path traversal rejection (400!)
    let (st, headers, m3u8_bytes) = send_json(
        &app,
        Method::GET,
        &format!("/assets/{asset}/video/stream/main.m3u8"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/vnd.apple.mpegurl")
    );
    assert_eq!(
        headers
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );

    let master_text = std::str::from_utf8(&m3u8_bytes).unwrap();
    let variant_line = master_text
        .lines()
        .find(|l| l.ends_with("/playlist.m3u8"))
        .unwrap();
    let session_id = variant_line.split('/').next().unwrap();

    // Owner accesses variant media playlist
    let (st, _, media_bytes) = send_json(
        &app,
        Method::GET,
        &format!("/assets/{asset}/video/stream/{variant_line}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let media_text = std::str::from_utf8(&media_bytes).unwrap();
    assert!(media_text.contains("#EXT-X-MAP:URI=\"init.mp4\""));
    assert!(media_text.contains("seg_0.m4s"));

    // Different principal cannot hijack HLS session
    let (st, _, _) = send_json(
        &app,
        Method::GET,
        &format!("/assets/{asset}/video/stream/{variant_line}"),
        Some(&other_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Path traversal / invalid segment filename MUST be rejected with 400!
    for bad_seg in ["..%2Fetc%2Fpasswd", "evil.ts", "seg_-1.m4s", "secret.mp4"] {
        let (st, _, _) = send_json(
            &app,
            Method::GET,
            &format!("/assets/{asset}/video/stream/{session_id}/0/{bad_seg}"),
            Some(&user_tok),
            None,
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "expected 400 Bad Request for segment {bad_seg:?}"
        );
    }

    // Revoke session
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/assets/{asset}/video/stream/{session_id}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Revoked session is now 404
    let (st, _, _) = send_json(
        &app,
        Method::GET,
        &format!("/assets/{asset}/video/stream/{variant_line}"),
        Some(&user_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // Database backups list + traversal rejection
    let (st, _, body) = send_json(
        &app,
        Method::GET,
        "/admin/database-backups",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(json_val(&body)["backups"].as_array().unwrap().is_empty());

    let (st, _, _) = send_json(
        &app,
        Method::GET,
        "/admin/database-backups/bad..name.sql",
        Some(&admin_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    tdb.cleanup().await;
}

#[test]
fn openapi_document_includes_all_86_ops_routes() {
    let (_router, openapi) = immich_api_ops::router().split_for_parts();
    let paths = &openapi.paths.paths;

    let expected: &[(&str, &[&str])] = &[
        // Workflows (8)
        ("/workflows", &["get", "post"]),
        ("/workflows/triggers", &["get"]),
        ("/workflows/{id}", &["get", "put", "delete"]),
        ("/workflows/{id}/logs", &["get"]),
        ("/workflows/{id}/share", &["get"]),
        // Plugins (6)
        ("/plugins", &["get", "post"]),
        ("/plugins/methods", &["get"]),
        ("/plugins/templates", &["get"]),
        ("/plugins/{id}", &["get", "delete"]),
        // Queues & Legacy Jobs (9)
        ("/queues", &["get"]),
        ("/queues/{name}", &["get", "put"]),
        ("/queues/{name}/jobs", &["get", "delete"]),
        ("/queues/{name}/retry-failed", &["post"]),
        ("/jobs", &["get", "post"]),
        ("/jobs/{name}", &["put"]),
        // Notifications (10)
        ("/notifications", &["get", "put", "delete"]),
        ("/notifications/{id}", &["get", "put", "delete"]),
        ("/admin/notifications", &["post"]),
        ("/admin/notifications/templates/{name}", &["post"]),
        ("/admin/notifications/templates/{name}/preview", &["post"]),
        ("/admin/notifications/test-email", &["post"]),
        // Server (14)
        ("/server/ping", &["get"]),
        ("/server/version", &["get"]),
        ("/server/version-history", &["get"]),
        ("/server/version-check", &["get"]),
        ("/server/about", &["get"]),
        ("/server/features", &["get"]),
        ("/server/config", &["get"]),
        ("/server/media-types", &["get"]),
        ("/server/apk-links", &["get"]),
        ("/server/storage", &["get"]),
        ("/server/statistics", &["get"]),
        ("/server/license", &["get", "put", "delete"]),
        // Config & System Metadata (17)
        ("/public/config", &["get"]),
        ("/public/config/defaults", &["get"]),
        ("/config", &["get"]),
        ("/config/defaults", &["get"]),
        ("/admin/config", &["get", "put"]),
        ("/admin/config/defaults", &["get"]),
        ("/admin/config/storage-template", &["get"]),
        ("/admin/config/storage-template/preview", &["post"]),
        ("/system-config", &["get", "put"]),
        ("/system-config/defaults", &["get"]),
        ("/system-config/storage-template-options", &["get"]),
        ("/system-metadata/admin-onboarding", &["get", "post"]),
        ("/system-metadata/reverse-geocoding-state", &["get"]),
        ("/system-metadata/version-check-state", &["get"]),
        // Database Backups (5)
        ("/admin/database-backups", &["get", "delete"]),
        ("/admin/database-backups/{filename}", &["get"]),
        ("/admin/database-backups/upload", &["post"]),
        ("/admin/database-backups/start-restore", &["post"]),
        // Maintenance & Integrity (9)
        ("/admin/maintenance/status", &["get"]),
        ("/admin/maintenance", &["post"]),
        ("/admin/maintenance/login", &["post"]),
        ("/admin/maintenance/detect-install", &["get"]),
        ("/admin/integrity/summary", &["get"]),
        ("/admin/integrity/report", &["get"]),
        ("/admin/integrity/report/{id}/file", &["get"]),
        ("/admin/integrity/report/{type}/csv", &["get"]),
        ("/admin/integrity/report/{id}", &["delete"]),
        // Sync v2 (4)
        ("/sync/stream", &["post"]),
        ("/sync/ack", &["get", "post", "delete"]),
        // Adaptive HLS (4)
        ("/assets/{id}/video/stream/main.m3u8", &["get"]),
        (
            "/assets/{id}/video/stream/{sessionId}/{variantIndex}/playlist.m3u8",
            &["get"],
        ),
        (
            "/assets/{id}/video/stream/{sessionId}/{variantIndex}/{filename}",
            &["get"],
        ),
        ("/assets/{id}/video/stream/{sessionId}", &["delete"]),
    ];

    let mut total_ops = 0usize;
    for (path, methods) in expected {
        let item = paths
            .get(*path)
            .unwrap_or_else(|| panic!("missing OpenAPI path: {path}"));
        for &m in *methods {
            let present = match m {
                "get" => item.get.is_some(),
                "post" => item.post.is_some(),
                "put" => item.put.is_some(),
                "delete" => item.delete.is_some(),
                _ => false,
            };
            assert!(present, "missing OpenAPI operation: {} {path}", m.to_uppercase());
            total_ops += 1;
        }
    }
    assert_eq!(total_ops, 86);
}
