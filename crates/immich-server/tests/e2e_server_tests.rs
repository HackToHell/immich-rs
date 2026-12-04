use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use image::{ImageBuffer, ImageFormat, Rgb};
use immich_config::AppConfig;
use immich_core::DEFAULT_CLIP_SPACE_ID;
use immich_server::workers::WorkerPool;
use immich_server::{build_openapi, build_production_state_with_db, build_router};
use immich_testkit::{StubGeoResolver, StubMlClient, TestDb};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::io::Cursor;
use std::sync::Arc;
use tower::ServiceExt;

#[derive(Debug, Deserialize)]
struct UpstreamRoute {
    tag: String,
    method: String,
    path: String,
    #[serde(rename = "operationId")]
    operation_id: String,
}

fn normalize_path(path: &str) -> String {
    // Normalize parameter names (`{userId}` vs `{id}`) to positional `{}` so structural path parity matches cleanly
    let mut out = String::with_capacity(path.len());
    let mut in_brace = false;
    for ch in path.chars() {
        if ch == '{' {
            in_brace = true;
            out.push_str("{}");
        } else if ch == '}' {
            in_brace = false;
        } else if !in_brace {
            out.push(ch);
        }
    }
    out
}

#[test]
fn test_openapi_287_upstream_v3_4_2_and_2027_roadmap_parity() {
    let fixture_path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../tests/fixtures/upstream-routes-v3.4.2.json"
    );
    let raw = std::fs::read_to_string(fixture_path).expect("read upstream routes fixture");
    let upstream: Vec<UpstreamRoute> = serde_json::from_str(&raw).expect("parse upstream routes");
    assert_eq!(upstream.len(), 287, "fixture must contain exact 287 upstream v3.4.2 operations");

    let spec = build_openapi();
    let mut actual_exact: BTreeSet<(String, String)> = BTreeSet::new();
    let mut actual_norm: BTreeSet<(String, String)> = BTreeSet::new();

    for (path, item) in &spec.paths.paths {
        for (method, op_opt) in [
            ("GET", &item.get),
            ("POST", &item.post),
            ("PUT", &item.put),
            ("PATCH", &item.patch),
            ("DELETE", &item.delete),
            ("HEAD", &item.head),
        ] {
            if op_opt.is_some() {
                actual_exact.insert((method.to_string(), path.clone()));
                actual_norm.insert((method.to_string(), normalize_path(path)));
            }
        }
    }

    let mut missing = Vec::new();
    for u in &upstream {
        let key_norm = (u.method.clone(), normalize_path(&u.path));
        if !actual_norm.contains(&key_norm) {
            missing.push(format!("{} {} ({} / {})", u.method, u.path, u.tag, u.operation_id));
        }
    }

    assert!(
        missing.is_empty(),
        "Missing {} upstream Immich v3.4.2 operations:\n{}",
        missing.len(),
        missing.join("\n")
    );

    // Verify all 2027 Roadmap native endpoints are registered (and iCloud is NOT!)
    let required_2027 = [
        ("POST", "/user-groups"),
        ("POST", "/sharing/grants"),
        ("POST", "/smart-albums"),
        ("POST", "/smart-albums/{}/materialize"),
        ("POST", "/uploads"),
        ("PATCH", "/uploads/{}"),
        ("POST", "/uploads/{}/complete"),
        ("PUT", "/stacks/auto-rules"),
        ("POST", "/stacks/auto-run"),
        ("GET", "/geo/v2/reverse"),
        ("GET", "/geo/v2/clusters"),
        ("GET", "/memories/smart"),
        ("POST", "/memories/smart/generate"),
        ("POST", "/ai/spaces"),
        ("POST", "/people/merges/{}/undo"),
    ];
    for (m, p) in required_2027 {
        assert!(
            actual_norm.contains(&(m.to_string(), p.to_string())),
            "Missing 2027 roadmap route: {m} {p}"
        );
    }

    // Confirm iCloud import is explicitly absent (descoped per user instruction)
    for (_, path) in &actual_exact {
        assert!(
            !path.to_ascii_lowercase().contains("icloud"),
            "iCloud route should be descoped, found: {path}"
        );
    }

    assert!(
        actual_exact.len() >= 330,
        "Expected >= 330 total operations (287 upstream + 2027 roadmap), got {}",
        actual_exact.len()
    );
}

fn make_test_jpeg() -> Vec<u8> {
    let img: ImageBuffer<Rgb<u8>, Vec<u8>> = ImageBuffer::from_fn(64, 48, |x, y| {
        Rgb([(x * 4) as u8, (y * 5) as u8, ((x + y) * 2) as u8])
    });
    let mut buf = Cursor::new(Vec::new());
    img.write_to(&mut buf, ImageFormat::Jpeg).expect("encode jpeg");
    buf.into_inner()
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {t}"));
    }
    let req = if let Some(b) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(b.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 10 * 1024 * 1024).await.unwrap();
    let val = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()))
    };
    (status, val)
}

#[tokio::test]
async fn test_full_wired_production_server_end_to_end_lifecycle() {
    let tdb = TestDb::new().await;
    let tmp_media = std::env::temp_dir().join(format!("immich-rs-e2e-{}", uuid::Uuid::now_v7()));
    let cfg = AppConfig {
        media_location: tmp_media.clone(),
        ..Default::default()
    };

    let (mut state, sio_layer) = build_production_state_with_db(cfg, tdb.db.clone())
        .await
        .expect("build production state");
    // Swap deterministic ML/Geo stubs so e2e test needs no external Python ML container
    state.ml = Arc::new(StubMlClient);
    state.geo = Arc::new(StubGeoResolver);

    let worker = WorkerPool::new(state.clone(), "e2e-worker");
    let (app, _openapi) = build_router(state.clone(), Some(sio_layer));

    // 1. Health & Server Ping + OpenAPI JSON
    let (st, ping) = send_json(&app, Method::GET, "/api/server/ping", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ping["res"], "pong");

    let (st, spec_json) = send_json(&app, Method::GET, "/api/openapi.json", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(spec_json["paths"].as_object().unwrap().len() >= 180);

    // 2. Admin Sign-Up & Login
    let (st, _admin) = send_json(
        &app,
        Method::POST,
        "/api/auth/admin-sign-up",
        None,
        Some(json!({
            "email": "admin@immich2027.local",
            "password": "SuperSecretPassword!2027",
            "name": "Admin User"
        })),
    )
    .await;
    assert!(st == StatusCode::CREATED || st == StatusCode::OK, "admin sign-up failed: {st}");

    let (st, login) = send_json(
        &app,
        Method::POST,
        "/api/auth/login",
        None,
        Some(json!({
            "email": "admin@immich2027.local",
            "password": "SuperSecretPassword!2027"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let admin_token = login["accessToken"].as_str().expect("accessToken").to_string();

    // 3. Create second user + User Group + Shared Album via User Group
    let (st, bob) = send_json(
        &app,
        Method::POST,
        "/api/admin/users",
        Some(&admin_token),
        Some(json!({
            "email": "bob@immich2027.local",
            "password": "BobPassword!2027",
            "name": "Bob"
        })),
    )
    .await;
    assert!(st == StatusCode::CREATED || st == StatusCode::OK, "create bob failed: {st} {bob}");
    let bob_id = bob["id"].as_str().expect("bob id").to_string();

    let (st, bob_login) = send_json(
        &app,
        Method::POST,
        "/api/auth/login",
        None,
        Some(json!({
            "email": "bob@immich2027.local",
            "password": "BobPassword!2027"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let bob_token = bob_login["accessToken"].as_str().expect("bob token").to_string();

    let (st, group) = send_json(
        &app,
        Method::POST,
        "/api/user-groups",
        Some(&admin_token),
        Some(json!({ "name": "Family 2027", "description": "Core family group" })),
    )
    .await;
    assert!(st == StatusCode::CREATED || st == StatusCode::OK, "create group: {st} {group}");
    let group_id = group["id"].as_str().expect("group id").to_string();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/user-groups/{group_id}/members"),
        Some(&admin_token),
        Some(json!({ "userIds": [bob_id] })),
    )
    .await;
    assert!(st.is_success(), "add group member failed: {st}");

    // 4. Multipart Upload a Real JPEG Asset
    let jpeg = make_test_jpeg();
    let boundary = "----ImmichE2EBoundary";
    let mut mp_body = Vec::new();
    for (name, val) in [
        ("deviceAssetId", "dev-e2e-1"),
        ("deviceId", "iphone-2027"),
        ("fileCreatedAt", "2026-12-01T12:00:00Z"),
        ("fileModifiedAt", "2026-12-01T12:00:00Z"),
    ] {
        mp_body.extend_from_slice(
            format!("--{boundary}\r\nContent-Disposition: form-data; name=\"{name}\"\r\n\r\n{val}\r\n")
                .as_bytes(),
        );
    }
    mp_body.extend_from_slice(
        format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"assetData\"; filename=\"sunset_oslo.jpg\"\r\nContent-Type: image/jpeg\r\n\r\n"
        )
        .as_bytes(),
    );
    mp_body.extend_from_slice(&jpeg);
    mp_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/assets")
        .header(header::AUTHORIZATION, format!("Bearer {admin_token}"))
        .header(
            header::CONTENT_TYPE,
            format!("multipart/form-data; boundary={boundary}"),
        )
        .body(Body::from(mp_body))
        .unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    assert!(resp.status().is_success(), "multipart upload failed: {}", resp.status());
    let up_bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let uploaded: Value = serde_json::from_slice(&up_bytes).unwrap();
    let asset_id = uploaded["id"].as_str().expect("uploaded asset id").to_string();

    // 5. Run real background WorkerPool to generate thumbnails, thumbhash, phash, CLIP embedding & faces!
    let processed = worker.process_once(10).await.expect("worker process_once");
    assert!(processed >= 3, "worker should process enqueued thumbnail/metadata/ai jobs, got {processed}");

    // Verify thumbnail & CLIP embedding were persisted by real worker!
    let (st, asset_info) = send_json(&app, Method::GET, &format!("/api/assets/{asset_id}"), Some(&admin_token), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(asset_info["width"], 64);
    assert_eq!(asset_info["height"], 48);
    assert!(asset_info["thumbhash"].as_str().is_some());

    let emb_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM asset_embeddings WHERE asset_id = $1 AND embedding_space_id = $2",
    )
    .bind(uuid::Uuid::parse_str(&asset_id).unwrap())
    .bind(DEFAULT_CLIP_SPACE_ID.into_inner())
    .fetch_one(state.db.pool())
    .await
    .unwrap();
    assert_eq!(emb_count, 1, "worker must persist CLIP halfvec embedding into partitioned space");

    // 6. Search v2 & Hybrid Smart Search
    let (st, search_res) = send_json(
        &app,
        Method::POST,
        "/api/search/metadata",
        Some(&admin_token),
        Some(json!({
            "filter": { "originalFileName": { "like": "sunset_oslo" } },
            "size": 20
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(search_res["assets"]["items"].as_array().unwrap().len(), 1);

    let (st, smart_res) = send_json(
        &app,
        Method::POST,
        "/api/search/smart",
        Some(&admin_token),
        Some(json!({ "query": "sunset in oslo", "size": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!smart_res["assets"]["items"].as_array().unwrap().is_empty());

    // 7. Create Album, add asset, share via User Group -> Bob sees it via v_album_users!
    let (st, album) = send_json(
        &app,
        Method::POST,
        "/api/albums",
        Some(&admin_token),
        Some(json!({ "albumName": "Oslo 2027", "assetIds": [asset_id] })),
    )
    .await;
    assert!(st.is_success(), "create album: {st} {album}");
    let album_id = album["id"].as_str().unwrap().to_string();

    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/albums/{album_id}/groups"),
        Some(&admin_token),
        Some(json!({ "groups": [{ "groupId": group_id, "role": "viewer" }] })),
    )
    .await;
    assert!(st.is_success(), "share album with group failed: {st}");

    let (st, bob_albums) = send_json(&app, Method::GET, "/api/albums", Some(&bob_token), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        bob_albums.as_array().unwrap().iter().any(|a| a["id"] == album_id),
        "Bob must see album shared via User Group"
    );

    // 8. PIN Setup -> Unlock -> Lock Asset -> Verify Bob & Un-elevated Sync v2 CANNOT see it!
    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/auth/pin-code",
        Some(&admin_token),
        Some(json!({ "pinCode": "123456" })),
    )
    .await;
    assert!(st.is_success(), "pin setup failed: {st}");

    let (st, _) = send_json(
        &app,
        Method::POST,
        "/api/auth/session/unlock",
        Some(&admin_token),
        Some(json!({ "pinCode": "123456" })),
    )
    .await;
    assert!(st.is_success(), "pin unlock failed: {st}");

    let (st, _) = send_json(
        &app,
        Method::PUT,
        "/api/assets",
        Some(&admin_token),
        Some(json!({ "ids": [asset_id], "visibility": "locked" })),
    )
    .await;
    assert!(st.is_success(), "lock asset failed: {st}");

    // Relock admin session and verify locked asset does not surface in Search v2 OR Bob's Sync v2 stream
    let (st, _) = send_json(&app, Method::POST, "/api/auth/session/lock", Some(&admin_token), None).await;
    assert!(st.is_success());

    let (st, after_lock) = send_json(
        &app,
        Method::POST,
        "/api/search/metadata",
        Some(&admin_token),
        Some(json!({ "filter": {}, "size": 50 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        after_lock["assets"]["items"].as_array().unwrap().is_empty(),
        "locked asset must never leak into un-elevated search"
    );

    let req = Request::builder()
        .method(Method::POST)
        .uri("/api/sync/stream")
        .header(header::AUTHORIZATION, format!("Bearer {bob_token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({ "types": ["AlbumsV2", "AlbumAssetsV2", "AssetsV2"] }).to_string()))
        .unwrap();
    let sync_resp = app.clone().oneshot(req).await.unwrap();
    assert_eq!(sync_resp.status(), StatusCode::OK);
    let sync_text = String::from_utf8(to_bytes(sync_resp.into_body(), 1024 * 1024).await.unwrap().to_vec()).unwrap();
    assert!(!sync_text.contains(&asset_id), "locked asset must never leak into Bob's Sync v2 NDJSON stream");

    let _ = std::fs::remove_dir_all(&tmp_media);
    tdb.cleanup().await;
}
