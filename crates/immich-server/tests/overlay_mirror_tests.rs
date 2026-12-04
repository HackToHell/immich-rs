use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use image::{ImageBuffer, ImageFormat, Rgb};
use immich_api_core::sha256_bytes;
use immich_config::{AppConfig, OverlayConfig};
use immich_core::LegacyAuthBridge;
use immich_server::overlay::LegacyMirror;
use immich_server::workers::WorkerPool;
use immich_server::{build_production_state_with_db, build_router};
use immich_testkit::{StubGeoResolver, StubMlClient, TestDb, DEFAULT_TEST_DB_URL};
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;
use std::io::Cursor;
use std::sync::Arc;
use tower::ServiceExt;
use uuid::Uuid;

fn make_jpeg_bytes() -> Vec<u8> {
    let img: ImageBuffer<Rgb<u8>, Vec<u8>> = ImageBuffer::from_fn(48, 36, |x, y| {
        Rgb([(x * 5) as u8, (y * 6) as u8, 128])
    });
    let mut buf = Cursor::new(Vec::new());
    img.write_to(&mut buf, ImageFormat::Jpeg).expect("encode jpeg");
    buf.into_inner()
}

fn replace_db_name(url: &str, new_db: &str) -> String {
    match url.rfind('/') {
        Some(idx) => format!("{}/{}", &url[..idx], new_db),
        None => format!("{url}/{new_db}"),
    }
}

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    auth_header: Option<(&str, &str)>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut b = Request::builder().method(method).uri(uri);
    if let Some((k, v)) = auth_header {
        b = b.header(k, v);
    }
    let req = if let Some(payload) = body {
        b.header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap()
    } else {
        b.body(Body::empty()).unwrap()
    };
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let raw = to_bytes(resp.into_body(), 10 * 1024 * 1024).await.unwrap();
    let val = if raw.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&raw)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&raw).into()))
    };
    (status, val)
}

#[tokio::test]
async fn test_strangler_fig_overlay_ro_mirror_and_zero_lag_auth_asset_bridge() {
    let target_db = TestDb::new().await;
    let base_url = std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| DEFAULT_TEST_DB_URL.to_string());
    let admin_url = replace_db_name(&base_url, "postgres");
    let legacy_db_name = format!("immich_legacy_sim_{}", Uuid::now_v7().simple());

    // Create a simulated legacy Immich PostgreSQL database with exact upstream camelCase tables
    let admin_pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&admin_url)
        .await
        .expect("connect admin pg");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {legacy_db_name}")))
        .execute(&admin_pool)
        .await
        .expect("create legacy sim db");

    let legacy_url = replace_db_name(&base_url, &legacy_db_name);
    let legacy_rw_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&legacy_url)
        .await
        .expect("connect legacy sim db");

    // Seed exact upstream Immich v3.4 table DDL
    for ddl in [
        r#"CREATE TABLE "user" (
            id UUID PRIMARY KEY,
            email TEXT NOT NULL UNIQUE,
            name TEXT NOT NULL DEFAULT '',
            "isAdmin" BOOLEAN NOT NULL DEFAULT false,
            "shouldChangePassword" BOOLEAN NOT NULL DEFAULT false,
            "avatarColor" TEXT NULL,
            "storageLabel" TEXT NULL,
            "quotaSizeInBytes" BIGINT NULL,
            "quotaUsageInBytes" BIGINT NOT NULL DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active',
            "deletedAt" TIMESTAMPTZ NULL,
            "createdAt" TIMESTAMPTZ NOT NULL DEFAULT now()
        )"#,
        r#"CREATE TABLE "session" (
            id UUID PRIMARY KEY,
            "userId" UUID NOT NULL REFERENCES "user"(id) ON DELETE CASCADE,
            token BYTEA NOT NULL,
            "deviceType" TEXT NOT NULL DEFAULT 'Web',
            "deviceOS" TEXT NOT NULL DEFAULT 'macOS',
            "appVersion" TEXT NULL,
            "expiresAt" TIMESTAMPTZ NULL,
            "pinExpiresAt" TIMESTAMPTZ NULL,
            "createdAt" TIMESTAMPTZ NOT NULL DEFAULT now()
        )"#,
        r#"CREATE TABLE "api_key" (
            id UUID PRIMARY KEY,
            "userId" UUID NOT NULL REFERENCES "user"(id) ON DELETE CASCADE,
            name TEXT NOT NULL,
            key BYTEA NOT NULL,
            permissions TEXT[] NOT NULL,
            "createdAt" TIMESTAMPTZ NOT NULL DEFAULT now()
        )"#,
        r#"CREATE TABLE asset (
            id UUID PRIMARY KEY,
            "ownerId" UUID NOT NULL REFERENCES "user"(id) ON DELETE CASCADE,
            type TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'active',
            visibility TEXT NOT NULL DEFAULT 'timeline',
            "originalPath" TEXT NOT NULL,
            "originalFileName" TEXT NOT NULL,
            checksum BYTEA NOT NULL,
            "isFavorite" BOOLEAN NOT NULL DEFAULT false,
            "isOffline" BOOLEAN NOT NULL DEFAULT false,
            width INTEGER NULL,
            height INTEGER NULL,
            duration INTEGER NULL,
            "fileCreatedAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
            "fileModifiedAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
            "localDateTime" TIMESTAMPTZ NOT NULL DEFAULT now(),
            "createdAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
            "updatedAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
            "deletedAt" TIMESTAMPTZ NULL
        )"#,
        r#"CREATE TABLE asset_exif (
            "assetId" UUID PRIMARY KEY REFERENCES asset(id) ON DELETE CASCADE,
            make TEXT NULL,
            model TEXT NULL,
            "lensModel" TEXT NULL,
            "fileSizeInByte" BIGINT NULL,
            orientation TEXT NULL,
            "dateTimeOriginal" TIMESTAMPTZ NULL,
            latitude DOUBLE PRECISION NULL,
            longitude DOUBLE PRECISION NULL,
            city TEXT NULL,
            state TEXT NULL,
            country TEXT NULL,
            description TEXT NULL,
            rating INTEGER NULL
        )"#,
        r#"CREATE TABLE album (
            id UUID PRIMARY KEY,
            "albumName" TEXT NOT NULL,
            description TEXT NULL,
            "albumThumbnailAssetId" UUID NULL,
            "isActivityEnabled" BOOLEAN NOT NULL DEFAULT true,
            "order" TEXT NOT NULL DEFAULT 'desc',
            "createdAt" TIMESTAMPTZ NOT NULL DEFAULT now(),
            "deletedAt" TIMESTAMPTZ NULL
        )"#,
        r#"CREATE TABLE album_asset (
            "albumId" UUID NOT NULL REFERENCES album(id) ON DELETE CASCADE,
            "assetId" UUID NOT NULL REFERENCES asset(id) ON DELETE CASCADE,
            PRIMARY KEY ("albumId", "assetId")
        )"#,
        r#"CREATE TABLE album_user (
            "albumId" UUID NOT NULL REFERENCES album(id) ON DELETE CASCADE,
            "userId" UUID NOT NULL REFERENCES "user"(id) ON DELETE CASCADE,
            role TEXT NOT NULL,
            PRIMARY KEY ("albumId", "userId")
        )"#,
    ] {
        sqlx::query(ddl).execute(&legacy_rw_pool).await.expect("create legacy table");
    }

    // Prepare simulated legacy RO storage directory and separate writable immich-rs storage directory
    let tmp_root = std::env::temp_dir().join(format!("immich-overlay-test-{}", Uuid::now_v7()));
    let legacy_ro_mount = tmp_root.join("legacy-ro");
    let rs_writable = tmp_root.join("rs-data");
    std::fs::create_dir_all(legacy_ro_mount.join("upload/alice")).unwrap();
    std::fs::create_dir_all(&rs_writable).unwrap();

    let jpeg1 = make_jpeg_bytes();
    let jpeg2 = {
        let mut b = make_jpeg_bytes();
        b.extend_from_slice(b"extra-second-photo");
        b
    };
    std::fs::write(legacy_ro_mount.join("upload/alice/old_photo.jpg"), &jpeg1).unwrap();
    std::fs::write(legacy_ro_mount.join("upload/alice/brand_new.jpg"), &jpeg2).unwrap();

    // Seed legacy Alice, Bob, initial session, initial asset, and initial legacy album
    let alice_id = Uuid::now_v7();
    let bob_id = Uuid::now_v7();
    let sess1_id = Uuid::now_v7();
    let raw_token1 = "legacy_session_token_alpha_123456";
    let token1_hash = sha256_bytes(raw_token1.as_bytes());
    let old_asset_id = Uuid::now_v7();
    let legacy_album_id = Uuid::now_v7();

    sqlx::query(r#"INSERT INTO "user" (id, email, name, "isAdmin") VALUES ($1, 'alice@old.local', 'Alice', true), ($2, 'bob@old.local', 'Bob', false)"#)
        .bind(alice_id)
        .bind(bob_id)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();
    sqlx::query(r#"INSERT INTO "session" (id, "userId", token) VALUES ($1, $2, $3)"#)
        .bind(sess1_id)
        .bind(alice_id)
        .bind(&token1_hash)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();
    sqlx::query(
        r#"INSERT INTO asset (id, "ownerId", type, "originalPath", "originalFileName", checksum, width, height)
           VALUES ($1, $2, 'IMAGE', '/data/upload/alice/old_photo.jpg', 'old_photo.jpg', $3, 48, 36)"#,
    )
    .bind(old_asset_id)
    .bind(alice_id)
    .bind(sha256_bytes(&jpeg1)[..20].to_vec())
    .execute(&legacy_rw_pool)
    .await
    .unwrap();
    sqlx::query(r#"INSERT INTO asset_exif ("assetId", make, model, "fileSizeInByte", city, country) VALUES ($1, 'Nikon', 'Z8', $2, 'Oslo', 'Norway')"#)
        .bind(old_asset_id)
        .bind(jpeg1.len() as i64)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();
    sqlx::query(r#"INSERT INTO album (id, "albumName", description) VALUES ($1, 'Legacy Holiday', 'Imported from old Immich')"#)
        .bind(legacy_album_id)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();
    sqlx::query(r#"INSERT INTO album_user ("albumId", "userId", role) VALUES ($1, $2, 'owner'), ($1, $3, 'viewer')"#)
        .bind(legacy_album_id)
        .bind(alice_id)
        .bind(bob_id)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();
    sqlx::query(r#"INSERT INTO album_asset ("albumId", "assetId") VALUES ($1, $2)"#)
        .bind(legacy_album_id)
        .bind(old_asset_id)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();

    // Wire immich-rs in overlay mode with LegacyMirror + LegacyAuthBridge
    let overlay_cfg = OverlayConfig {
        legacy_database_url: Some(legacy_url.clone()),
        legacy_ro_mount: legacy_ro_mount.clone(),
        legacy_media_prefix: "/data".to_string(),
        poll_interval_secs: 2,
        readonly_legacy_storage: true,
        import_legacy_albums: true,
    };
    let app_cfg = AppConfig {
        media_location: rs_writable.clone(),
        overlay: overlay_cfg.clone(),
        ..Default::default()
    };

    let (mut state, sio) = build_production_state_with_db(app_cfg.clone(), target_db.db.clone())
        .await
        .expect("build state");
    state.ml = Arc::new(StubMlClient);
    state.geo = Arc::new(StubGeoResolver);

    let mirror = LegacyMirror::connect(
        target_db.db.clone(),
        state.jobs.clone(),
        overlay_cfg,
        &app_cfg.timeouts,
    )
    .await
    .expect("connect RO legacy mirror");
    let bridge: Arc<dyn LegacyAuthBridge> = Arc::new(mirror.clone());
    state.legacy_bridge = Some(bridge);

    let worker = WorkerPool::new(state.clone(), "overlay-worker");
    let (app, _openapi) = build_router(state.clone(), Some(sio));

    // 1. /healthz reports overlay mode + readonlyLegacyStorage=true
    let (st, health) = send_json(&app, Method::GET, "/healthz", None, None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(health["mode"], "overlay");
    assert_eq!(health["readonlyLegacyStorage"], true);

    // 2. Initial read-only mirror sync pulls users, sessions, assets, exif, and seeds legacy albums
    let stats = mirror.sync_once().await.expect("initial sync_once");
    assert_eq!(stats.users_synced, 2);
    assert_eq!(stats.sessions_synced, 1);
    assert_eq!(stats.assets_synced, 1);
    assert_eq!(stats.assets_newly_enqueued, 1);
    assert_eq!(stats.albums_seeded, 1);

    // Worker generates thumbnails into rs_writable while reading legacy_ro_mount strictly RO
    let ran = worker.process_once(10).await.expect("worker run");
    assert!(ran >= 3);

    // Alice authenticates to immich-rs using her LEGACY session token & reads legacy album + RO original!
    let auth_alice = ("authorization", "Bearer legacy_session_token_alpha_123456");
    let (st, me) = send_json(&app, Method::GET, "/api/users/me", Some(auth_alice), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(me["id"], alice_id.to_string());

    let (st, albums) = send_json(&app, Method::GET, "/api/albums", Some(auth_alice), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(albums.as_array().unwrap().iter().any(|a| a["id"] == legacy_album_id.to_string()));

    let orig_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/api/assets/{old_asset_id}/original"))
        .header("authorization", "Bearer legacy_session_token_alpha_123456")
        .body(Body::empty())
        .unwrap();
    let orig_resp = app.clone().oneshot(orig_req).await.unwrap();
    assert_eq!(orig_resp.status(), StatusCode::OK);
    let orig_bytes = to_bytes(orig_resp.into_body(), 1024 * 1024).await.unwrap();
    assert_eq!(orig_bytes.as_ref(), jpeg1.as_slice());

    // 3. ZERO-LAG READ-THROUGH TEST:
    // Bob logs in on LEGACY Immich AND Alice uploads brand_new.jpg on LEGACY Immich (NO sync_once called!)
    let bob_sess_id = Uuid::now_v7();
    let bob_raw_token = "brand_new_legacy_bob_token_999";
    sqlx::query(r#"INSERT INTO "session" (id, "userId", token) VALUES ($1, $2, $3)"#)
        .bind(bob_sess_id)
        .bind(bob_id)
        .bind(sha256_bytes(bob_raw_token.as_bytes()))
        .execute(&legacy_rw_pool)
        .await
        .unwrap();

    let new_asset_id = Uuid::now_v7();
    sqlx::query(
        r#"INSERT INTO asset (id, "ownerId", type, "originalPath", "originalFileName", checksum, width, height)
           VALUES ($1, $2, 'IMAGE', '/data/upload/alice/brand_new.jpg', 'brand_new.jpg', $3, 48, 36)"#,
    )
    .bind(new_asset_id)
    .bind(alice_id)
    .bind(sha256_bytes(&jpeg2)[..20].to_vec())
    .execute(&legacy_rw_pool)
    .await
    .unwrap();

    // Bob's brand-new legacy session authenticates INSTANTLY on immich-rs without waiting for poll!
    let auth_bob = ("authorization", "Bearer brand_new_legacy_bob_token_999");
    let (st, bob_me) = send_json(&app, Method::GET, "/api/users/me", Some(auth_bob), None).await;
    assert_eq!(st, StatusCode::OK, "LegacyAuthBridge must authenticate Bob's new session immediately: {bob_me}");
    assert_eq!(bob_me["id"], bob_id.to_string());

    // Alice fetches brand_new.jpg on immich-rs IMMEDIATELY via on-demand read-through!
    let (st, new_asset) = send_json(
        &app,
        Method::GET,
        &format!("/api/assets/{new_asset_id}"),
        Some(auth_alice),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "on-demand asset bridge must mirror brand_new.jpg immediately: {new_asset}");
    assert_eq!(new_asset["originalFileName"], "brand_new.jpg");

    // 4. Create 2027 User Group + New Album on immich-rs using the legacy-uploaded photos and share with Bob!
    let (st, grp) = send_json(
        &app,
        Method::POST,
        "/api/user-groups",
        Some(auth_alice),
        Some(json!({ "name": "Overlay Family" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let grp_id = grp["id"].as_str().unwrap();

    let (st, _) = send_json(
        &app,
        Method::POST,
        &format!("/api/user-groups/{grp_id}/members"),
        Some(auth_alice),
        Some(json!({ "userIds": [bob_id] })),
    )
    .await;
    assert!(st.is_success());

    let (st, rs_album) = send_json(
        &app,
        Method::POST,
        "/api/albums",
        Some(auth_alice),
        Some(json!({ "albumName": "New 2027 Rust Album", "assetIds": [old_asset_id, new_asset_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let rs_album_id = rs_album["id"].as_str().unwrap();

    let (st, _) = send_json(
        &app,
        Method::PUT,
        &format!("/api/albums/{rs_album_id}/groups"),
        Some(auth_alice),
        Some(json!({ "groups": [{ "groupId": grp_id, "role": "viewer" }] })),
    )
    .await;
    assert!(st.is_success());

    // Bob immediately sees the new 2027 album shared via User Group!
    let (st, bob_albums) = send_json(&app, Method::GET, "/api/albums", Some(auth_bob), None).await;
    assert_eq!(st, StatusCode::OK);
    assert!(bob_albums.as_array().unwrap().iter().any(|a| a["id"] == rs_album_id));

    // 5. Logout pruning: Bob logs out on LEGACY Immich -> sync_once prunes Bob's session on immich-rs -> 401!
    sqlx::query(r#"DELETE FROM "session" WHERE id = $1"#)
        .bind(bob_sess_id)
        .execute(&legacy_rw_pool)
        .await
        .unwrap();
    let st2 = mirror.sync_once().await.expect("second sync_once");
    assert_eq!(st2.sessions_pruned, 1);

    let (st, _) = send_json(&app, Method::GET, "/api/users/me", Some(auth_bob), None).await;
    assert_eq!(st, StatusCode::UNAUTHORIZED, "revoked legacy session must be rejected after mirror sync");

    // Cleanup temp dirs and simulated legacy DB
    legacy_rw_pool.close().await;
    let _ = sqlx::query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
    )
    .bind(&legacy_db_name)
    .execute(&admin_pool)
    .await;
    let _ = sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE IF EXISTS {legacy_db_name}")))
        .execute(&admin_pool)
        .await;
    admin_pool.close().await;
    let _ = std::fs::remove_dir_all(&tmp_root);
    target_db.cleanup().await;
}
