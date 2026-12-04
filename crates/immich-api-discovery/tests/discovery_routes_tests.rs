use axum::body::{to_bytes, Body};
use axum::http::{Method, Request, StatusCode};
use axum::Router;
use chrono::{Duration, TimeZone, Utc};
use immich_ai::{
    DuplicateDetectionOptions, DuplicateDetectionService, EmbeddingAndHybridSearchService,
    EmbeddingModality,
};
use immich_api_core::HEADER_SESSION_TOKEN;
use immich_core::{AiModelId, AssetVisibility, DEFAULT_CLIP_SPACE_ID};
use immich_geo::GeoDatasetImporter;
use immich_testkit::{
    create_album, create_asset, create_cluster_group, create_session_token, create_user,
    make_test_state, StubMlClient, TestDb,
};
use serde_json::{json, Value};
use std::io::Cursor;
use tokio::io::BufReader;
use tower::ServiceExt;
use utoipa::openapi::path::PathItem;
use uuid::Uuid;

fn test_app(state: immich_api_core::AppState) -> Router {
    let (router, _openapi) = immich_api_discovery::router().split_for_parts();
    router.with_state(state)
}

async fn send_json(
    app: Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header(HEADER_SESSION_TOKEN, t);
    }
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    let req = if let Some(b) = body {
        builder = builder.header("content-type", "application/json");
        builder.body(Body::from(b.to_string())).unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };

    let resp = app.oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 10 * 1024 * 1024).await.unwrap();
    let val = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (status, val)
}

#[tokio::test]
async fn test_openapi_includes_all_42_discovery_operations() {
    let (_router, openapi) = immich_api_discovery::router().split_for_parts();

    let expected: &[(&str, &str)] = &[
        // Search (10)
        ("post", "/search/metadata"),
        ("post", "/search/smart"),
        ("post", "/search/statistics"),
        ("post", "/search/random"),
        ("post", "/search/large-assets"),
        ("get", "/search/explore"),
        ("get", "/search/person"),
        ("get", "/search/places"),
        ("get", "/search/cities"),
        ("get", "/search/suggestions"),
        // Map & Geo v2 (5)
        ("get", "/map/markers"),
        ("get", "/map/reverse-geocode"),
        ("get", "/geo/v2/reverse"),
        ("get", "/geo/v2/clusters"),
        ("get", "/geo/v2/datasets"),
        // Memories & Smart Memories (10)
        ("get", "/memories"),
        ("post", "/memories"),
        ("get", "/memories/statistics"),
        ("get", "/memories/smart"),
        ("post", "/memories/smart/generate"),
        ("get", "/memories/{id}"),
        ("put", "/memories/{id}"),
        ("delete", "/memories/{id}"),
        ("put", "/memories/{id}/assets"),
        ("delete", "/memories/{id}/assets"),
        // Duplicates (4)
        ("get", "/duplicates"),
        ("delete", "/duplicates"),
        ("delete", "/duplicates/{id}"),
        ("post", "/duplicates/resolve"),
        // External Libraries (8)
        ("get", "/libraries"),
        ("post", "/libraries"),
        ("get", "/libraries/{id}"),
        ("put", "/libraries/{id}"),
        ("delete", "/libraries/{id}"),
        ("get", "/libraries/{id}/statistics"),
        ("post", "/libraries/{id}/scan"),
        ("post", "/libraries/{id}/validate"),
        // 2027 AI Registry (5)
        ("get", "/ai/spaces"),
        ("post", "/ai/spaces"),
        ("post", "/ai/spaces/{id}/activate"),
        ("get", "/ai/models"),
        ("put", "/ai/models"),
    ];

    fn count_ops(item: &PathItem) -> usize {
        [
            item.get.is_some(),
            item.put.is_some(),
            item.post.is_some(),
            item.delete.is_some(),
            item.options.is_some(),
            item.head.is_some(),
            item.patch.is_some(),
            item.trace.is_some(),
        ]
        .into_iter()
        .filter(|&b| b)
        .count()
    }

    assert_eq!(expected.len(), 42);
    let op_count: usize = openapi.paths.paths.values().map(count_ops).sum();
    assert_eq!(op_count, 42, "expected exactly 42 OpenAPI operations");

    for &(method, path) in expected {
        let item = openapi
            .paths
            .paths
            .get(path)
            .unwrap_or_else(|| panic!("missing OpenAPI path {path}"));
        let has = match method {
            "get" => item.get.is_some(),
            "post" => item.post.is_some(),
            "put" => item.put.is_some(),
            "delete" => item.delete.is_some(),
            _ => false,
        };
        assert!(has, "missing OpenAPI operation {method} {path}");
    }
}

#[tokio::test]
async fn test_search_metadata_v2_flat_exclusivity_probing_and_discovery_endpoints() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = test_app(state.clone());
    let now = state.now();

    let cg = create_cluster_group(&tdb.db, Some("CG")).await;
    let alice = create_user(&tdb.db, "alice_s@test.local", "pw", false, Some(cg)).await;
    let bob = create_user(&tdb.db, "bob_s@test.local", "pw", false, None).await;
    let (_, alice_tok) = create_session_token(&tdb.db, alice.id, None).await;
    let (_, alice_pin_tok) =
        create_session_token(&tdb.db, alice.id, Some(now + Duration::minutes(15))).await;

    let a1 = create_asset(&tdb.db, alice.id, "oslo_fav.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, alice.id, "bergen_normal.jpg", AssetVisibility::Timeline).await;
    let a_locked = create_asset(&tdb.db, alice.id, "secret.jpg", AssetVisibility::Locked).await;

    sqlx::query("UPDATE assets SET is_favorite = true, file_size_in_bytes = 500000 WHERE id = $1")
        .bind(a1.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE assets SET file_size_in_bytes = 100000 WHERE id = $1")
        .bind(a2.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE asset_exif SET city = 'Oslo', state = 'Oslo', country = 'Norway', make = 'Sony', model = 'A7IV' WHERE asset_id = $1")
        .bind(a1.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE asset_exif SET city = 'Bergen', state = 'Vestland', country = 'Norway', make = 'Fujifilm', model = 'X-T5' WHERE asset_id = $1")
        .bind(a2.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    // Person profile for /search/person
    let pg_id = Uuid::now_v7();
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
        .bind(pg_id)
        .bind(cg.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name) VALUES ($1, $2, $3, 'Sindre Lind')")
        .bind(alice.id.into_inner())
        .bind(pg_id)
        .bind(cg.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    // Bob's private album & tag (must not be probeable by Alice)
    let bob_album = create_album(&tdb.db, bob.id, "Bob Private").await;
    let bob_tag = Uuid::now_v7();
    sqlx::query("INSERT INTO tags (id, user_id, value) VALUES ($1, $2, 'secret-tag')")
        .bind(bob_tag)
        .bind(bob.id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    // 1. Structured Search v2 filter + pagination
    let (st, body) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "filter": {
                "isFavorite": { "eq": true },
                "city": { "eq": "Oslo" }
            },
            "orderBy": { "field": "fileCreatedAt", "direction": "desc" },
            "size": 10
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["assets"]["total"], 1);
    assert_eq!(body["assets"]["items"][0]["id"], a1.to_string());

    // 2. Legacy flat compatibility
    let (st, body) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "city": "Bergen",
            "isFavorite": false,
            "order": "desc",
            "page": 1,
            "size": 10
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["assets"]["total"], 1);
    assert_eq!(body["assets"]["items"][0]["id"], a2.to_string());

    // 3. Mutual exclusivity rejection
    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "filter": { "isFavorite": { "eq": true } },
            "city": "Oslo"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "page": 1,
            "cursor": "off:0"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 4. Unauthorized album/tag probing rejection
    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "filter": { "albumIds": { "any": [bob_album.to_string()] } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "filter": { "tagIds": { "any": [bob_tag.to_string()] } }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // 5. Locked visibility rejected without PIN elevation, allowed with PIN elevation
    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({ "filter": { "visibility": { "eq": "locked" } } })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, body) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_pin_tok),
        &[],
        Some(json!({ "filter": { "visibility": { "eq": "locked" } } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body["assets"]["total"], 1);
    assert_eq!(body["assets"]["items"][0]["id"], a_locked.to_string());

    // 6. Statistics, Random, Large Assets, Explore, Person, Cities, Suggestions
    let (st, body) = send_json(
        app.clone(),
        Method::POST,
        "/search/statistics",
        Some(&alice_tok),
        &[],
        Some(json!({ "country": "Norway" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["total"], 2);

    let (st, body) = send_json(
        app.clone(),
        Method::POST,
        "/search/random",
        Some(&alice_tok),
        &[],
        Some(json!({ "size": 5 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 2);

    let (st, body) = send_json(
        app.clone(),
        Method::POST,
        "/search/large-assets",
        Some(&alice_tok),
        &[],
        Some(json!({ "minFileSize": 200000, "size": 10 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 1);
    assert_eq!(body[0]["id"], a1.to_string());

    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/search/explore",
        Some(&alice_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!body.as_array().unwrap().is_empty());

    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/search/person?name=Sindre",
        Some(&alice_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 1);
    assert_eq!(body[0]["name"], "Sindre Lind");

    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/search/cities",
        Some(&alice_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 2);

    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/search/suggestions?type=camera-make&country=Norway",
        Some(&alice_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body, json!(["Fujifilm", "Sony"]));

    // 7. Pagination cursor & shared-link album confinement on POST /search/metadata
    let (st, page1) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "filter": {},
            "orderBy": { "field": "fileCreatedAt", "direction": "asc" },
            "size": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(page1["assets"]["total"], 2);
    assert_eq!(page1["assets"]["items"].as_array().unwrap().len(), 1);
    let cursor = page1["assets"]["nextCursor"].as_str().unwrap().to_string();

    let (st, page2) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        Some(&alice_tok),
        &[],
        Some(json!({
            "filter": {},
            "orderBy": { "field": "fileCreatedAt", "direction": "asc" },
            "size": 1,
            "cursor": cursor
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(page2["assets"]["items"].as_array().unwrap().len(), 1);
    assert_ne!(page1["assets"]["items"][0]["id"], page2["assets"]["items"][0]["id"]);
    assert!(page2["assets"]["nextCursor"].is_null());

    let shared_album = create_album(&tdb.db, alice.id, "Alice Shared").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(shared_album.into_inner())
        .bind(a1.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    let (_sl_id, sl_key) = immich_testkit::create_album_shared_link(&tdb.db, alice.id, shared_album).await;
    sqlx::query("UPDATE shared_links SET show_exif = false WHERE key = decode($1, 'hex')")
        .bind(&sl_key)
        .execute(tdb.pool())
        .await
        .unwrap();

    // Non-album-confined shared-link search must be forbidden
    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/search/metadata",
        None,
        &[("x-immich-share-key", &sl_key)],
        Some(json!({ "filter": {} })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Album-confined shared-link search succeeds and redacts EXIF when show_exif=false
    let (st, sl_res) = send_json(
        app,
        Method::POST,
        "/search/metadata",
        None,
        &[("x-immich-share-key", &sl_key)],
        Some(json!({ "filter": { "albumIds": { "any": [shared_album.to_string()] } } })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={sl_res}");
    assert_eq!(sl_res["assets"]["total"], 1);
    assert!(sl_res["assets"]["items"][0]["exifInfo"].is_null());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_search_smart_hybrid_rrf_and_locked_exclusion() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = test_app(state.clone());

    let user = create_user(&tdb.db, "smart@test.local", "pw", false, None).await;
    let (_, tok) = create_session_token(&tdb.db, user.id, None).await;

    let a_public = create_asset(&tdb.db, user.id, "alpine_sunset.jpg", AssetVisibility::Timeline).await;
    let a_locked = create_asset(&tdb.db, user.id, "alpine_secret.jpg", AssetVisibility::Locked).await;

    let model_id = AiModelId::from_uuid(Uuid::parse_str("01900000-0000-7000-8000-000000000101").unwrap());
    let hybrid_svc = EmbeddingAndHybridSearchService::new(tdb.db.clone(), state.ml.clone());

    // Store vector generated from "golden alpine sunset" on both public and locked assets
    let query_text = "golden alpine sunset";
    let vec = StubMlClient::deterministic_vec(query_text.as_bytes(), 512);
    hybrid_svc
        .store_asset_embedding(
            a_public,
            DEFAULT_CLIP_SPACE_ID,
            model_id,
            EmbeddingModality::Image,
            0,
            &vec,
        )
        .await
        .unwrap();
    hybrid_svc
        .store_asset_embedding(
            a_locked,
            DEFAULT_CLIP_SPACE_ID,
            model_id,
            EmbeddingModality::Image,
            0,
            &vec,
        )
        .await
        .unwrap();

    // Add VLM caption on both to exercise lexical + RRF fusion
    sqlx::query(
        "INSERT INTO asset_captions (asset_id, ai_model_id, caption, detailed_description, scene_tags)
         VALUES ($1, $3, 'Golden alpine sunset', 'Glowing peaks at dusk', ARRAY['sunset']),
                ($2, $3, 'Golden alpine sunset', 'Locked secret photo', ARRAY['sunset'])",
    )
    .bind(a_public.into_inner())
    .bind(a_locked.into_inner())
    .bind(Uuid::parse_str("01900000-0000-7000-8000-000000000106").unwrap())
    .execute(tdb.pool())
    .await
    .unwrap();

    let (st, body) = send_json(
        app,
        Method::POST,
        "/search/smart",
        Some(&tok),
        &[],
        Some(json!({
            "query": query_text,
            "size": 20
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    let items = body["assets"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "locked asset must never appear in smart search");
    assert_eq!(items[0]["id"], a_public.to_string());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_map_geo_v2_and_places_with_shared_link_redaction() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = test_app(state.clone());

    let user = create_user(&tdb.db, "geo@test.local", "pw", false, None).await;
    let (_, tok) = create_session_token(&tdb.db, user.id, None).await;

    let a1 = create_asset(&tdb.db, user.id, "oslo1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, user.id, "oslo2.jpg", AssetVisibility::Timeline).await;
    let a_locked = create_asset(&tdb.db, user.id, "oslo_locked.jpg", AssetVisibility::Locked).await;

    for aid in [a1, a2, a_locked] {
        sqlx::query(
            "UPDATE asset_exif SET latitude = 59.9139, longitude = 10.7522, city = 'Oslo', country = 'Norway' WHERE asset_id = $1",
        )
        .bind(aid.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    }

    // Import GeoNames sample dataset for /geo/v2/datasets and /search/places
    let tsv = "3143244\tOslo\tOslo\tChristiania\t59.91273\t10.74609\tP\tPPLC\tNO\t\t12\t\t\t\t580000\t\t26\tEurope/Oslo\t2024-01-01\n";
    let importer = GeoDatasetImporter::new(tdb.db.clone());
    importer
        .import_geonames_tsv(BufReader::new(Cursor::new(tsv.as_bytes())), "2026-12")
        .await
        .unwrap();

    // 1. Map markers (excludes locked)
    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/map/markers",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert_eq!(body.as_array().unwrap().len(), 2);

    // 2. Geo v2 clusters
    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/geo/v2/clusters?zoom=6",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    let clusters = body.as_array().unwrap();
    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0]["count"], 2);
    assert!(!clusters[0]["geohash"].as_str().unwrap().is_empty());

    // 3. Reverse geocode (normal user sees POI)
    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/map/reverse-geocode?lat=59.9139&lon=10.7522",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["poiName"], "Oslo Opera House");
    assert_eq!(body["city"], "Oslo");

    // 4. Shared link with show_exif=false redacts POI & street details on /geo/v2/reverse
    let album = create_album(&tdb.db, user.id, "Shared Geo").await;
    let (_sl_id, sl_key) = immich_testkit::create_album_shared_link(&tdb.db, user.id, album).await;
    sqlx::query("UPDATE shared_links SET show_exif = false WHERE key = decode($1, 'hex')")
        .bind(&sl_key)
        .execute(tdb.pool())
        .await
        .unwrap();

    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/geo/v2/reverse?lat=59.9139&lon=10.7522",
        None,
        &[("x-immich-share-key", &sl_key)],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={body}");
    assert!(body["poiName"].is_null(), "POI must be redacted when !show_exif");
    assert!(body["street"].is_null(), "street must be redacted when !show_exif");
    assert_eq!(body["city"], "Oslo");

    // 5. Datasets & Places search
    let (st, body) = send_json(
        app.clone(),
        Method::GET,
        "/geo/v2/datasets",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body.as_array().unwrap().len(), 1);
    assert_eq!(body[0]["name"], "geonames");

    let (st, body) = send_json(
        app,
        Method::GET,
        "/search/places?name=Oslo",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(!body.as_array().unwrap().is_empty());
    assert_eq!(body[0]["name"], "Oslo");

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_memories_legacy_compatibility_and_smart_memories_crud() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = test_app(state.clone());

    let user = create_user(&tdb.db, "mem@test.local", "pw", false, None).await;
    let (_, tok) = create_session_token(&tdb.db, user.id, None).await;

    let a1 = create_asset(&tdb.db, user.id, "m1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, user.id, "m2.jpg", AssetVisibility::Timeline).await;
    let a_locked = create_asset(&tdb.db, user.id, "m_locked.jpg", AssetVisibility::Locked).await;

    // Seed geo-tagged assets away from home so SmartMemoryGenerator produces a `trip` memory
    let trip_base = Utc.with_ymd_and_hms(2025, 7, 10, 12, 0, 0).unwrap();
    for i in 0..4 {
        let aid = create_asset(&tdb.db, user.id, &format!("rome_{i}.jpg"), AssetVisibility::Timeline).await;
        sqlx::query("UPDATE assets SET local_date_time = $2 WHERE id = $1")
            .bind(aid.into_inner())
            .bind(trip_base + Duration::hours(i))
            .execute(tdb.pool())
            .await
            .unwrap();
        sqlx::query("UPDATE asset_exif SET latitude = 41.9028, longitude = 12.4964, city = 'Rome', country = 'Italy' WHERE asset_id = $1")
            .bind(aid.into_inner())
            .execute(tdb.pool())
            .await
            .unwrap();
    }

    // 1. Create a legacy `on_this_day` memory via POST /memories
    let (st, created) = send_json(
        app.clone(),
        Method::POST,
        "/memories",
        Some(&tok),
        &[],
        Some(json!({
            "type": "on_this_day",
            "data": { "year": 2024 },
            "isSaved": false,
            "memoryAt": "2024-12-02T00:00:00Z",
            "assetIds": [a1.to_string()]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "body={created}");
    let legacy_id = created["id"].as_str().unwrap().to_string();

    // 2. Generate 2027 smart memories (`trip`) via POST /memories/smart/generate
    let (st, gen_body) = send_json(
        app.clone(),
        Method::POST,
        "/memories/smart/generate",
        Some(&tok),
        &[],
        Some(json!({
            "enableOnThisDay": false,
            "enableBirthday": false,
            "enableTrips": true,
            "homeLocation": [59.9139, 10.7522],
            "enableEvents": false,
            "enablePeopleTogether": false,
            "enableYearInReview": false,
            "enableSeasonRecap": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={gen_body}");
    let gen_arr = gen_body.as_array().unwrap();
    assert_eq!(gen_arr.len(), 1);
    assert_eq!(gen_arr[0]["memoryType"], "trip");

    // 3. CRITICAL: GET /memories strictly excludes `trip` and returns ONLY `on_this_day`
    let (st, legacy_list) = send_json(
        app.clone(),
        Method::GET,
        "/memories",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let legacy_arr = legacy_list.as_array().unwrap();
    assert_eq!(legacy_arr.len(), 1);
    assert_eq!(legacy_arr[0]["id"], legacy_id);
    assert_eq!(legacy_arr[0]["type"], "on_this_day");

    // 4. GET /memories/smart includes `trip`
    let (st, smart_list) = send_json(
        app.clone(),
        Method::GET,
        "/memories/smart",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let smart_arr = smart_list.as_array().unwrap();
    assert_eq!(smart_arr.len(), 1);
    assert_eq!(smart_arr[0]["type"], "trip");

    // 5. Statistics, Get, Update, Assets add/remove (locked rejected), Delete
    let (st, stats) = send_json(
        app.clone(),
        Method::GET,
        "/memories/statistics",
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(stats["total"], 1);

    let (st, updated) = send_json(
        app.clone(),
        Method::PUT,
        &format!("/memories/{legacy_id}"),
        Some(&tok),
        &[],
        Some(json!({ "isSaved": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(updated["isSaved"], true);

    let (st, add_res) = send_json(
        app.clone(),
        Method::PUT,
        &format!("/memories/{legacy_id}/assets"),
        Some(&tok),
        &[],
        Some(json!({ "ids": [a2.to_string(), a_locked.to_string()] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(add_res[0]["success"], true);
    assert_eq!(add_res[1]["success"], false);

    let (st, fetched) = send_json(
        app.clone(),
        Method::GET,
        &format!("/memories/{legacy_id}"),
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(fetched["assets"].as_array().unwrap().len(), 2);

    let (st, rem_res) = send_json(
        app.clone(),
        Method::DELETE,
        &format!("/memories/{legacy_id}/assets"),
        Some(&tok),
        &[],
        Some(json!({ "ids": [a2.to_string()] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(rem_res[0]["success"], true);

    let (st, _) = send_json(
        app.clone(),
        Method::DELETE,
        &format!("/memories/{legacy_id}"),
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _) = send_json(
        app,
        Method::GET,
        &format!("/memories/{legacy_id}"),
        Some(&tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_duplicates_libraries_and_ai_registry_routes() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let app = test_app(state.clone());

    let user = create_user(&tdb.db, "user_d@test.local", "pw", false, None).await;
    let admin = create_user(&tdb.db, "admin_d@test.local", "pw", true, None).await;
    let (_, user_tok) = create_session_token(&tdb.db, user.id, None).await;
    let (_, admin_tok) = create_session_token(&tdb.db, admin.id, None).await;

    // --- Duplicates ---
    let d1 = create_asset(&tdb.db, user.id, "dup1.jpg", AssetVisibility::Timeline).await;
    let d2 = create_asset(&tdb.db, user.id, "dup2.jpg", AssetVisibility::Timeline).await;
    let d3 = create_asset(&tdb.db, user.id, "dup3.jpg", AssetVisibility::Timeline).await;
    let d4 = create_asset(&tdb.db, user.id, "dup4.jpg", AssetVisibility::Timeline).await;
    sqlx::query("UPDATE assets SET phash = 123456789 WHERE id = ANY($1)")
        .bind(vec![d1.into_inner(), d2.into_inner()])
        .execute(tdb.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE assets SET phash = -987654321 WHERE id = ANY($1)")
        .bind(vec![d3.into_inner(), d4.into_inner()])
        .execute(tdb.pool())
        .await
        .unwrap();

    DuplicateDetectionService::new(tdb.db.clone())
        .detect_duplicates(
            user.id,
            DuplicateDetectionOptions {
                space_id: None,
                max_clip_distance: None,
                max_phash_distance: Some(0),
            },
        )
        .await
        .unwrap();

    let (st, dup_list) = send_json(
        app.clone(),
        Method::GET,
        "/duplicates",
        Some(&user_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={dup_list}");
    let groups = dup_list.as_array().unwrap();
    assert_eq!(groups.len(), 2);

    let g1_id = groups[0]["duplicateId"].as_str().unwrap().to_string();
    let keep_id = groups[0]["assets"][0]["id"].as_str().unwrap().to_string();
    let g2_id = groups[1]["duplicateId"].as_str().unwrap().to_string();

    let (st, res_body) = send_json(
        app.clone(),
        Method::POST,
        "/duplicates/resolve",
        Some(&user_tok),
        &[],
        Some(json!({
            "duplicateId": g1_id,
            "keepAssetId": keep_id,
            "action": "trash"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={res_body}");
    assert_eq!(res_body["affected"], 1);

    let (st, _) = send_json(
        app.clone(),
        Method::DELETE,
        &format!("/duplicates/{g2_id}"),
        Some(&user_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, dup_after) = send_json(
        app.clone(),
        Method::GET,
        "/duplicates",
        Some(&user_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(dup_after.as_array().unwrap().is_empty());

    // Bulk DELETE /duplicates
    let d5 = create_asset(&tdb.db, user.id, "dup5.jpg", AssetVisibility::Timeline).await;
    let d6 = create_asset(&tdb.db, user.id, "dup6.jpg", AssetVisibility::Timeline).await;
    let bulk_dup_id = Uuid::now_v7();
    sqlx::query("UPDATE assets SET duplicate_id = $1 WHERE id = ANY($2)")
        .bind(bulk_dup_id)
        .bind(vec![d5.into_inner(), d6.into_inner()])
        .execute(tdb.pool())
        .await
        .unwrap();
    let (st, _) = send_json(
        app.clone(),
        Method::DELETE,
        "/duplicates",
        Some(&user_tok),
        &[],
        Some(json!({ "ids": [bulk_dup_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // --- Libraries ---
    let tmp_dir = std::env::temp_dir().join(format!("immich_lib_test_{}", Uuid::now_v7().simple()));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    std::fs::write(tmp_dir.join("sample.jpg"), b"fake-jpeg-bytes").unwrap();
    let dir_str = tmp_dir.to_string_lossy().into_owned();

    // Non-admin must be rejected on external library creation (CRITICAL security check)
    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/libraries",
        Some(&user_tok),
        &[],
        Some(json!({
            "name": "Unauthorized Library",
            "importPaths": [dir_str],
            "exclusionPatterns": [],
            "isReadOnly": true,
            "watchEnabled": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, lib_created) = send_json(
        app.clone(),
        Method::POST,
        "/libraries",
        Some(&admin_tok),
        &[],
        Some(json!({
            "name": "External Camera Roll",
            "importPaths": [dir_str],
            "exclusionPatterns": ["**/temp/**"],
            "isReadOnly": true,
            "watchEnabled": false
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "body={lib_created}");
    let lib_id = lib_created["id"].as_str().unwrap().to_string();

    let (st, libs) = send_json(
        app.clone(),
        Method::GET,
        "/libraries",
        Some(&admin_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(libs.as_array().unwrap().len(), 1);

    let (st, lib_one) = send_json(
        app.clone(),
        Method::GET,
        &format!("/libraries/{lib_id}"),
        Some(&admin_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(lib_one["id"], lib_id);

    let (st, val_body) = send_json(
        app.clone(),
        Method::POST,
        &format!("/libraries/{lib_id}/validate"),
        Some(&admin_tok),
        &[],
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={val_body}");
    assert_eq!(val_body["importPaths"][0]["isValid"], true);

    let (st, scan_body) = send_json(
        app.clone(),
        Method::POST,
        &format!("/libraries/{lib_id}/scan"),
        Some(&admin_tok),
        &[],
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={scan_body}");
    assert_eq!(scan_body["scanned"], 1);
    assert_eq!(scan_body["imported"], 1);

    let (st, stats_body) = send_json(
        app.clone(),
        Method::GET,
        &format!("/libraries/{lib_id}/statistics"),
        Some(&admin_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(stats_body["photos"], 1);
    assert_eq!(stats_body["total"], 1);

    let (st, upd_lib) = send_json(
        app.clone(),
        Method::PUT,
        &format!("/libraries/{lib_id}"),
        Some(&admin_tok),
        &[],
        Some(json!({ "name": "Renamed Library" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(upd_lib["name"], "Renamed Library");

    let (st, _) = send_json(
        app.clone(),
        Method::DELETE,
        &format!("/libraries/{lib_id}"),
        Some(&admin_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let _ = std::fs::remove_dir_all(&tmp_dir);

    // --- 2027 AI Spaces & Model Registry ---
    // Non-admin forbidden
    let (st, _) = send_json(
        app.clone(),
        Method::POST,
        "/ai/spaces",
        Some(&user_tok),
        &[],
        Some(json!({ "name": "siglip-768", "task": "clip", "dimensions": 768 })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // Admin creates 768-d space
    let (st, created_space) = send_json(
        app.clone(),
        Method::POST,
        "/ai/spaces",
        Some(&admin_tok),
        &[],
        Some(json!({
            "name": "siglip-so400m-768",
            "task": "clip",
            "dimensions": 768,
            "distanceMetric": "cosine"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "body={created_space}");
    assert_eq!(created_space["isActive"], false);
    let new_space_id = created_space["id"].as_str().unwrap().to_string();

    // Activate space atomically
    let (st, activated) = send_json(
        app.clone(),
        Method::POST,
        &format!("/ai/spaces/{new_space_id}/activate"),
        Some(&admin_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={activated}");
    assert_eq!(activated["isActive"], true);

    let (st, spaces) = send_json(
        app.clone(),
        Method::GET,
        "/ai/spaces?task=clip",
        Some(&user_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let clip_spaces = spaces.as_array().unwrap();
    assert_eq!(clip_spaces.len(), 2);
    let active_count = clip_spaces
        .iter()
        .filter(|s| s["isActive"] == true)
        .count();
    assert_eq!(active_count, 1);

    // Upsert AI model
    let (st, model) = send_json(
        app.clone(),
        Method::PUT,
        "/ai/models",
        Some(&admin_tok),
        &[],
        Some(json!({
            "embeddingSpaceId": new_space_id,
            "task": "clip_visual",
            "modelName": "ViT-SO400M-14-SigLIP",
            "modelVersion": "v2",
            "provider": "immich-ml",
            "isActive": true,
            "config": { "batchSize": 16 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "body={model}");
    assert_eq!(model["modelName"], "ViT-SO400M-14-SigLIP");

    let (st, models) = send_json(
        app,
        Method::GET,
        "/ai/models?task=clip_visual",
        Some(&user_tok),
        &[],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(models
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["modelName"] == "ViT-SO400M-14-SigLIP"));

    tdb.cleanup().await;
}
