use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use chrono::Utc;
use immich_api_core::{COOKIE_SHARED_LINK_TOKEN, HEADER_SESSION_TOKEN, HEADER_SHARE_SLUG};
use immich_api_sharing::router;
use immich_core::{AssetVisibility, Job, JobName, QueueName, StorageKey};
use immich_db::JobQueue;
use immich_testkit::{
    add_user_to_group, create_asset, create_session_token, create_user, create_user_group,
    make_test_state, TestDb,
};
use serde_json::{json, Value};
use tower::ServiceExt;
use uuid::Uuid;

async fn send_json(
    app: &axum::Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, axum::http::HeaderMap, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(t) = token {
        builder = builder.header(HEADER_SESSION_TOKEN, t);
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
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let json_val = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            Value::String(String::from_utf8_lossy(&bytes).into_owned())
        })
    };
    (status, headers, json_val)
}

#[tokio::test]
async fn test_albums_groups_map_markers_and_activities_routes() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let (app, _) = router().with_state(state.clone()).split_for_parts();

    let owner = create_user(&tdb.db, "alb_owner@test.local", "pw", false, None).await;
    let member = create_user(&tdb.db, "alb_member@test.local", "pw", false, None).await;
    let direct_user = create_user(&tdb.db, "alb_direct@test.local", "pw", false, None).await;

    let (_, owner_tok) = create_session_token(&tdb.db, owner.id, None).await;
    let (_, member_tok) = create_session_token(&tdb.db, member.id, None).await;
    let (_, direct_tok) = create_session_token(&tdb.db, direct_user.id, None).await;

    let photo1 = create_asset(&tdb.db, owner.id, "p1.jpg", AssetVisibility::Timeline).await;
    let photo2 = create_asset(&tdb.db, owner.id, "p2.jpg", AssetVisibility::Timeline).await;
    let locked = create_asset(&tdb.db, owner.id, "locked.jpg", AssetVisibility::Locked).await;

    sqlx::query("UPDATE asset_exif SET latitude = 59.9139, longitude = 10.7522, city = 'Oslo', country = 'Norway' WHERE asset_id = $1")
        .bind(photo1.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    let grp = create_user_group(&tdb.db, owner.id, "TripGroup").await;
    add_user_to_group(&tdb.db, grp, member.id).await;

    // POST /albums
    let (st, _, created) = send_json(
        &app,
        Method::POST,
        "/albums",
        Some(&owner_tok),
        Some(json!({
            "albumName": "Norway 2026",
            "description": "Fjords",
            "assetIds": [photo1, locked],
            "isActivityEnabled": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create album: {created}");
    let album_id = created["id"].as_str().unwrap().to_string();
    assert_eq!(created["assetCount"], 1);

    // PUT /albums/{id}/assets
    let (st, _, added) = send_json(
        &app,
        Method::PUT,
        &format!("/albums/{album_id}/assets"),
        Some(&owner_tok),
        Some(json!({ "ids": [photo2, locked] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(added[0]["success"], true);
    assert_eq!(added[1]["success"], false);

    // PUT /albums/assets (bulk across albums)
    let album2 = immich_testkit::create_album(&tdb.db, owner.id, "Second").await;
    let (st, _, bulk_res) = send_json(
        &app,
        Method::PUT,
        "/albums/assets",
        Some(&owner_tok),
        Some(json!({ "albumIds": [album2], "assetIds": [photo1] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bulk_res["success"], true);

    // PATCH /albums/{id}
    let (st, _, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/albums/{album_id}"),
        Some(&owner_tok),
        Some(json!({ "albumName": "Norway Summer" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(patched["albumName"], "Norway Summer");

    // GET /albums/{id}/map-markers
    let (st, _, markers) = send_json(
        &app,
        Method::GET,
        &format!("/albums/{album_id}/map-markers"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(markers.as_array().unwrap().len(), 1);
    assert_eq!(markers[0]["city"], "Oslo");

    // PUT /albums/{id}/users & PUT /albums/{id}/user/{userId}
    let (st, _, with_users) = send_json(
        &app,
        Method::PUT,
        &format!("/albums/{album_id}/users"),
        Some(&owner_tok),
        Some(json!({ "albumUsers": [{ "userId": direct_user.id, "role": "viewer" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(with_users["albumUsers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|u| u["user"]["id"] == direct_user.id.to_string()));

    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        &format!("/albums/{album_id}/user/{}", direct_user.id),
        Some(&owner_tok),
        Some(json!({ "role": "editor" })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // v2027: PUT /albums/{id}/groups
    let (st, _, with_grp) = send_json(
        &app,
        Method::PUT,
        &format!("/albums/{album_id}/groups"),
        Some(&owner_tok),
        Some(json!({ "groups": [{ "groupId": grp, "role": "editor" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(with_grp["albumUsers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|u| u["user"]["id"] == member.id.to_string()));

    // GET /albums & GET /albums/statistics
    let (st, _, member_albums) =
        send_json(&app, Method::GET, "/albums?shared=true", Some(&member_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(member_albums.as_array().unwrap().len(), 1);

    let (st, _, stats) =
        send_json(&app, Method::GET, "/albums/statistics", Some(&owner_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(stats["owned"], 2);
    assert_eq!(stats["shared"], 1);
    assert_eq!(stats["notShared"], 1);

    // Activities: POST like + POST comment + GET list + GET statistics + DELETE
    let (st, _, like) = send_json(
        &app,
        Method::POST,
        "/activities",
        Some(&member_tok),
        Some(json!({
            "albumId": album_id,
            "assetId": photo1,
            "type": "like"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "like: {like}");
    assert_eq!(like["type"], "like");

    let (st, _, comment) = send_json(
        &app,
        Method::POST,
        "/activities",
        Some(&direct_tok),
        Some(json!({
            "albumId": album_id,
            "type": "comment",
            "comment": "Great view!"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let comment_id = comment["id"].as_str().unwrap().to_string();

    let (st, _, act_list) = send_json(
        &app,
        Method::GET,
        &format!("/activities?albumId={album_id}"),
        Some(&member_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(act_list.as_array().unwrap().len(), 2);

    let (st, _, act_stats) = send_json(
        &app,
        Method::GET,
        &format!("/activities/statistics?albumId={album_id}"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(act_stats["likes"], 1);
    assert_eq!(act_stats["comments"], 1);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/activities/{comment_id}"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Remove user & group from album
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/albums/{album_id}/user/{}", direct_user.id),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/albums/{album_id}/groups/{grp}"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Member no longer sees album
    let (st, _, _) = send_json(
        &app,
        Method::GET,
        &format!("/albums/{album_id}"),
        Some(&member_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NOT_FOUND);

    // DELETE /albums/{id}/assets & DELETE /albums/{id}
    let (st, _, removed) = send_json(
        &app,
        Method::DELETE,
        &format!("/albums/{album_id}/assets"),
        Some(&owner_tok),
        Some(json!({ "ids": [photo1] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(removed[0]["success"], true);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/albums/{album_id}"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_smart_album_routes_and_locked_asset_exclusion() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let (app, _) = router().with_state(state.clone()).split_for_parts();

    let owner = create_user(&tdb.db, "sa_route@test.local", "pw", false, None).await;
    let (_, elevated_tok) =
        create_session_token(&tdb.db, owner.id, Some(Utc::now() + chrono::Duration::minutes(30)))
            .await;

    let fav = create_asset(&tdb.db, owner.id, "fav.jpg", AssetVisibility::Timeline).await;
    let locked_fav = create_asset(&tdb.db, owner.id, "locked_fav.jpg", AssetVisibility::Locked).await;
    let normal = create_asset(&tdb.db, owner.id, "normal.jpg", AssetVisibility::Timeline).await;

    sqlx::query("UPDATE assets SET is_favorite = true WHERE id = ANY($1)")
        .bind(vec![fav.into_inner(), locked_fav.into_inner()])
        .execute(tdb.pool())
        .await
        .unwrap();

    // Create materialized smart album even with elevated session
    let (st, _, created) = send_json(
        &app,
        Method::POST,
        "/smart-albums",
        Some(&elevated_tok),
        Some(json!({
            "name": "Favorites",
            "description": "All favorites",
            "filterAst": { "isFavorite": { "eq": true } },
            "evaluationMode": "materialized"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create smart album: {created}");
    let sa_id = created["id"].as_str().unwrap().to_string();
    assert_eq!(created["assetCount"], 1);

    // Mark normal as favorite, then explicitly call POST /smart-albums/{id}/materialize
    sqlx::query("UPDATE assets SET is_favorite = true WHERE id = $1")
        .bind(normal.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    let (st, _, mat) = send_json(
        &app,
        Method::POST,
        &format!("/smart-albums/{sa_id}/materialize"),
        Some(&elevated_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "materialize: {mat}");
    assert_eq!(mat["assetCount"], 2);

    // Fetch assets: locked_fav MUST NOT appear!
    let (st, _, assets) = send_json(
        &app,
        Method::GET,
        &format!("/smart-albums/{sa_id}/assets?limit=50&offset=0"),
        Some(&elevated_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ids: Vec<&str> = assets
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["id"].as_str().unwrap())
        .collect();
    assert!(ids.contains(&fav.to_string().as_str()));
    assert!(ids.contains(&normal.to_string().as_str()));
    assert!(!ids.contains(&locked_fav.to_string().as_str()));

    // List, Get, Patch, Delete
    let (st, _, list) = send_json(&app, Method::GET, "/smart-albums", Some(&elevated_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(list.as_array().unwrap().len(), 1);

    let (st, _, got) = send_json(
        &app,
        Method::GET,
        &format!("/smart-albums/{sa_id}"),
        Some(&elevated_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got["name"], "Favorites");

    let (st, _, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/smart-albums/{sa_id}"),
        Some(&elevated_tok),
        Some(json!({ "name": "Top Picks" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(patched["name"], "Top Picks");

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/smart-albums/{sa_id}"),
        Some(&elevated_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_shared_links_login_cookie_legacy_filter_and_rate_limit() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let (app, _) = router().with_state(state.clone()).split_for_parts();

    let owner = create_user(&tdb.db, "sl_owner@test.local", "pw", false, None).await;
    let (_, owner_tok) = create_session_token(&tdb.db, owner.id, None).await;

    let a1 = create_asset(&tdb.db, owner.id, "s1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, owner.id, "s2.jpg", AssetVisibility::Timeline).await;
    let locked = create_asset(&tdb.db, owner.id, "slocked.jpg", AssetVisibility::Locked).await;

    // Create a password-protected INDIVIDUAL link
    let (st, _, link) = send_json(
        &app,
        Method::POST,
        "/shared-links",
        Some(&owner_tok),
        Some(json!({
            "type": "INDIVIDUAL",
            "assetIds": [a1, locked],
            "password": "secret-pass",
            "slug": "my-share",
            "allowDownload": true,
            "showExif": true
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create link: {link}");
    let link_id = link["id"].as_str().unwrap().to_string();

    // Also create a v2027 SMART_ALBUM shared link to test legacy filter
    let (st, _, sa) = send_json(
        &app,
        Method::POST,
        "/smart-albums",
        Some(&owner_tok),
        Some(json!({
            "name": "PublicSmart",
            "filterAst": {},
            "evaluationMode": "materialized"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sa_id = sa["id"].as_str().unwrap().to_string();

    let (st, _, sa_link) = send_json(
        &app,
        Method::POST,
        "/shared-links",
        Some(&owner_tok),
        Some(json!({
            "type": "SMART_ALBUM",
            "smartAlbumId": sa_id,
            "slug": "smart-share"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create smart link: {sa_link}");

    // Legacy GET /shared-links returns ONLY ALBUM & INDIVIDUAL
    let (st, _, legacy_list) =
        send_json(&app, Method::GET, "/shared-links", Some(&owner_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(legacy_list.as_array().unwrap().len(), 1);
    assert_eq!(legacy_list[0]["type"], "INDIVIDUAL");

    // ?includeExtended=true returns BOTH
    let (st, _, ext_list) = send_json(
        &app,
        Method::GET,
        "/shared-links?includeExtended=true",
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ext_list.as_array().unwrap().len(), 2);

    // Without cookie, GET /shared-links/me?slug=my-share is 401
    let req_no_cookie = Request::builder()
        .method(Method::GET)
        .uri("/shared-links/me?slug=my-share")
        .body(Body::empty())
        .unwrap();
    let resp_no_cookie = app.clone().oneshot(req_no_cookie).await.unwrap();
    assert_eq!(resp_no_cookie.status(), StatusCode::UNAUTHORIZED);

    // Wrong password -> 401
    let (st, _, _) = send_json(
        &app,
        Method::POST,
        "/shared-links/login",
        None,
        Some(json!({ "slug": "my-share", "password": "wrong" })),
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    // Correct password -> 200 + sets immich_shared_link_token cookie
    let (st, headers, login_res) = send_json(
        &app,
        Method::POST,
        "/shared-links/login",
        None,
        Some(json!({ "slug": "my-share", "password": "secret-pass" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "login: {login_res}");
    assert_eq!(login_res["authenticated"], true);
    assert_eq!(login_res["assetIds"].as_array().unwrap().len(), 1);

    let set_cookie = headers
        .get(header::SET_COOKIE)
        .expect("immich_shared_link_token cookie must be set")
        .to_str()
        .unwrap()
        .to_string();
    assert!(set_cookie.contains(COOKIE_SHARED_LINK_TOKEN));
    let cookie_kv = set_cookie.split(';').next().unwrap().to_string();

    // GET /shared-links/me with cookie & slug header succeeds!
    let req_with_cookie = Request::builder()
        .method(Method::GET)
        .uri("/shared-links/me")
        .header(HEADER_SHARE_SLUG, "my-share")
        .header(header::COOKIE, &cookie_kv)
        .body(Body::empty())
        .unwrap();
    let resp_me = app.clone().oneshot(req_with_cookie).await.unwrap();
    assert_eq!(resp_me.status(), StatusCode::OK);
    let me_bytes = to_bytes(resp_me.into_body(), 1024 * 1024).await.unwrap();
    let me_json: Value = serde_json::from_slice(&me_bytes).unwrap();
    assert_eq!(me_json["id"], link_id);
    assert_eq!(me_json["assets"].as_array().unwrap().len(), 1);

    // Update, add/remove assets, get by id, delete
    let (st, _, got) = send_json(
        &app,
        Method::GET,
        &format!("/shared-links/{link_id}"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got["slug"], "my-share");

    let (st, _, patched) = send_json(
        &app,
        Method::PATCH,
        &format!("/shared-links/{link_id}"),
        Some(&owner_tok),
        Some(json!({ "description": "Updated share" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(patched["description"], "Updated share");

    let (st, _, added) = send_json(
        &app,
        Method::PUT,
        &format!("/shared-links/{link_id}/assets"),
        Some(&owner_tok),
        Some(json!({ "ids": [a2] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(added[0]["success"], true);

    let (st, _, removed) = send_json(
        &app,
        Method::DELETE,
        &format!("/shared-links/{link_id}/assets"),
        Some(&owner_tok),
        Some(json!({ "ids": [a1] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(removed[0]["success"], true);

    // Rate-limit check on POST /shared-links/login (default 15/min)
    let mut hit_429 = false;
    for _ in 0..20 {
        let (st, _, _) = send_json(
            &app,
            Method::POST,
            "/shared-links/login",
            None,
            Some(json!({ "slug": "rate-test-slug", "password": "x" })),
        )
        .await;
        if st == StatusCode::TOO_MANY_REQUESTS {
            hit_429 = true;
            break;
        }
    }
    assert!(hit_429, "POST /shared-links/login must be rate-limited");

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/shared-links/{link_id}"),
        Some(&owner_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_partners_routes_lifecycle() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let (app, _) = router().with_state(state.clone()).split_for_parts();

    let alice = create_user(&tdb.db, "palice@test.local", "pw", false, None).await;
    let bob = create_user(&tdb.db, "pbob@test.local", "pw", false, None).await;
    let carol = create_user(&tdb.db, "pcarol@test.local", "pw", false, None).await;

    let (_, alice_tok) = create_session_token(&tdb.db, alice.id, None).await;
    let (_, bob_tok) = create_session_token(&tdb.db, bob.id, None).await;

    // POST /partners
    let (st, _, created) = send_json(
        &app,
        Method::POST,
        "/partners",
        Some(&alice_tok),
        Some(json!({ "sharedWithId": bob.id, "inTimeline": false })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(created["inTimeline"], false);

    // POST /partners/{id} (empty body)
    let (st, _, created_c) = send_json(
        &app,
        Method::POST,
        &format!("/partners/{}", carol.id),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(created_c["id"], carol.id.to_string());

    // PUT /partners/{id} (Bob updates his inTimeline preference for Alice)
    let (st, _, updated) = send_json(
        &app,
        Method::PUT,
        &format!("/partners/{}", alice.id),
        Some(&bob_tok),
        Some(json!({ "inTimeline": true })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(updated["inTimeline"], true);

    // GET /partners?direction=shared-with & shared-by
    let (st, _, sw) = send_json(
        &app,
        Method::GET,
        "/partners?direction=shared-with",
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sw.as_array().unwrap().len(), 1);
    assert_eq!(sw[0]["inTimeline"], true);

    let (st, _, sb) = send_json(
        &app,
        Method::GET,
        "/partners?direction=shared-by",
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(sb.as_array().unwrap().len(), 2);

    // DELETE /partners/{id}
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/partners/{}", bob.id),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_cluster_groups_people_faces_merge_undo_and_regenerate() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let (app, _) = router().with_state(state.clone()).split_for_parts();

    let alice = create_user(&tdb.db, "cgalice@test.local", "pw", false, None).await;
    let bob = create_user(&tdb.db, "cgbob@test.local", "pw", false, None).await;
    let (_, alice_tok) = create_session_token(&tdb.db, alice.id, None).await;
    let (_, bob_tok) = create_session_token(&tdb.db, bob.id, None).await;

    let a_photo = create_asset(&tdb.db, alice.id, "aface.jpg", AssetVisibility::Timeline).await;
    let b_photo = create_asset(&tdb.db, bob.id, "bface.jpg", AssetVisibility::Timeline).await;

    // Seed thumbnail in MemoryStorage to test GET /people/{id}/thumbnail
    let thumb_key = StorageKey::parse("thumbs/bob_person.jpg").unwrap();
    state
        .storage
        .put_bytes(&thumb_key, b"JPEG_BYTES".as_slice().into())
        .await
        .unwrap();

    // Alice invites Bob to Alice's cluster group via PUT /cluster-groups/{id}/requests
    let (st, _, req_res) = send_json(
        &app,
        Method::PUT,
        &format!("/cluster-groups/{}/requests", alice.cluster_group_id),
        Some(&alice_tok),
        Some(json!({ "targetUserId": bob.id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "invite: {req_res}");
    let req_id = req_res["id"].as_str().unwrap().to_string();

    // GET /cluster-groups/requests & GET /cluster-groups/{id}/requests
    let (st, _, my_reqs) =
        send_json(&app, Method::GET, "/cluster-groups/requests", Some(&bob_tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(my_reqs.as_array().unwrap().len(), 1);

    let (st, _, cg_reqs) = send_json(
        &app,
        Method::GET,
        &format!("/cluster-groups/{}/requests", alice.cluster_group_id),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cg_reqs.as_array().unwrap().len(), 1);

    // POST /cluster-groups/requests/{id}/accept
    let (st, _, acc) = send_json(
        &app,
        Method::POST,
        &format!("/cluster-groups/requests/{req_id}/accept"),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(acc["clusterGroupId"], alice.cluster_group_id.to_string());

    // GET /cluster-groups/{id}/users
    let (st, _, cg_users) = send_json(
        &app,
        Method::GET,
        &format!("/cluster-groups/{}/users", alice.cluster_group_id),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(cg_users.as_array().unwrap().len(), 2);

    // POST /cluster-groups/{id}/regenerate-people enqueues RecognizeFaces job
    let (st, _, regen) = send_json(
        &app,
        Method::POST,
        &format!("/cluster-groups/{}/regenerate-people", alice.cluster_group_id),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "regen: {regen}");
    let jq = JobQueue::new(tdb.db.clone());
    let queued = jq
        .list_jobs(QueueName::FacialRecognition, Some("waiting"), 10)
        .await
        .unwrap();
    assert_eq!(queued.len(), 1);
    let expected_job_kind = serde_json::to_value(Job::RecognizeFaces {
        cluster_group_id: alice.cluster_group_id,
        deferred: false,
    })
    .unwrap();
    assert_eq!(queued[0].job_name, JobName::FacialRecognition.as_str());
    assert_eq!(expected_job_kind["kind"], "recognizeFaces");

    // Create two people via POST /people (Bob creates p_bob, Alice creates p_alice)
    let (st, _, p_bob) = send_json(
        &app,
        Method::POST,
        "/people",
        Some(&bob_tok),
        Some(json!({ "name": "BobOrig" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let p_bob_id = p_bob["id"].as_str().unwrap().to_string();

    sqlx::query("UPDATE person_profiles SET thumbnail_path = $1 WHERE owner_id = $2 AND person_group_id = $3")
        .bind(thumb_key.as_str())
        .bind(bob.id.into_inner())
        .bind(Uuid::parse_str(&p_bob_id).unwrap())
        .execute(tdb.pool())
        .await
        .unwrap();

    let (st, _, p_alice) = send_json(
        &app,
        Method::POST,
        "/people",
        Some(&alice_tok),
        Some(json!({ "name": "AliceTarget" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let p_alice_id = p_alice["id"].as_str().unwrap().to_string();

    // Faces CRUD: Bob creates face on b_photo assigned to p_bob, Alice creates face on a_photo
    let (st, _, f_bob) = send_json(
        &app,
        Method::POST,
        "/faces",
        Some(&bob_tok),
        Some(json!({
            "assetId": b_photo,
            "personId": p_bob_id,
            "imageWidth": 800,
            "imageHeight": 600,
            "x": 10,
            "y": 20,
            "width": 100,
            "height": 120
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create face: {f_bob}");
    let f_bob_id = f_bob["id"].as_str().unwrap().to_string();
    assert_eq!(f_bob["boundingBoxX2"], 110);

    let (st, _, faces_list) = send_json(
        &app,
        Method::GET,
        &format!("/faces?id={b_photo}"),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(faces_list.as_array().unwrap().len(), 1);

    // Share p_bob with Alice via PUT /people/users
    let (st, _, share_grant) = send_json(
        &app,
        Method::PUT,
        "/people/users",
        Some(&bob_tok),
        Some(json!({
            "personGroupId": p_bob_id,
            "userId": alice.id,
            "role": "editor"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "share person: {share_grant}");

    let (st, _, shared_users) = send_json(
        &app,
        Method::GET,
        &format!("/people/users?personGroupId={p_bob_id}"),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(shared_users.as_array().unwrap().len(), 1);

    // Alice updates p_bob with updateStrategy = "self" -> Bob still sees "BobOrig"
    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        &format!("/people/{p_bob_id}"),
        Some(&alice_tok),
        Some(json!({ "name": "BobbyLocal", "updateStrategy": "self" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, bob_check1) = send_json(
        &app,
        Method::GET,
        &format!("/people/{p_bob_id}"),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bob_check1["name"], "BobOrig");

    // Alice updates p_bob with updateStrategy = "everyone" -> Bob now sees "RobertShared"
    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        &format!("/people/{p_bob_id}"),
        Some(&alice_tok),
        Some(json!({ "name": "RobertShared", "updateStrategy": "everyone" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, bob_check2) = send_json(
        &app,
        Method::GET,
        &format!("/people/{p_bob_id}"),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bob_check2["name"], "RobertShared");

    // GET /people/{id}/statistics & GET /people/{id}/thumbnail
    let (st, _, pstats) = send_json(
        &app,
        Method::GET,
        &format!("/people/{p_bob_id}/statistics"),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(pstats["assets"], 1);

    let thumb_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/people/{p_bob_id}/thumbnail"))
        .header(HEADER_SESSION_TOKEN, &bob_tok)
        .body(Body::empty())
        .unwrap();
    let thumb_resp = app.clone().oneshot(thumb_req).await.unwrap();
    assert_eq!(thumb_resp.status(), StatusCode::OK);
    let thumb_bytes = to_bytes(thumb_resp.into_body(), 1024).await.unwrap();
    assert_eq!(&thumb_bytes[..], b"JPEG_BYTES");

    // Merge p_bob into p_alice via POST /people/{id}/merge, then undo via POST /people/merges/{mergeId}/undo!
    let (st, _, merge_res) = send_json(
        &app,
        Method::POST,
        &format!("/people/{p_alice_id}/merge"),
        Some(&alice_tok),
        Some(json!({ "ids": [p_bob_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "merge: {merge_res}");
    assert_eq!(merge_res["movedFaces"], 1);
    let merge_id = merge_res["mergeIds"][0].as_str().unwrap().to_string();

    let (st, _, undo_res) = send_json(
        &app,
        Method::POST,
        &format!("/people/merges/{merge_id}/undo"),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "undo merge: {undo_res}");
    assert_eq!(undo_res["restoredFaces"], 1);

    // PUT /faces/{id} (reassign f_bob to p_alice) & PUT /people/{id}/reassign (back to p_bob)
    let (st, _, upd_face) = send_json(
        &app,
        Method::PUT,
        &format!("/faces/{f_bob_id}"),
        Some(&bob_tok),
        Some(json!({ "id": p_alice_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "put face: {upd_face}");
    assert_eq!(upd_face["personId"], p_alice_id);

    let (st, _, reass) = send_json(
        &app,
        Method::PUT,
        &format!("/people/{p_bob_id}/reassign"),
        Some(&bob_tok),
        Some(json!({ "faceIds": [f_bob_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "reassign: {reass}");

    // DELETE /faces/{id}
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/faces/{f_bob_id}"),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Share again after undo, then test DELETE /people/users
    let (st, _, _) = send_json(
        &app,
        Method::PUT,
        "/people/users",
        Some(&bob_tok),
        Some(json!({
            "personGroupId": p_bob_id,
            "userId": alice.id,
            "role": "editor"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        "/people/users",
        Some(&bob_tok),
        Some(json!({ "personGroupId": p_bob_id, "userId": alice.id })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // POST /cluster-groups/{id}/leave
    let (st, _, left) = send_json(
        &app,
        Method::POST,
        &format!("/cluster-groups/{}/leave", alice.cluster_group_id),
        Some(&bob_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "leave: {left}");
    assert_ne!(left["clusterGroupId"], alice.cluster_group_id.to_string());

    // PUT /people (bulk update) & POST /people/merge & DELETE /people/{id} & DELETE /people
    let (st, _, p_extra1) = send_json(
        &app,
        Method::POST,
        "/people",
        Some(&alice_tok),
        Some(json!({ "name": "Extra1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let p_extra1_id = p_extra1["id"].as_str().unwrap().to_string();

    let (st, _, p_extra2) = send_json(
        &app,
        Method::POST,
        "/people",
        Some(&alice_tok),
        Some(json!({ "name": "Extra2" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let p_extra2_id = p_extra2["id"].as_str().unwrap().to_string();

    let (st, _, bulk_upd) = send_json(
        &app,
        Method::PUT,
        "/people",
        Some(&alice_tok),
        Some(json!({ "people": [{ "id": p_extra1_id, "name": "ExtraOne" }] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bulk_upd[0]["success"], true);

    let (st, _, merge_body_res) = send_json(
        &app,
        Method::POST,
        "/people/merge",
        Some(&alice_tok),
        Some(json!({ "targetId": p_alice_id, "sourceIds": [p_extra1_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(merge_body_res["targetPersonGroupId"], p_alice_id);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/people/{p_extra2_id}"),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        "/people",
        Some(&alice_tok),
        Some(json!({ "ids": [p_alice_id] })),
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Invite + DELETE /cluster-groups/requests/{id}
    let (st, _, cancel_req) = send_json(
        &app,
        Method::PUT,
        &format!("/cluster-groups/{}/requests", alice.cluster_group_id),
        Some(&alice_tok),
        Some(json!({ "targetUserId": bob.id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let cancel_req_id = cancel_req["id"].as_str().unwrap();
    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/cluster-groups/requests/{cancel_req_id}"),
        Some(&alice_tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    // Ensure a_photo stays clean / unused warning avoided
    let _ = a_photo;

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_hierarchical_tags_routes() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let (app, _) = router().with_state(state.clone()).split_for_parts();

    let user = create_user(&tdb.db, "tags_route@test.local", "pw", false, None).await;
    let (_, tok) = create_session_token(&tdb.db, user.id, None).await;

    let a1 = create_asset(&tdb.db, user.id, "t1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, user.id, "t2.jpg", AssetVisibility::Timeline).await;

    // POST /tags
    let (st, _, norway) = send_json(
        &app,
        Method::POST,
        "/tags",
        Some(&tok),
        Some(json!({ "name": "Travel/Europe/Norway", "color": "#00aa88" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let norway_id = norway["id"].as_str().unwrap().to_string();
    assert_eq!(norway["value"], "Travel/Europe/Norway");

    // PUT /tags (bulk upsert)
    let (st, _, upserted) = send_json(
        &app,
        Method::PUT,
        "/tags",
        Some(&tok),
        Some(json!({ "tags": ["Events/Wedding", "Events/Birthday"] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let birthday_id = upserted[1]["id"].as_str().unwrap().to_string();

    // GET /tags
    let (st, _, all_tags) = send_json(&app, Method::GET, "/tags", Some(&tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(all_tags.as_array().unwrap().len(), 6);

    // PUT /tags/{id} (rename)
    let (st, _, renamed) = send_json(
        &app,
        Method::PUT,
        &format!("/tags/{norway_id}"),
        Some(&tok),
        Some(json!({ "name": "Norge" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(renamed["value"], "Travel/Europe/Norge");

    // GET /tags/{id}
    let (st, _, got) = send_json(&app, Method::GET, &format!("/tags/{norway_id}"), Some(&tok), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(got["name"], "Norge");

    // PUT /tags/{id}/assets & PUT /tags/assets
    let (st, _, tagged) = send_json(
        &app,
        Method::PUT,
        &format!("/tags/{norway_id}/assets"),
        Some(&tok),
        Some(json!({ "ids": [a1] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(tagged[0]["success"], true);

    let (st, _, bulk_tagged) = send_json(
        &app,
        Method::PUT,
        "/tags/assets",
        Some(&tok),
        Some(json!({ "tagIds": [birthday_id], "assetIds": [a2] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(bulk_tagged[0]["success"], true);

    // DELETE /tags/{id}/assets & DELETE /tags/{id}
    let (st, _, untagged) = send_json(
        &app,
        Method::DELETE,
        &format!("/tags/{norway_id}/assets"),
        Some(&tok),
        Some(json!({ "ids": [a1] })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(untagged[0]["success"], true);

    let (st, _, _) = send_json(
        &app,
        Method::DELETE,
        &format!("/tags/{birthday_id}"),
        Some(&tok),
        None,
    )
    .await;
    assert_eq!(st, StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[test]
fn test_openapi_spec_includes_all_77_routes() {
    let (_, openapi) = router().split_for_parts();
    let paths = &openapi.paths.paths;

    let expected = vec![
        // Albums (15)
        ("/albums", vec!["get", "post"]),
        ("/albums/statistics", vec!["get"]),
        ("/albums/{id}", vec!["get", "patch", "delete"]),
        ("/albums/assets", vec!["put"]),
        ("/albums/{id}/assets", vec!["put", "delete"]),
        ("/albums/{id}/users", vec!["put"]),
        ("/albums/{id}/user/{userId}", vec!["put", "delete"]),
        ("/albums/{id}/map-markers", vec!["get"]),
        ("/albums/{id}/groups", vec!["put"]),
        ("/albums/{id}/groups/{groupId}", vec!["delete"]),
        // Smart Albums (7)
        ("/smart-albums", vec!["get", "post"]),
        ("/smart-albums/{id}", vec!["get", "patch", "delete"]),
        ("/smart-albums/{id}/assets", vec!["get"]),
        ("/smart-albums/{id}/materialize", vec!["post"]),
        // Activities (4)
        ("/activities", vec!["get", "post"]),
        ("/activities/statistics", vec!["get"]),
        ("/activities/{id}", vec!["delete"]),
        // Shared Links (9)
        ("/shared-links", vec!["get", "post"]),
        ("/shared-links/me", vec!["get"]),
        ("/shared-links/login", vec!["post"]),
        ("/shared-links/{id}", vec!["get", "patch", "delete"]),
        ("/shared-links/{id}/assets", vec!["put", "delete"]),
        // Partners (5)
        ("/partners", vec!["get", "post"]),
        ("/partners/{id}", vec!["post", "put", "delete"]),
        // Cluster Groups (8)
        ("/cluster-groups/requests", vec!["get"]),
        ("/cluster-groups/requests/{id}/accept", vec!["post"]),
        ("/cluster-groups/requests/{id}", vec!["delete"]),
        ("/cluster-groups/{id}/requests", vec!["get", "put"]),
        ("/cluster-groups/{id}/users", vec!["get"]),
        ("/cluster-groups/{id}/leave", vec!["post"]),
        ("/cluster-groups/{id}/regenerate-people", vec!["post"]),
        // People (16)
        ("/people", vec!["get", "post", "put", "delete"]),
        ("/people/users", vec!["get", "put", "delete"]),
        ("/people/merge", vec!["post"]),
        ("/people/{id}/merge", vec!["post"]),
        ("/people/{id}", vec!["get", "put", "delete"]),
        ("/people/{id}/statistics", vec!["get"]),
        ("/people/{id}/thumbnail", vec!["get"]),
        ("/people/{id}/reassign", vec!["put"]),
        ("/people/merges/{mergeId}/undo", vec!["post"]),
        // Faces (4)
        ("/faces", vec!["get", "post"]),
        ("/faces/{id}", vec!["put", "delete"]),
        // Tags (9)
        ("/tags", vec!["get", "post", "put"]),
        ("/tags/assets", vec!["put"]),
        ("/tags/{id}", vec!["get", "put", "delete"]),
        ("/tags/{id}/assets", vec!["put", "delete"]),
    ];

    let mut total_ops = 0usize;
    for (path, methods) in &expected {
        let item = paths
            .get(*path)
            .unwrap_or_else(|| panic!("missing OpenAPI path {path}"));
        for m in methods {
            let present = match *m {
                "get" => item.get.is_some(),
                "post" => item.post.is_some(),
                "put" => item.put.is_some(),
                "patch" => item.patch.is_some(),
                "delete" => item.delete.is_some(),
                _ => false,
            };
            assert!(present, "missing OpenAPI operation {} {}", m.to_uppercase(), path);
            total_ops += 1;
        }
    }
    assert_eq!(total_ops, 77);
}
