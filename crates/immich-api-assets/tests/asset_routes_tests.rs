use axum::body::{to_bytes, Body};
use axum::http::{header, Method, Request, StatusCode};
use axum::Router;
use bytes::Bytes;
use chrono::{Duration, Utc};
use immich_api_core::AppState;
use immich_core::dtos::AssetResponseDto;
use immich_core::{AssetFileType, AssetId, AssetVisibility, StorageKey};
use immich_storage::{format_repr_digest_sha256, sha1_bytes, sha256_bytes};
use serde_json::{json, Value};
use tower::ServiceExt;
use utoipa_axum::router::OpenApiRouter;
use uuid::Uuid;

use immich_testkit::{
    create_album, create_album_shared_link, create_asset, create_session_token, create_user,
    make_test_state, TestDb,
};

fn build_app(state: AppState) -> Router {
    let (router, _) = OpenApiRouter::new()
        .merge(immich_api_assets::router())
        .with_state(state)
        .split_for_parts();
    router
}

async fn body_bytes(resp: axum::response::Response) -> Bytes {
    to_bytes(resp.into_body(), usize::MAX)
        .await
        .expect("collect body")
}

async fn body_json(resp: axum::response::Response) -> Value {
    let bytes = body_bytes(resp).await;
    serde_json::from_slice(&bytes).expect("valid json response")
}

fn make_tiny_bmp(width: u32, height: u32) -> Vec<u8> {
    let row_stride = (width * 3).div_ceil(4) * 4;
    let pixel_size = row_stride * height;
    let file_size = 54 + pixel_size;
    let mut out = Vec::with_capacity(file_size as usize);
    out.extend_from_slice(b"BM");
    out.extend_from_slice(&file_size.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&54u32.to_le_bytes());
    out.extend_from_slice(&40u32.to_le_bytes());
    out.extend_from_slice(&(width as i32).to_le_bytes());
    out.extend_from_slice(&(height as i32).to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&24u16.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&pixel_size.to_le_bytes());
    out.extend_from_slice(&2835u32.to_le_bytes());
    out.extend_from_slice(&2835u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    for y in 0..height {
        for x in 0..width {
            out.push((x * 5) as u8);
            out.push((y * 7) as u8);
            out.push(200);
        }
        let pad = (row_stride - width * 3) as usize;
        if pad > 0 {
            out.resize(out.len() + pad, 0);
        }
    }
    out
}

fn build_multipart_body(
    boundary: &str,
    file_name: &str,
    content_type: &str,
    file_bytes: &[u8],
    fields: &[(&str, &str)],
) -> Vec<u8> {
    let mut body = Vec::new();
    for (k, v) in fields {
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!("Content-Disposition: form-data; name=\"{k}\"\r\n\r\n{v}\r\n").as_bytes(),
        );
    }
    body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
    body.extend_from_slice(
        format!(
            "Content-Disposition: form-data; name=\"assetData\"; filename=\"{file_name}\"\r\nContent-Type: {content_type}\r\n\r\n"
        )
        .as_bytes(),
    );
    body.extend_from_slice(file_bytes);
    body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());
    body
}

#[tokio::test]
async fn test_openapi_spec_includes_all_51_routes_and_excludes_hls() {
    let (_router, openapi) = OpenApiRouter::<AppState>::new()
        .merge(immich_api_assets::router())
        .split_for_parts();

    let paths = &openapi.paths.paths;
    let mut op_count = 0usize;
    for (path, item) in paths {
        assert!(
            !path.contains("/video/stream"),
            "H10 must NOT register HLS routes, found {path}"
        );
        if item.get.is_some() {
            op_count += 1;
        }
        if item.post.is_some() {
            op_count += 1;
        }
        if item.put.is_some() {
            op_count += 1;
        }
        if item.delete.is_some() {
            op_count += 1;
        }
        if item.patch.is_some() {
            op_count += 1;
        }
        if item.head.is_some() {
            op_count += 1;
        }
    }

    assert_eq!(op_count, 51, "expected 51 routes in OpenAPI spec");

    for expected in [
        "/assets",
        "/assets/bulk-upload-check",
        "/assets/jobs",
        "/assets/statistics",
        "/assets/{id}",
        "/assets/copy",
        "/assets/{id}/original",
        "/assets/{id}/thumbnail",
        "/assets/{id}/video/playback",
        "/assets/{id}/edits",
        "/assets/{id}/metadata",
        "/assets/{id}/metadata/{key}",
        "/assets/metadata",
        "/assets/{id}/ocr",
        "/asset-files",
        "/asset-files/{id}",
        "/asset-files/{id}/download",
        "/stacks",
        "/stacks/{id}",
        "/stacks/{id}/assets/{assetId}",
        "/stacks/auto-rules",
        "/stacks/auto-rules/{id}",
        "/stacks/auto-run",
        "/trash/empty",
        "/trash/restore",
        "/trash/restore/assets",
        "/download/info",
        "/download/archive",
        "/timeline/buckets",
        "/timeline/bucket",
        "/view/folder/unique-paths",
        "/view/folder",
        "/uploads",
        "/uploads/{id}",
        "/uploads/{id}/complete",
    ] {
        assert!(
            paths.contains_key(expected),
            "missing OpenAPI path {expected}"
        );
    }
}

#[tokio::test]
async fn test_multipart_upload_original_range_thumbnail_edits_ocr_and_jobs() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let user = create_user(&tdb.db, "h10-upload@test.local", "pw123", false, None).await;
    let (_sid, token) = create_session_token(&tdb.db, user.id, None).await;
    let app = build_app(state.clone());

    let png_bytes = make_tiny_bmp(64, 48);
    let sha1_hex = hex::encode(sha1_bytes(&png_bytes));
    let boundary = "----ImmichTestBoundary123";
    let mp_body = build_multipart_body(
        boundary,
        "vacation.bmp",
        "image/bmp",
        &png_bytes,
        &[
            ("deviceAssetId", "dev-asset-1"),
            ("deviceId", "iphone-16"),
            ("fileCreatedAt", "2026-06-15T10:00:00Z"),
            ("fileModifiedAt", "2026-06-15T10:00:01Z"),
            ("isFavorite", "true"),
        ],
    );

    // 1) POST /assets multipart upload
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/assets")
                .header("authorization", format!("Bearer {token}"))
                .header("x-immich-checksum", &sha1_hex)
                .header(
                    header::CONTENT_TYPE,
                    format!("multipart/form-data; boundary={boundary}"),
                )
                .body(Body::from(mp_body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let uploaded = body_json(resp).await;
    assert_eq!(uploaded["status"], "created");
    let asset_id: AssetId = uploaded["id"].as_str().unwrap().parse().unwrap();

    // 2) GET /assets/{id}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{asset_id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let dto: AssetResponseDto = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert_eq!(dto.original_file_name, "vacation.bmp");
    assert!(dto.is_favorite);
    assert!(dto.exif_info.is_some());

    // 3) GET /assets/{id}/original with Range header & X-Content-Type-Options: nosniff
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{asset_id}/original"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::RANGE, "bytes=0-15")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        resp.headers()
            .get("x-content-type-options")
            .unwrap()
            .to_str()
            .unwrap(),
        "nosniff"
    );
    assert!(resp
        .headers()
        .get(header::CONTENT_DISPOSITION)
        .unwrap()
        .to_str()
        .unwrap()
        .contains("vacation.bmp"));
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_RANGE)
            .unwrap()
            .to_str()
            .unwrap(),
        format!("bytes 0-15/{}", png_bytes.len())
    );
    let range_bytes = body_bytes(resp).await;
    assert_eq!(range_bytes.as_ref(), &png_bytes[0..16]);

    // 4) GET /assets/{id}/thumbnail?size=preview (on-demand fallback decode+resize)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{asset_id}/thumbnail?size=preview"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "image/webp"
    );
    let thumb_bytes = body_bytes(resp).await;
    assert!(!thumb_bytes.is_empty());

    // 5) PUT /assets/{id}/edits -> GET /assets/{id}/edits -> DELETE /assets/{id}/edits
    let edits_payload = json!({
        "edits": [
            { "action": "crop", "parameters": { "x": 4, "y": 4, "width": 32, "height": 24 } },
            { "action": "rotate", "parameters": { "angle": 90.0 } }
        ]
    });
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/assets/{asset_id}/edits"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(edits_payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{asset_id}/edits"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let edits_json = body_json(resp).await;
    assert_eq!(edits_json["edits"].as_array().unwrap().len(), 2);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/assets/{asset_id}/edits"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 6) GET /assets/{id}/ocr
    sqlx::query(
        "INSERT INTO asset_ocr (asset_id, x1, y1, x2, y2, x3, y3, x4, y4, box_score, text_score, text, language)
         VALUES ($1, 1.0, 2.0, 10.0, 2.0, 10.0, 8.0, 1.0, 8.0, 0.95, 0.99, 'HELLO IMMICH', 'en')",
    )
    .bind(asset_id.into_inner())
    .execute(tdb.pool())
    .await
    .unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{asset_id}/ocr"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let ocr = body_json(resp).await;
    assert_eq!(ocr[0]["text"], "HELLO IMMICH");

    // 7) POST /assets/jobs
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/assets/jobs")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "assetIds": [asset_id], "name": "regenerate-thumbnail" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 8) GET /assets/statistics & PUT /assets/{id}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/assets/statistics")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let stats = body_json(resp).await;
    assert_eq!(stats["images"], 1);
    assert_eq!(stats["total"], 1);

    // 9) GET /assets/{id}/video/playback with Range
    let video_key = StorageKey::parse(&format!("encoded/{asset_id}.mp4")).unwrap();
    let video_bytes = Bytes::from_static(b"0123456789ABCDEFVIDEO");
    state.storage.put_bytes(&video_key, video_bytes.clone()).await.unwrap();
    sqlx::query(
        "INSERT INTO asset_files (asset_id, type, path, file_size_in_bytes) VALUES ($1, $2, $3, $4)",
    )
    .bind(asset_id.into_inner())
    .bind(AssetFileType::EncodedVideo.as_str())
    .bind(video_key.as_str())
    .bind(video_bytes.len() as i64)
    .execute(tdb.pool())
    .await
    .unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{asset_id}/video/playback"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::RANGE, "bytes=10-15")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(body_bytes(resp).await.as_ref(), b"ABCDEF");

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_rufh_chunked_upload_and_abort() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let user = create_user(&tdb.db, "h10-rufh@test.local", "pw123", false, None).await;
    let (_sid, token) = create_session_token(&tdb.db, user.id, None).await;
    let app = build_app(state);

    let full_payload = b"HelloRufhChunkOne-HelloRufhChunkTwo!";
    let chunk1 = &full_payload[..18];
    let chunk2 = &full_payload[18..];
    let full_digest = format_repr_digest_sha256(&sha256_bytes(full_payload));

    // POST /uploads
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/uploads")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "originalFileName": "chunked.bin",
                        "mimeType": "application/octet-stream",
                        "uploadLength": full_payload.len(),
                        "expectedReprDigest": full_digest
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert_eq!(resp.headers().get("upload-offset").unwrap(), "0");
    let session = body_json(resp).await;
    let session_id = session["sessionId"].as_str().unwrap().to_string();

    // PATCH /uploads/{id} (chunk 1)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/uploads/{session_id}"))
                .header("authorization", format!("Bearer {token}"))
                .header("upload-offset", "0")
                .header(
                    "repr-digest",
                    format_repr_digest_sha256(&sha256_bytes(chunk1)),
                )
                .body(Body::from(chunk1.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        resp.headers().get("upload-offset").unwrap(),
        &chunk1.len().to_string()
    );
    assert_eq!(resp.headers().get("upload-complete").unwrap(), "?0");

    // HEAD /uploads/{id}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri(format!("/uploads/{session_id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get("upload-offset").unwrap(),
        &chunk1.len().to_string()
    );

    // PATCH /uploads/{id} (chunk 2)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("/uploads/{session_id}"))
                .header("authorization", format!("Bearer {token}"))
                .header("upload-offset", chunk1.len().to_string())
                .body(Body::from(chunk2.to_vec()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert_eq!(resp.headers().get("upload-complete").unwrap(), "?1");

    // POST /uploads/{id}/complete
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/uploads/{session_id}/complete"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let completed = body_json(resp).await;
    assert_eq!(completed["status"], "created");
    assert_eq!(completed["duplicate"], false);
    assert_eq!(completed["fileSizeInBytes"], full_payload.len() as i64);

    // Initiate + DELETE /uploads/{id} abort flow
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/uploads")
                .header("authorization", format!("Bearer {token}"))
                .header("tus-resumable", "1.0.0")
                .header("upload-length", "100")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert_eq!(resp.headers().get("tus-resumable").unwrap(), "1.0.0");
    let abort_session = body_json(resp).await;
    let abort_id = abort_session["sessionId"].as_str().unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/uploads/{abort_id}"))
                .header("authorization", format!("Bearer {token}"))
                .header("tus-resumable", "1.0.0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_bulk_check_metadata_copy_lock_and_asset_files() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let user = create_user(&tdb.db, "h10-meta@test.local", "pw123", false, None).await;
    let (_sid, token) = create_session_token(&tdb.db, user.id, None).await;
    let (_esid, elevated_token) = create_session_token(
        &tdb.db,
        user.id,
        Some(Utc::now() + Duration::minutes(15)),
    )
    .await;
    let app = build_app(state.clone());

    let a1 = create_asset(&tdb.db, user.id, "photo1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, user.id, "photo2.jpg", AssetVisibility::Timeline).await;

    let existing_sha1_hex: String = hex::encode(
        sqlx::query_scalar::<_, Vec<u8>>("SELECT checksum_sha1 FROM assets WHERE id = $1")
            .bind(a1.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap(),
    );
    let fresh_sha1_hex = hex::encode(sha1_bytes(b"brand-new-asset"));

    // 1) POST /assets/bulk-upload-check
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/assets/bulk-upload-check")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "assets": [
                            { "id": "dev-1", "checksum": existing_sha1_hex },
                            { "id": "dev-2", "checksum": fresh_sha1_hex }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let check_res = body_json(resp).await;
    assert_eq!(check_res["results"][0]["action"], "reject");
    assert_eq!(check_res["results"][0]["reason"], "duplicate");
    assert_eq!(check_res["results"][1]["action"], "accept");

    // 2) Metadata CRUD (single + bulk)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/assets/{a1}/metadata"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "items": [
                            { "key": "camera-rig", "value": { "lens": "35mm" } },
                            { "key": "temp", "value": 42 }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}/metadata"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await.as_array().unwrap().len(), 2);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}/metadata/camera-rig"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["value"]["lens"], "35mm");

    // Copy metadata & favorite to a2
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/assets/copy")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "sourceId": a1,
                        "targetId": a2,
                        "metadata": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // Delete single metadata key
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/assets/{a1}/metadata/temp"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // Bulk metadata upsert & delete
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/assets/metadata")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "items": [
                            { "assetId": a1, "key": "batch", "value": "v1" },
                            { "assetId": a2, "key": "batch", "value": "v2" }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/assets/metadata")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "items": [
                            { "assetId": a1, "key": "batch" },
                            { "assetId": a2, "key": "batch" }
                        ]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 3) PUT /assets bulk update with visibility = locked -> routes via immich_db::lock_assets
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/assets")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "ids": [a2], "visibility": "locked" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/assets")
                .header("authorization", format!("Bearer {elevated_token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "ids": [a2], "visibility": "locked" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // Un-elevated read of locked asset must fail with 403
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a2}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // 4) Asset Files routes
    let sidecar_key = StorageKey::parse(&format!("sidecar/{a1}.xmp")).unwrap();
    state
        .storage
        .put_bytes(&sidecar_key, Bytes::from_static(b"<xmp>test</xmp>"))
        .await
        .unwrap();
    let file_id: Uuid = sqlx::query_scalar(
        "INSERT INTO asset_files (asset_id, type, path, file_size_in_bytes)
         VALUES ($1, 'sidecar', $2, 15) RETURNING id",
    )
    .bind(a1.into_inner())
    .bind(sidecar_key.as_str())
    .fetch_one(tdb.pool())
    .await
    .unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/asset-files?assetId={a1}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await.as_array().unwrap().len(), 1);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/asset-files/{file_id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/asset-files/{file_id}/download"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_bytes(resp).await.as_ref(), b"<xmp>test</xmp>");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/asset-files/{file_id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_stacks_autostack_trash_timeline_folder_views_and_download_zip() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let user = create_user(&tdb.db, "h10-all@test.local", "pw123", false, None).await;
    let other = create_user(&tdb.db, "h10-other@test.local", "pw123", false, None).await;
    let (_sid, token) = create_session_token(&tdb.db, user.id, None).await;
    let (_osid, other_token) = create_session_token(&tdb.db, other.id, None).await;
    let app = build_app(state.clone());

    let a1 = create_asset(&tdb.db, user.id, "IMG_1001.JPG", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, user.id, "IMG_1001.CR2", AssetVisibility::Timeline).await;
    let a3 = create_asset(&tdb.db, user.id, "IMG_1002.JPG", AssetVisibility::Timeline).await;
    let other_asset = create_asset(&tdb.db, other.id, "SECRET.JPG", AssetVisibility::Timeline).await;

    // Put real storage objects for a1 & a3 so Download ZIP works
    let p1: String = sqlx::query_scalar("SELECT original_path FROM assets WHERE id = $1")
        .bind(a1.into_inner())
        .fetch_one(tdb.pool())
        .await
        .unwrap();
    let p3: String = sqlx::query_scalar("SELECT original_path FROM assets WHERE id = $1")
        .bind(a3.into_inner())
        .fetch_one(tdb.pool())
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKey::parse(&p1).unwrap(),
            Bytes::from_static(b"JPEG-ONE-CONTENT"),
        )
        .await
        .unwrap();
    state
        .storage
        .put_bytes(
            &StorageKey::parse(&p3).unwrap(),
            Bytes::from_static(b"JPEG-TWO-CONTENT"),
        )
        .await
        .unwrap();

    // Update file sizes to match stored bytes
    sqlx::query("UPDATE assets SET file_size_in_bytes = 16 WHERE id = ANY($1)")
        .bind(vec![a1.into_inner(), a3.into_inner()])
        .execute(tdb.pool())
        .await
        .unwrap();

    // 1) Stacks CRUD
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/stacks")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "assetIds": [a1, a3] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let stack = body_json(resp).await;
    let stack_id = stack["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/stacks")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await.as_array().unwrap().len(), 1);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/stacks/{stack_id}"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "primaryAssetId": a3 }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["primaryAssetId"], a3.to_string());

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/stacks/{stack_id}/assets/{a1}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 2) Auto-Stack Rules + Run
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri("/stacks/auto-rules")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "name": "RAW+JPEG rule",
                        "enabled": true,
                        "stackRawJpeg": true
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let rule = body_json(resp).await;
    let rule_id = rule["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/stacks/auto-rules")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await.as_array().unwrap().len(), 1);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/stacks/auto-run")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let run_res = body_json(resp).await;
    assert_eq!(run_res["stacksCreated"], 1);
    let auto_stack_id = run_res["stackIds"][0].as_str().unwrap().to_string();

    // Delete stack by ID & delete auto-rule
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/stacks/{auto_stack_id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri(format!("/stacks/auto-rules/{rule_id}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // 3) Timeline buckets & bucket
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/timeline/buckets")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let buckets = body_json(resp).await;
    assert!(!buckets.as_array().unwrap().is_empty());
    let first_bucket = buckets[0]["timeBucket"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/timeline/bucket?timeBucket={first_bucket}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bucket_col = body_json(resp).await;
    assert_eq!(bucket_col["id"].as_array().unwrap().len(), 3);

    // 4) Folder Views
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/view/folder/unique-paths")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let folder_paths = body_json(resp).await;
    let folder_path = folder_paths[0].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/view/folder?path={folder_path}"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await.as_array().unwrap().len(), 3);

    // 5) Download /download/info + /download/archive (valid ZIP + access check!)
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/download/info")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "assetIds": [a1, a3] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let dl_info = body_json(resp).await;
    assert_eq!(dl_info["totalSize"], 32);
    assert_eq!(dl_info["archives"][0]["assetIds"].as_array().unwrap().len(), 2);

    // Unauthorized asset in /download/archive must be rejected
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/download/archive")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "assetIds": [a1, other_asset] }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Authorized /download/archive returns valid ZIP bytes
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/download/archive")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "assetIds": [a1, a3] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers().get(header::CONTENT_TYPE).unwrap(),
        "application/zip"
    );
    let zip_bytes = body_bytes(resp).await;
    assert!(zip_bytes.starts_with(b"PK\x03\x04"), "must be valid ZIP header");
    let zip_slice = zip_bytes.as_ref();
    assert!(zip_slice.windows(16).any(|w| w == b"JPEG-ONE-CONTENT"));
    assert!(zip_slice.windows(16).any(|w| w == b"JPEG-TWO-CONTENT"));

    // Shared link EXIF stripping check on GET /assets/{id}
    let album_id = create_album(&tdb.db, user.id, "Shared Trip").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id, added_by_user_id) VALUES ($1, $2, $3)")
        .bind(album_id.into_inner())
        .bind(a1.into_inner())
        .bind(user.id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    let (sl_id, sl_key) = create_album_shared_link(&tdb.db, user.id, album_id).await;
    sqlx::query("UPDATE shared_links SET show_exif = false WHERE id = $1")
        .bind(sl_id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}"))
                .header("x-immich-share-key", &sl_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let sl_asset: AssetResponseDto = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert!(sl_asset.exif_info.is_none());

    // 6) Trash soft-delete -> restore/assets -> soft-delete -> restore -> soft-delete -> empty
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/assets")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "ids": [a1, a2] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/trash/restore/assets")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "ids": [a1] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["count"], 1);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/trash/restore")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["count"], 1);

    // Trash a2 again and empty trash
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/assets")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "ids": [a2] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/trash/empty")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["count"], 1);

    // Unused variable check suppression: other_token verified unauthorized access on /assets/{a1}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}"))
                .header("authorization", format!("Bearer {other_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_update_single_force_delete_bulk_stack_delete_and_download_guards() {
    let tdb = TestDb::new().await;
    let state = make_test_state(&tdb);
    let user = create_user(&tdb.db, "h10-edge@test.local", "pw123", false, None).await;
    let (_sid, token) = create_session_token(&tdb.db, user.id, None).await;
    let app = build_app(state.clone());

    let a1 = create_asset(&tdb.db, user.id, "edge1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(&tdb.db, user.id, "edge2.jpg", AssetVisibility::Timeline).await;

    let p1: String = sqlx::query_scalar("SELECT original_path FROM assets WHERE id = $1")
        .bind(a1.into_inner())
        .fetch_one(tdb.pool())
        .await
        .unwrap();
    state
        .storage
        .put_bytes(&StorageKey::parse(&p1).unwrap(), Bytes::from_static(b"EDGE1234"))
        .await
        .unwrap();
    sqlx::query("UPDATE assets SET file_size_in_bytes = 8 WHERE id = $1")
        .bind(a1.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    // PUT /assets/{id}
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PUT)
                .uri(format!("/assets/{a1}"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "isFavorite": true, "description": "updated desc", "rating": 5 })
                        .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let updated: AssetResponseDto = serde_json::from_slice(&body_bytes(resp).await).unwrap();
    assert!(updated.is_favorite);
    assert_eq!(updated.exif_info.unwrap().rating, Some(5));

    // GET /assets/{id}/original full & 416 unsatisfiable range
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}/original"))
                .header("authorization", format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_bytes(resp).await.as_ref(), b"EDGE1234");

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}/original"))
                .header("authorization", format!("Bearer {token}"))
                .header(header::RANGE, "bytes=999-1000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);

    // Shared link allow_download = false blocks /original and /download/archive
    let album_id = create_album(&tdb.db, user.id, "NoDL").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id, added_by_user_id) VALUES ($1, $2, $3)")
        .bind(album_id.into_inner())
        .bind(a1.into_inner())
        .bind(user.id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();
    let (sl_id, sl_key) = create_album_shared_link(&tdb.db, user.id, album_id).await;
    sqlx::query("UPDATE shared_links SET allow_download = false WHERE id = $1")
        .bind(sl_id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/assets/{a1}/original"))
                .header("x-immich-share-key", &sl_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // POST /download/info with albumId for owner
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/download/info")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "albumId": album_id }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(body_json(resp).await["totalSize"], 8);

    // Bulk DELETE /stacks
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/stacks")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "assetIds": [a1, a2] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let stack_id = body_json(resp).await["id"].as_str().unwrap().to_string();

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/stacks")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(json!({ "ids": [stack_id] }).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);

    // Force delete a1 & a2
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/assets")
                .header("authorization", format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "ids": [a1, a2], "force": true }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert!(state.storage.head(&StorageKey::parse(&p1).unwrap()).await.unwrap().is_none());

    tdb.cleanup().await;
}
