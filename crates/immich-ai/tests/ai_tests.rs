use async_trait::async_trait;
use bytes::Bytes;
use chrono::{TimeZone, Utc};
use immich_ai::{
    AiModelRegistryService, AiTaskStatus, DistanceMetric, DuplicateDetectionOptions,
    DuplicateDetectionService, DuplicateResolutionAction, EmbeddingAndHybridSearchService,
    EmbeddingModality, EmbeddingTask, FaceClusteringService, ImmichMlHttpClient, MlClientConfig,
    ObjectDetectionInput, OcrAndCaptionService, SmartMemoryGenerator, SmartMemoryOptions,
    UpsertAiModelRequest,
};
use immich_core::search::{EnumFilterAssetVisibility, SearchFilter, SearchFilterBranch};
use immich_core::{
    AiModelId, ApiError, ApiResult, AssetId, AssetStatus, AssetVisibility, DetectedFaceOutput,
    EmbeddingSpaceId, MemoryType, MlClient, OcrBoxOutput, TimeoutPolicy, VlmCaptionOutput,
    DEFAULT_CLIP_SPACE_ID, DEFAULT_FACE_SPACE_ID,
};
use immich_testkit::{
    create_asset, create_cluster_group, create_partner, create_user, StubMlClient, TestDb,
};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use uuid::Uuid;

const DEFAULT_CLIP_MODEL_ID: Uuid = Uuid::from_u128(0x01900000_0000_7000_8000_000000000101);
const DEFAULT_FACE_MODEL_ID: Uuid = Uuid::from_u128(0x01900000_0000_7000_8000_000000000104);
const DEFAULT_VLM_MODEL_ID: Uuid = Uuid::from_u128(0x01900000_0000_7000_8000_000000000106);

fn unit_basis_vec(dims: usize, index: usize) -> Vec<f32> {
    let mut v = vec![0.0_f32; dims];
    v[index % dims] = 1.0;
    v
}

fn near_vec(dims: usize, base_idx: usize, perturb_idx: usize, perturb_weight: f32) -> Vec<f32> {
    let mut v = vec![0.0_f32; dims];
    v[base_idx % dims] = 1.0;
    v[perturb_idx % dims] += perturb_weight;
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
    for x in &mut v {
        *x /= norm;
    }
    v
}

/// Deterministic keyword-mapped ML client for Hybrid RRF tests.
struct KeywordMlClient {
    query_map: HashMap<String, Vec<f32>>,
}

#[async_trait]
impl MlClient for KeywordMlClient {
    async fn encode_image(
        &self,
        _space_id: EmbeddingSpaceId,
        image_bytes: Bytes,
    ) -> ApiResult<Vec<f32>> {
        Ok(StubMlClient::deterministic_vec(&image_bytes, 512))
    }

    async fn encode_text(&self, _space_id: EmbeddingSpaceId, text: &str) -> ApiResult<Vec<f32>> {
        if let Some(v) = self.query_map.get(text) {
            return Ok(v.clone());
        }
        Ok(StubMlClient::deterministic_vec(text.as_bytes(), 512))
    }

    async fn detect_faces(
        &self,
        _image_bytes: Bytes,
        _min_score: f32,
    ) -> ApiResult<Vec<DetectedFaceOutput>> {
        Ok(Vec::new())
    }

    async fn extract_ocr(
        &self,
        _image_bytes: Bytes,
        _min_score: f32,
    ) -> ApiResult<Vec<OcrBoxOutput>> {
        Ok(Vec::new())
    }

    async fn generate_caption(&self, _image_bytes: Bytes) -> ApiResult<VlmCaptionOutput> {
        Ok(VlmCaptionOutput {
            caption: "stub".into(),
            detailed_description: "stub".into(),
            scene_tags: vec![],
            mood: None,
            aesthetic_score: None,
        })
    }
}

async fn spawn_mock_ml_server<F>(handler: F) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>)
where
    F: Fn(String) -> (u16, String, u64) + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_clone = counter.clone();
    let handler = Arc::new(handler);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let counter = counter_clone.clone();
            let handler = handler.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut tmp = [0u8; 2048];
                let mut header_end = None;
                let mut content_len = 0usize;

                loop {
                    let n = match socket.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => n,
                    };
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let hdr = String::from_utf8_lossy(&buf[..pos]);
                        for line in hdr.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(hend) = header_end
                        && buf.len() >= hend + content_len
                    {
                        break;
                    }
                }

                counter.fetch_add(1, Ordering::SeqCst);
                let body_str = String::from_utf8_lossy(&buf).into_owned();
                let (status, resp_body, delay_ms) = handler(body_str);
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                let reason = match status {
                    200 => "OK",
                    500 => "Internal Server Error",
                    _ => "Error",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                    resp_body.len()
                );
                let _ = socket.write_all(resp.as_bytes()).await;
            });
        }
    });

    (format!("http://{addr}"), counter, handle)
}

#[tokio::test]
async fn test_registry_dynamic_embedding_space_and_zero_downtime_activation() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let registry = AiModelRegistryService::new(db.clone());
    let search = EmbeddingAndHybridSearchService::new(db.clone(), Arc::new(StubMlClient));

    let owner = create_user(db, "reg@test.local", "pw", false, None).await;
    let asset = create_asset(db, owner.id, "photo.jpg", AssetVisibility::Timeline).await;

    // Seeded active clip & face spaces exist
    let active_clip = registry
        .get_active_embedding_space(EmbeddingTask::Clip)
        .await
        .unwrap();
    assert_eq!(active_clip.id, DEFAULT_CLIP_SPACE_ID);
    assert_eq!(active_clip.dimensions, 512);

    // Create new 768-d embedding space + LIST partition + HNSW expression index
    let siglip = registry
        .create_embedding_space(
            "siglip-so400m-768",
            EmbeddingTask::Clip,
            768,
            DistanceMetric::Cosine,
        )
        .await
        .unwrap();
    assert!(!siglip.is_active);
    assert_eq!(siglip.dimensions, 768);

    // Verify partition exists in pg_inherits
    let clean_id = siglip.id.into_inner().to_string().replace('-', "_");
    let expected_part = format!("asset_embeddings_sp_{clean_id}");
    let part_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_class WHERE relname = $1 AND relkind = 'r')",
    )
    .bind(&expected_part)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(part_exists, "partition {expected_part} must exist");

    // Verify HNSW index exists on the partition
    let expected_idx = format!("idx_hnsw_{clean_id}");
    let idx_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE tablename = $1 AND indexname = $2)",
    )
    .bind(&expected_part)
    .bind(&expected_idx)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(idx_exists, "HNSW index {expected_idx} must exist");

    // Register model for the new space
    let siglip_model = registry
        .upsert_ai_model(UpsertAiModelRequest {
            embedding_space_id: Some(siglip.id),
            task: "clip_visual".into(),
            model_name: "ViT-SO400M-14-SigLIP".into(),
            model_version: "v2".into(),
            provider: "immich-ml".into(),
            is_active: true,
            config: serde_json::json!({ "dims": 768 }),
        })
        .await
        .unwrap();

    // Dimension validation rejects 512-d vector for 768-d space
    let wrong_vec = unit_basis_vec(512, 0);
    assert!(search
        .store_asset_embedding(
            asset,
            siglip.id,
            siglip_model.id,
            EmbeddingModality::Image,
            0,
            &wrong_vec,
        )
        .await
        .is_err());

    // Valid 768-d vector succeeds
    let valid_vec = unit_basis_vec(768, 3);
    search
        .store_asset_embedding(
            asset,
            siglip.id,
            siglip_model.id,
            EmbeddingModality::Image,
            0,
            &valid_vec,
        )
        .await
        .unwrap();

    // Zero-downtime atomic swap of active space
    let swapped = registry.activate_embedding_space(siglip.id).await.unwrap();
    assert!(swapped.is_active);
    let old_space = registry
        .get_embedding_space(DEFAULT_CLIP_SPACE_ID)
        .await
        .unwrap();
    assert!(!old_space.is_active);
    let active_now = registry
        .get_active_embedding_space(EmbeddingTask::Clip)
        .await
        .unwrap();
    assert_eq!(active_now.id, siglip.id);

    // Deleting active space is rejected; deleting inactive space succeeds
    assert!(registry.delete_embedding_space(siglip.id).await.is_err());

    // Track per-asset, per-model AI state transitions
    let s1 = registry
        .track_asset_ai_state(asset, "clip_visual", siglip_model.id, AiTaskStatus::Running, None)
        .await
        .unwrap();
    assert_eq!(s1.attempts, 1);
    let s2 = registry
        .track_asset_ai_state(
            asset,
            "clip_visual",
            siglip_model.id,
            AiTaskStatus::Failed,
            Some("transient"),
        )
        .await
        .unwrap();
    assert_eq!(s2.attempts, 2);
    assert_eq!(s2.last_error.as_deref(), Some("transient"));
    let s3 = registry
        .track_asset_ai_state(
            asset,
            "clip_visual",
            siglip_model.id,
            AiTaskStatus::Completed,
            None,
        )
        .await
        .unwrap();
    assert_eq!(s3.status, "completed");
    assert!(s3.completed_at.is_some());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_ml_http_client_protocol_failover_circuit_breaker_and_timeout() {
    // 1) Failover + multipart /predict protocol verification
    let (bad_url, bad_hits, h_bad) = spawn_mock_ml_server(|_| (500, "down".into(), 0)).await;
    let (good_url, good_hits, h_good) = spawn_mock_ml_server(|req_body| {
        if req_body.contains("vlm-caption") {
            let body = serde_json::json!({
                "vlm-caption": {
                    "caption": "Red kayak on alpine lake",
                    "detailedDescription": "A red kayak floating on clear mountain water",
                    "sceneTags": ["lake", "kayak"],
                    "mood": "calm",
                    "aestheticScore": 0.91
                }
            })
            .to_string();
            (200, body, 0)
        } else if req_body.contains("\"ocr\"") {
            let body = serde_json::json!({
                "ocr": {
                    "box": [1.0, 2.0, 10.0, 2.0, 10.0, 8.0, 1.0, 8.0],
                    "boxScore": [0.95],
                    "textScore": [0.92],
                    "text": ["HELLO WORLD"],
                    "language": ["en"]
                }
            })
            .to_string();
            (200, body, 0)
        } else if req_body.contains("facial-recognition") {
            let body = serde_json::json!({
                "imageWidth": 800,
                "imageHeight": 600,
                "facial-recognition": [
                    {
                        "boundingBox": { "x1": 10, "y1": 20, "x2": 110, "y2": 120 },
                        "score": 0.99,
                        "embedding": [0.1, 0.2, 0.3, 0.4]
                    }
                ]
            })
            .to_string();
            (200, body, 0)
        } else {
            let body = serde_json::json!({
                "clip": [0.5, 0.5, 0.5, 0.5]
            })
            .to_string();
            (200, body, 0)
        }
    })
    .await;

    let client = ImmichMlHttpClient::new(
        vec![bad_url, good_url],
        TimeoutPolicy::default(),
        MlClientConfig {
            max_concurrent_requests: 2,
            circuit_breaker_threshold: 2,
            circuit_breaker_cooldown: Duration::from_secs(30),
            ..MlClientConfig::default()
        },
    )
    .unwrap();

    let emb_img = client
        .encode_image(DEFAULT_CLIP_SPACE_ID, Bytes::from_static(b"jpeg-bytes"))
        .await
        .unwrap();
    assert_eq!(emb_img, vec![0.5, 0.5, 0.5, 0.5]);
    assert_eq!(bad_hits.load(Ordering::SeqCst), 1);
    assert_eq!(good_hits.load(Ordering::SeqCst), 1);

    let emb_txt = client
        .encode_text(DEFAULT_CLIP_SPACE_ID, "alpine lake")
        .await
        .unwrap();
    assert_eq!(emb_txt.len(), 4);

    let faces = client
        .detect_faces(Bytes::from_static(b"face-img"), 0.7)
        .await
        .unwrap();
    assert_eq!(faces.len(), 1);
    assert_eq!(faces[0].image_width, 800);
    assert_eq!(faces[0].embedding, vec![0.1, 0.2, 0.3, 0.4]);

    let ocr = client
        .extract_ocr(Bytes::from_static(b"doc-img"), 0.5)
        .await
        .unwrap();
    assert_eq!(ocr.len(), 1);
    assert_eq!(ocr[0].text, "HELLO WORLD");

    let cap = client
        .generate_caption(Bytes::from_static(b"lake-img"))
        .await
        .unwrap();
    assert_eq!(cap.caption, "Red kayak on alpine lake");

    h_bad.abort();
    h_good.abort();

    // 2) Circuit breaker trips after threshold consecutive failures
    let (fail_url, fail_hits, h_fail) = spawn_mock_ml_server(|_| (500, "err".into(), 0)).await;
    let cb_client = ImmichMlHttpClient::new(
        vec![fail_url],
        TimeoutPolicy::default(),
        MlClientConfig {
            circuit_breaker_threshold: 2,
            circuit_breaker_cooldown: Duration::from_secs(60),
            ..MlClientConfig::default()
        },
    )
    .unwrap();

    assert!(cb_client
        .encode_text(DEFAULT_CLIP_SPACE_ID, "q1")
        .await
        .is_err());
    assert!(cb_client
        .encode_text(DEFAULT_CLIP_SPACE_ID, "q2")
        .await
        .is_err());
    assert_eq!(fail_hits.load(Ordering::SeqCst), 2);

    // 3rd call must be short-circuited without hitting the server
    let third = cb_client.encode_text(DEFAULT_CLIP_SPACE_ID, "q3").await;
    assert!(matches!(third, Err(ApiError::ServiceUnavailable(_))));
    assert_eq!(fail_hits.load(Ordering::SeqCst), 2);
    h_fail.abort();

    // 3) Request timeout enforcement
    let (slow_url, _, h_slow) = spawn_mock_ml_server(|_| (200, "{}".into(), 300)).await;
    let timeouts = TimeoutPolicy {
        ml_request_ms: 50,
        ..TimeoutPolicy::default()
    };
    let slow_client =
        ImmichMlHttpClient::new(vec![slow_url], timeouts, MlClientConfig::default()).unwrap();
    let timed_out = slow_client
        .encode_text(DEFAULT_CLIP_SPACE_ID, "slow")
        .await;
    assert!(matches!(timed_out, Err(ApiError::Timeout(_))));
    h_slow.abort();
}

#[tokio::test]
async fn test_hybrid_rrf_search_multiframe_ocr_vlm_and_locked_vault() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let cg = create_cluster_group(db, Some("CG")).await;
    let owner = create_user(db, "hybrid_owner@test.local", "pw", false, Some(cg)).await;
    let partner = create_user(db, "hybrid_partner@test.local", "pw", false, Some(cg)).await;
    create_partner(db, owner.id, partner.id, true).await;

    let sunset_vec = unit_basis_vec(512, 0);
    let close_sunset_vec = near_vec(512, 0, 1, 0.25);
    let orthogonal_vec = unit_basis_vec(512, 10);

    let mut query_map = HashMap::new();
    query_map.insert("golden sunset".to_string(), sunset_vec.clone());
    let ml: Arc<dyn MlClient> = Arc::new(KeywordMlClient { query_map });

    let search = EmbeddingAndHybridSearchService::new(db.clone(), ml);
    let ocr_cap = OcrAndCaptionService::new(db.clone());
    let clip_model = AiModelId::from_uuid(DEFAULT_CLIP_MODEL_ID);
    let vlm_model = AiModelId::from_uuid(DEFAULT_VLM_MODEL_ID);

    // 1. Asset matching BOTH dense CLIP and VLM caption -> highest RRF score
    let a_both = create_asset(db, owner.id, "beach.jpg", AssetVisibility::Timeline).await;
    search
        .store_asset_embedding(
            a_both,
            DEFAULT_CLIP_SPACE_ID,
            clip_model,
            EmbeddingModality::Image,
            0,
            &sunset_vec,
        )
        .await
        .unwrap();
    ocr_cap
        .save_caption(
            a_both,
            vlm_model,
            &VlmCaptionOutput {
                caption: "Golden sunset over calm ocean".into(),
                detailed_description: "Warm golden sunset light".into(),
                scene_tags: vec!["sunset".into(), "ocean".into()],
                mood: Some("serene".into()),
                aesthetic_score: Some(0.92),
            },
            Some(0.05),
        )
        .await
        .unwrap();

    // 2. Multi-frame video with 2 keyframe embeddings -> must appear only ONCE (DISTINCT ON asset_id)
    let a_video = create_asset(db, owner.id, "clip.mp4", AssetVisibility::Timeline).await;
    search
        .store_asset_embedding(
            a_video,
            DEFAULT_CLIP_SPACE_ID,
            clip_model,
            EmbeddingModality::VideoKeyframe,
            0,
            &orthogonal_vec,
        )
        .await
        .unwrap();
    search
        .store_asset_embedding(
            a_video,
            DEFAULT_CLIP_SPACE_ID,
            clip_model,
            EmbeddingModality::VideoKeyframe,
            5000,
            &close_sunset_vec,
        )
        .await
        .unwrap();

    // 3. Asset matching ONLY via OCR lexical branch
    let a_ocr = create_asset(db, owner.id, "receipt.jpg", AssetVisibility::Timeline).await;
    search
        .store_asset_embedding(
            a_ocr,
            DEFAULT_CLIP_SPACE_ID,
            clip_model,
            EmbeddingModality::Image,
            0,
            &orthogonal_vec,
        )
        .await
        .unwrap();
    ocr_cap
        .save_ocr(
            a_ocr,
            &[OcrBoxOutput {
                x1: 0.0,
                y1: 0.0,
                x2: 100.0,
                y2: 0.0,
                x3: 100.0,
                y3: 20.0,
                x4: 0.0,
                y4: 20.0,
                box_score: 0.95,
                text_score: 0.94,
                text: "Golden Sunset Bistro Receipt".into(),
                language: Some("en".into()),
            }],
        )
        .await
        .unwrap();

    // 4. LOCKED asset matching dense + OCR + VLM -> MUST NEVER leak unless PIN-elevated + explicit filter!
    let a_locked = create_asset(db, owner.id, "vault_sunset.jpg", AssetVisibility::Locked).await;
    search
        .store_asset_embedding(
            a_locked,
            DEFAULT_CLIP_SPACE_ID,
            clip_model,
            EmbeddingModality::Image,
            0,
            &sunset_vec,
        )
        .await
        .unwrap();
    ocr_cap
        .save_caption(
            a_locked,
            vlm_model,
            &VlmCaptionOutput {
                caption: "Golden sunset secret".into(),
                detailed_description: "Golden sunset".into(),
                scene_tags: vec!["sunset".into()],
                mood: None,
                aesthetic_score: Some(0.99),
            },
            None,
        )
        .await
        .unwrap();
    ocr_cap
        .save_ocr(
            a_locked,
            &[OcrBoxOutput {
                x1: 0.0,
                y1: 0.0,
                x2: 50.0,
                y2: 0.0,
                x3: 50.0,
                y3: 10.0,
                x4: 0.0,
                y4: 10.0,
                box_score: 0.99,
                text_score: 0.99,
                text: "Golden Sunset".into(),
                language: Some("en".into()),
            }],
        )
        .await
        .unwrap();

    let empty_filter = SearchFilter::default();

    // Un-elevated owner: gets a_both (#1), a_video (deduplicated!), a_ocr, NEVER a_locked
    let hits = search
        .hybrid_smart_search(
            &owner.principal(false, now),
            "golden sunset",
            &empty_filter,
            None,
            10,
            0,
            now,
        )
        .await
        .unwrap();

    let hit_ids: Vec<AssetId> = hits.iter().map(|(id, _)| *id).collect();
    assert_eq!(hit_ids[0], a_both, "both dense+lexical match must rank first");
    assert!(hit_ids.contains(&a_video));
    assert!(hit_ids.contains(&a_ocr));
    assert!(!hit_ids.contains(&a_locked), "locked asset must never leak");
    assert_eq!(
        hit_ids.iter().filter(|&&id| id == a_video).count(),
        1,
        "multi-frame video must be deduplicated"
    );

    // Offset pagination check
    let page2 = search
        .hybrid_smart_search(
            &owner.principal(false, now),
            "golden sunset",
            &empty_filter,
            None,
            1,
            1,
            now,
        )
        .await
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].0, hit_ids[1]);

    // Partner (even PIN-elevated) never sees owner's locked asset
    let partner_hits = search
        .hybrid_smart_search(
            &partner.principal(true, now),
            "golden sunset",
            &empty_filter,
            None,
            10,
            0,
            now,
        )
        .await
        .unwrap();
    assert!(!partner_hits.iter().any(|(id, _)| *id == a_locked));

    // PIN-elevated owner with explicit visibility = Locked sees ONLY a_locked
    let locked_filter = SearchFilter {
        root: SearchFilterBranch {
            visibility: Some(EnumFilterAssetVisibility {
                eq: Some(AssetVisibility::Locked),
                ..Default::default()
            }),
            ..Default::default()
        },
        or: None,
    };
    let vault_hits = search
        .hybrid_smart_search(
            &owner.principal(true, now),
            "golden sunset",
            &locked_filter,
            None,
            10,
            0,
            now,
        )
        .await
        .unwrap();
    assert_eq!(vault_hits.len(), 1);
    assert_eq!(vault_hits[0].0, a_locked);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_cluster_group_face_clustering_merge_and_undo_ledger() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let cg = create_cluster_group(db, Some("Household")).await;
    let alice = create_user(db, "alice_f@test.local", "pw", false, Some(cg)).await;
    let bob = create_user(db, "bob_f@test.local", "pw", false, Some(cg)).await;
    let outsider = create_user(db, "outsider@test.local", "pw", false, None).await;

    let svc = FaceClusteringService::new(db.clone());
    let model_id = AiModelId::from_uuid(DEFAULT_FACE_MODEL_ID);

    let vec_person_a1 = unit_basis_vec(512, 0);
    let vec_person_a2 = near_vec(512, 0, 1, 0.1);
    let vec_person_b = unit_basis_vec(512, 5);
    let vec_noise = unit_basis_vec(512, 20);

    let make_face = |emb: Vec<f32>| DetectedFaceOutput {
        x1: 10,
        y1: 10,
        x2: 110,
        y2: 110,
        image_width: 400,
        image_height: 400,
        score: 0.97,
        embedding: emb,
    };

    // Alice has 2 faces of Person A + 1 locked face of Person A; Bob has 2 faces of Person A
    let a1 = create_asset(db, alice.id, "a1.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(db, alice.id, "a2.jpg", AssetVisibility::Timeline).await;
    let a_locked = create_asset(db, alice.id, "a_locked.jpg", AssetVisibility::Locked).await;
    let b1 = create_asset(db, bob.id, "b1.jpg", AssetVisibility::Timeline).await;
    let b2 = create_asset(db, bob.id, "b2.jpg", AssetVisibility::Timeline).await;

    let f_a1 = svc
        .store_detected_faces(a1, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_a1.clone())])
        .await
        .unwrap()[0];
    let f_a2 = svc
        .store_detected_faces(a2, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_a2.clone())])
        .await
        .unwrap()[0];
    let f_locked = svc
        .store_detected_faces(a_locked, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_a1.clone())])
        .await
        .unwrap()[0];
    let f_b1 = svc
        .store_detected_faces(b1, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_a1.clone())])
        .await
        .unwrap()[0];
    let f_b2 = svc
        .store_detected_faces(b2, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_a2.clone())])
        .await
        .unwrap()[0];

    // Also 2 faces of Person B (< min_faces=3 initially) + 1 noise face
    let pb1 = create_asset(db, alice.id, "pb1.jpg", AssetVisibility::Timeline).await;
    let pb2 = create_asset(db, bob.id, "pb2.jpg", AssetVisibility::Timeline).await;
    let pn = create_asset(db, alice.id, "noise.jpg", AssetVisibility::Timeline).await;
    let f_pb1 = svc
        .store_detected_faces(pb1, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_b.clone())])
        .await
        .unwrap()[0];
    let f_pb2 = svc
        .store_detected_faces(pb2, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_b.clone())])
        .await
        .unwrap()[0];
    let f_noise = svc
        .store_detected_faces(pn, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_noise)])
        .await
        .unwrap()[0];

    let res1 = svc
        .cluster_group_faces(cg, DEFAULT_FACE_SPACE_ID, 0.25, 3)
        .await
        .unwrap();
    assert_eq!(res1.new_clusters, 1);
    assert_eq!(res1.clustered_faces, 4);
    assert_eq!(res1.noise_faces, 3);

    // Locked face remains unassigned
    let locked_pg: Option<Uuid> =
        sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
            .bind(f_locked.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(locked_pg, None);

    // Alice and Bob's 4 faces share one person_group_id
    let pg_a: Uuid = sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
        .bind(f_a1.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    for fid in [f_a2, f_b1, f_b2] {
        let pg: Uuid = sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
            .bind(fid.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
        assert_eq!(pg, pg_a);
    }

    // Both Alice and Bob got person_profiles rows for pg_a
    let profile_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM person_profiles WHERE person_group_id = $1 AND owner_id = ANY($2)",
    )
    .bind(pg_a)
    .bind(vec![alice.id.into_inner(), bob.id.into_inner()])
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(profile_count, 2);

    // Centroid exists with sample_count = 4
    let (_centroid, sample_count) = svc
        .get_centroid(pg_a.into(), DEFAULT_FACE_SPACE_ID)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sample_count, 4);

    // Add a 5th face matching Person A -> assigned to existing centroid
    let a3 = create_asset(db, alice.id, "a3.jpg", AssetVisibility::Timeline).await;
    svc.store_detected_faces(a3, DEFAULT_FACE_SPACE_ID, model_id, &[make_face(vec_person_a1.clone())])
        .await
        .unwrap();
    let res2 = svc
        .cluster_group_faces(cg, DEFAULT_FACE_SPACE_ID, 0.25, 3)
        .await
        .unwrap();
    assert_eq!(res2.assigned_to_existing, 1);
    assert_eq!(res2.new_clusters, 0);

    // Cluster Person B with min_faces = 2
    let res3 = svc
        .cluster_group_faces(cg, DEFAULT_FACE_SPACE_ID, 0.25, 2)
        .await
        .unwrap();
    assert_eq!(res3.new_clusters, 1);
    let pg_b: Uuid = sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
        .bind(f_pb1.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_ne!(pg_a, pg_b);

    // Create a 3rd person_group pg_c for partial-reassignment undo test
    let pg_c = Uuid::now_v7();
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
        .bind(pg_c)
        .bind(cg.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // Give pg_b a profile name so we verify profile snapshot restoration on undo
    sqlx::query("UPDATE person_profiles SET name = 'Person Beta' WHERE owner_id = $1 AND person_group_id = $2")
        .bind(alice.id.into_inner())
        .bind(pg_b)
        .execute(db.pool())
        .await
        .unwrap();

    // Cross-cluster-group merge must be rejected
    assert!(svc
        .merge_person_groups(&outsider.principal(false, now), pg_a.into(), &[pg_b.into()])
        .await
        .is_err());

    // Self-merge must be rejected
    assert!(svc
        .merge_person_groups(&alice.principal(false, now), pg_a.into(), &[pg_a.into()])
        .await
        .is_err());

    // Merge pg_b into pg_a
    let merge = svc
        .merge_person_groups(&alice.principal(false, now), pg_a.into(), &[pg_b.into()])
        .await
        .unwrap();
    assert_eq!(merge.moved_faces, 2);
    let merge_id = merge.merge_ids[0];

    // Manually reassign f_pb2 away from pg_a to pg_c AFTER the merge
    sqlx::query("UPDATE asset_faces SET person_group_id = $1 WHERE id = $2")
        .bind(pg_c)
        .bind(f_pb2.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // Undo merge: restores ONLY f_pb1 (still assigned to target pg_a), leaves f_pb2 on pg_c!
    let undo = svc
        .undo_merge(&alice.principal(false, now), merge_id)
        .await
        .unwrap();
    assert_eq!(undo.restored_faces, 1);

    let pg_of_pb1: Uuid = sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
        .bind(f_pb1.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    let pg_of_pb2: Uuid = sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
        .bind(f_pb2.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(pg_of_pb1, pg_b);
    assert_eq!(pg_of_pb2, pg_c, "reassigned face must NOT be reverted by undo");

    let restored_name: String = sqlx::query_scalar(
        "SELECT name FROM person_profiles WHERE owner_id = $1 AND person_group_id = $2",
    )
    .bind(alice.id.into_inner())
    .bind(pg_b)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(restored_name, "Person Beta");

    // Noise face stays unassigned
    let noise_pg: Option<Uuid> =
        sqlx::query_scalar("SELECT person_group_id FROM asset_faces WHERE id = $1")
            .bind(f_noise.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(noise_pg, None);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_ocr_and_vlm_caption_and_detections_persistence() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;

    let user = create_user(db, "ocr@test.local", "pw", false, None).await;
    let asset = create_asset(db, user.id, "sign.jpg", AssetVisibility::Timeline).await;

    let svc = OcrAndCaptionService::new(db.clone());
    let vlm_model = AiModelId::from_uuid(DEFAULT_VLM_MODEL_ID);

    let ocr_rows = svc
        .save_ocr(
            asset,
            &[
                OcrBoxOutput {
                    x1: 1.0,
                    y1: 2.0,
                    x2: 50.0,
                    y2: 2.0,
                    x3: 50.0,
                    y3: 12.0,
                    x4: 1.0,
                    y4: 12.0,
                    box_score: 0.95,
                    text_score: 0.91,
                    text: "EXIT".into(),
                    language: Some("en".into()),
                },
                OcrBoxOutput {
                    x1: 1.0,
                    y1: 20.0,
                    x2: 60.0,
                    y2: 20.0,
                    x3: 60.0,
                    y3: 30.0,
                    x4: 1.0,
                    y4: 30.0,
                    box_score: 0.93,
                    text_score: 0.89,
                    text: "NORTH".into(),
                    language: Some("en".into()),
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(ocr_rows.len(), 2);
    assert_eq!(
        svc.get_ocr_text(asset).await.unwrap().as_deref(),
        Some("EXIT NORTH")
    );
    assert_eq!(svc.get_asset_ocr(asset).await.unwrap().len(), 2);

    // Clearing OCR removes ocr_search row
    svc.save_ocr(asset, &[]).await.unwrap();
    assert_eq!(svc.get_ocr_text(asset).await.unwrap(), None);

    // Caption + blur score + object detections
    let cap = svc
        .save_caption(
            asset,
            vlm_model,
            &VlmCaptionOutput {
                caption: "Green highway exit sign".into(),
                detailed_description: "Highway exit sign reading EXIT NORTH".into(),
                scene_tags: vec!["highway".into(), "sign".into()],
                mood: Some("neutral".into()),
                aesthetic_score: Some(0.65),
            },
            Some(0.12),
        )
        .await
        .unwrap();
    assert_eq!(cap.blur_score, Some(0.12));
    assert_eq!(svc.get_asset_captions(asset).await.unwrap().len(), 1);

    let dets = svc
        .save_detections(
            asset,
            vlm_model,
            &[ObjectDetectionInput {
                label: "traffic sign".into(),
                confidence: 0.96,
                x1: 0.1,
                y1: 0.1,
                x2: 0.8,
                y2: 0.6,
            }],
        )
        .await
        .unwrap();
    assert_eq!(dets.len(), 1);
    assert_eq!(svc.get_asset_detections(asset).await.unwrap().len(), 1);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_duplicate_detection_dismiss_and_resolve() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;

    let user = create_user(db, "dup@test.local", "pw", false, None).await;
    let clip_model = AiModelId::from_uuid(DEFAULT_CLIP_MODEL_ID);
    let search = EmbeddingAndHybridSearchService::new(db.clone(), Arc::new(StubMlClient));
    let dups = DuplicateDetectionService::new(db.clone());

    let d1 = create_asset(db, user.id, "d1.jpg", AssetVisibility::Timeline).await;
    let d2 = create_asset(db, user.id, "d2.jpg", AssetVisibility::Timeline).await;
    let d3 = create_asset(db, user.id, "d3.jpg", AssetVisibility::Timeline).await;
    let d_unique = create_asset(db, user.id, "unique.jpg", AssetVisibility::Timeline).await;
    let d_locked = create_asset(db, user.id, "locked.jpg", AssetVisibility::Locked).await;

    let vec_same = unit_basis_vec(512, 0);
    let vec_diff = unit_basis_vec(512, 7);

    search
        .store_asset_embedding(d1, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &vec_same)
        .await
        .unwrap();
    search
        .store_asset_embedding(d2, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &vec_same)
        .await
        .unwrap();
    search
        .store_asset_embedding(d_unique, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &vec_diff)
        .await
        .unwrap();
    search
        .store_asset_embedding(d_locked, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &vec_same)
        .await
        .unwrap();

    // pHash connects d1 (0b0) and d3 (0b11 -> Hamming distance 2)
    sqlx::query("UPDATE assets SET phash = 0 WHERE id = $1")
        .bind(d1.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE assets SET phash = 3 WHERE id = $1")
        .bind(d3.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE assets SET phash = $1 WHERE id = $2")
        .bind(0x0F0F_0F0F_0F0F_0F0F_i64)
        .bind(d_unique.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE assets SET phash = 0 WHERE id = $1")
        .bind(d_locked.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let groups = dups
        .detect_duplicates(user.id, DuplicateDetectionOptions::default())
        .await
        .unwrap();
    assert_eq!(groups.len(), 1);
    let group_ids: Vec<AssetId> = groups[0].assets.iter().map(|a| a.asset_id).collect();
    assert_eq!(group_ids.len(), 3);
    assert!(group_ids.contains(&d1));
    assert!(group_ids.contains(&d2));
    assert!(group_ids.contains(&d3));
    assert!(!group_ids.contains(&d_locked));

    // Dismissing prevents re-grouping on subsequent detect runs
    dups.dismiss_duplicate(user.id, groups[0].duplicate_id)
        .await
        .unwrap();
    assert!(dups.list_duplicates(user.id).await.unwrap().is_empty());

    let after_dismiss = dups
        .detect_duplicates(user.id, DuplicateDetectionOptions::default())
        .await
        .unwrap();
    assert!(after_dismiss.is_empty());

    // Resolve duplicates with Trash
    let e1 = create_asset(db, user.id, "e1.jpg", AssetVisibility::Timeline).await;
    let e2 = create_asset(db, user.id, "e2.jpg", AssetVisibility::Timeline).await;
    let vec_e = unit_basis_vec(512, 15);
    search
        .store_asset_embedding(e1, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &vec_e)
        .await
        .unwrap();
    search
        .store_asset_embedding(e2, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &vec_e)
        .await
        .unwrap();

    let e_groups = dups
        .detect_duplicates(user.id, DuplicateDetectionOptions::default())
        .await
        .unwrap();
    assert_eq!(e_groups.len(), 1);
    let trashed_count = dups
        .resolve_duplicates(
            user.id,
            e_groups[0].duplicate_id,
            e1,
            DuplicateResolutionAction::Trash,
        )
        .await
        .unwrap();
    assert_eq!(trashed_count, 1);

    let e2_status: String = sqlx::query_scalar("SELECT status FROM assets WHERE id = $1")
        .bind(e2.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(e2_status, AssetStatus::Trashed.as_str());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_smart_memory_generator_all_types_mmr_scoping_and_idempotency() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc.with_ymd_and_hms(2026, 12, 2, 12, 0, 0).unwrap();

    let cg = create_cluster_group(db, Some("Fam")).await;
    let owner = create_user(db, "mem_owner@test.local", "pw", false, Some(cg)).await;
    let other = create_user(db, "mem_other@test.local", "pw", false, Some(cg)).await;

    let search = EmbeddingAndHybridSearchService::new(db.clone(), Arc::new(StubMlClient));
    let ocr_cap = OcrAndCaptionService::new(db.clone());
    let faces = FaceClusteringService::new(db.clone());
    let clip_model = AiModelId::from_uuid(DEFAULT_CLIP_MODEL_ID);
    let vlm_model = AiModelId::from_uuid(DEFAULT_VLM_MODEL_ID);
    let face_model = AiModelId::from_uuid(DEFAULT_FACE_MODEL_ID);

    // Helper to set asset local_date_time and optional GPS
    async fn set_time_gps(
        pool: &sqlx::PgPool,
        aid: AssetId,
        ts: chrono::DateTime<Utc>,
        gps: Option<(f64, f64, &str, &str)>,
    ) {
        sqlx::query("UPDATE assets SET local_date_time = $2, file_created_at = $2 WHERE id = $1")
            .bind(aid.into_inner())
            .bind(ts)
            .execute(pool)
            .await
            .unwrap();
        if let Some((lat, lon, city, country)) = gps {
            sqlx::query(
                "UPDATE asset_exif SET latitude = $2, longitude = $3, city = $4, country = $5 WHERE asset_id = $1",
            )
            .bind(aid.into_inner())
            .bind(lat)
            .bind(lon)
            .bind(city)
            .bind(country)
            .execute(pool)
            .await
            .unwrap();
        }
    }

    // 1. On This Day (2024-12-02) + locked + trashed + other user exclusions
    let otd1 = create_asset(db, owner.id, "otd_2024.jpg", AssetVisibility::Timeline).await;
    set_time_gps(db.pool(), otd1, Utc.with_ymd_and_hms(2024, 12, 2, 10, 0, 0).unwrap(), None).await;

    let otd_locked = create_asset(db, owner.id, "otd_locked.jpg", AssetVisibility::Locked).await;
    set_time_gps(db.pool(), otd_locked, Utc.with_ymd_and_hms(2024, 12, 2, 11, 0, 0).unwrap(), None).await;

    let otd_trashed = create_asset(db, owner.id, "otd_trashed.jpg", AssetVisibility::Timeline).await;
    set_time_gps(db.pool(), otd_trashed, Utc.with_ymd_and_hms(2024, 12, 2, 12, 0, 0).unwrap(), None).await;
    sqlx::query("UPDATE assets SET status = 'trashed', deleted_at = now() WHERE id = $1")
        .bind(otd_trashed.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let otd_other = create_asset(db, other.id, "otd_other.jpg", AssetVisibility::Timeline).await;
    set_time_gps(db.pool(), otd_other, Utc.with_ymd_and_hms(2024, 12, 2, 13, 0, 0).unwrap(), None).await;

    // 2. Named people (Alice + Bob), Alice birthday = Dec 2, co-occurring on 3 owner timeline assets
    let pg_alice = Uuid::now_v7();
    let pg_bob = Uuid::now_v7();
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $3), ($2, $3)")
        .bind(pg_alice)
        .bind(pg_bob)
        .bind(cg.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name, birth_date)
         VALUES ($1, $2, $4, 'Alice', '1995-12-02'),
                ($1, $3, $4, 'Bob', NULL)",
    )
    .bind(owner.id.into_inner())
    .bind(pg_alice)
    .bind(pg_bob)
    .bind(cg.into_inner())
    .execute(db.pool())
    .await
    .unwrap();

    // 3. Home assets in Oslo (6 photos) + Trip in Tokyo (4 photos) + Event burst (5 photos in 1h)
    for i in 0..6 {
        let h = create_asset(db, owner.id, &format!("home_{i}.jpg"), AssetVisibility::Timeline).await;
        set_time_gps(
            db.pool(),
            h,
            Utc.with_ymd_and_hms(2026, 3, 10 + i as u32, 12, 0, 0).unwrap(),
            Some((59.9139, 10.7522, "Oslo", "Norway")),
        )
        .await;
    }

    let mut trip_ids = Vec::new();
    for i in 0..4 {
        let t = create_asset(db, owner.id, &format!("tokyo_{i}.jpg"), AssetVisibility::Timeline).await;
        set_time_gps(
            db.pool(),
            t,
            Utc.with_ymd_and_hms(2026, 5, 1 + i as u32, 14, 0, 0).unwrap(),
            Some((35.6762 + i as f64 * 0.005, 139.6503, "Tokyo", "Japan")),
        )
        .await;
        trip_ids.push(t);
    }

    // Event burst (5 photos within 40 minutes) + Alice & Bob on first 3 of them
    let face_stub = DetectedFaceOutput {
        x1: 0,
        y1: 0,
        x2: 50,
        y2: 50,
        image_width: 200,
        image_height: 200,
        score: 0.99,
        embedding: unit_basis_vec(512, 0),
    };
    for i in 0..5 {
        let ev = create_asset(db, owner.id, &format!("party_{i}.jpg"), AssetVisibility::Timeline).await;
        set_time_gps(
            db.pool(),
            ev,
            Utc.with_ymd_and_hms(2026, 10, 15, 19, i as u32 * 8, 0).unwrap(),
            Some((59.9139, 10.7522, "Oslo", "Norway")),
        )
        .await;
        if i < 3 {
            let fids = faces
                .store_detected_faces(
                    ev,
                    DEFAULT_FACE_SPACE_ID,
                    face_model,
                    &[face_stub.clone(), face_stub.clone()],
                )
                .await
                .unwrap();
            sqlx::query("UPDATE asset_faces SET person_group_id = $1 WHERE id = $2")
                .bind(pg_alice)
                .bind(fids[0].into_inner())
                .execute(db.pool())
                .await
                .unwrap();
            sqlx::query("UPDATE asset_faces SET person_group_id = $1 WHERE id = $2")
                .bind(pg_bob)
                .bind(fids[1].into_inner())
                .execute(db.pool())
                .await
                .unwrap();
        }
    }

    // Locked asset with Alice & Bob must NOT leak into birthday or people_together
    let locked_faces = faces
        .store_detected_faces(
            otd_locked,
            DEFAULT_FACE_SPACE_ID,
            face_model,
            std::slice::from_ref(&face_stub),
        )
        .await
        .unwrap();
    sqlx::query("UPDATE asset_faces SET person_group_id = $1 WHERE id = $2")
        .bind(pg_alice)
        .bind(locked_faces[0].into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // 4. Summer 2026 assets for MMR diversity test:
    // s1 & s2 are nearly identical (cosine sim ~0.999) with aesthetic 0.98 and 0.97
    // s3 is visually distinct (orthogonal) with aesthetic 0.90
    // With mmr_lambda = 0.5, s1 is picked #1, and s3 must beat s2 for #2!
    let s1 = create_asset(db, owner.id, "summer_1.jpg", AssetVisibility::Timeline).await;
    let s2 = create_asset(db, owner.id, "summer_2_dup.jpg", AssetVisibility::Timeline).await;
    let s3 = create_asset(db, owner.id, "summer_3_diverse.jpg", AssetVisibility::Timeline).await;
    set_time_gps(db.pool(), s1, Utc.with_ymd_and_hms(2026, 7, 10, 12, 0, 0).unwrap(), None).await;
    set_time_gps(db.pool(), s2, Utc.with_ymd_and_hms(2026, 7, 10, 12, 1, 0).unwrap(), None).await;
    set_time_gps(db.pool(), s3, Utc.with_ymd_and_hms(2026, 7, 20, 15, 0, 0).unwrap(), None).await;

    let v_same_1 = unit_basis_vec(512, 1);
    let v_same_2 = near_vec(512, 1, 2, 0.01);
    let v_diff = unit_basis_vec(512, 9);

    search
        .store_asset_embedding(s1, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &v_same_1)
        .await
        .unwrap();
    search
        .store_asset_embedding(s2, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &v_same_2)
        .await
        .unwrap();
    search
        .store_asset_embedding(s3, DEFAULT_CLIP_SPACE_ID, clip_model, EmbeddingModality::Image, 0, &v_diff)
        .await
        .unwrap();

    for (aid, score) in [(s1, 0.98_f32), (s2, 0.97_f32), (s3, 0.90_f32)] {
        ocr_cap
            .save_caption(
                aid,
                vlm_model,
                &VlmCaptionOutput {
                    caption: "Summer".into(),
                    detailed_description: "Summer".into(),
                    scene_tags: vec!["summer".into()],
                    mood: None,
                    aesthetic_score: Some(score),
                },
                None,
            )
            .await
            .unwrap();
    }

    let opts = SmartMemoryOptions {
        enable_trips: true,
        recap_year: Some(2026),
        recap_min_assets: 3,
        mmr_lambda: 0.5,
        ..SmartMemoryOptions::default()
    };

    let mem_gen = SmartMemoryGenerator::new(db.clone());
    let run1 = mem_gen.generate_for_owner(owner.id, now, &opts).await.unwrap();

    // Assert every memory type was generated
    assert!(run1.iter().any(|m| m.memory_type == MemoryType::OnThisDay));
    assert!(run1.iter().any(|m| m.memory_type == MemoryType::Birthday));
    assert!(run1.iter().any(|m| m.memory_type == MemoryType::Trip));
    assert!(run1.iter().any(|m| m.memory_type == MemoryType::Event));
    assert!(run1
        .iter()
        .any(|m| m.memory_type == MemoryType::PeopleTogether));
    assert!(run1
        .iter()
        .any(|m| m.memory_type == MemoryType::YearInReview));
    let summer = run1
        .iter()
        .find(|m| m.memory_type == MemoryType::SeasonRecap && m.dedup_key == "season_recap:2026:summer")
        .expect("summer season_recap generated");

    // MMR diversity check: [s1, s3, s2]
    assert_eq!(summer.asset_ids, vec![s1, s3, s2]);

    // Strict owner/locked/trashed isolation across ALL memories
    for m in &run1 {
        assert!(!m.asset_ids.contains(&otd_locked));
        assert!(!m.asset_ids.contains(&otd_trashed));
        assert!(!m.asset_ids.contains(&otd_other));
        assert!(m.data.get("title").is_none(), "must use structured localizable JSON, not baked title prose");
    }

    // Trip contains the Tokyo assets
    let trip = run1
        .iter()
        .find(|m| m.memory_type == MemoryType::Trip)
        .unwrap();
    assert_eq!(trip.data["city"], "Tokyo");
    assert_eq!(trip.asset_ids.len(), 4);

    // Dedup idempotency check: second run produces identical IDs and row count
    let count_before: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM memories WHERE owner_id = $1")
            .bind(owner.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();

    let run2 = mem_gen.generate_for_owner(owner.id, now, &opts).await.unwrap();
    let count_after: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM memories WHERE owner_id = $1")
            .bind(owner.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();

    assert_eq!(count_before, count_after);
    assert_eq!(run1.len(), run2.len());
    for (a, b) in run1.iter().zip(run2.iter()) {
        assert_eq!(a.id, b.id);
        assert_eq!(a.dedup_key, b.dedup_key);
    }

    tdb.cleanup().await;
}
