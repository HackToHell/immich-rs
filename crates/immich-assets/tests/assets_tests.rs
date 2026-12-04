use chrono::{Duration, TimeZone, Utc};
use immich_assets::{
    AssetMetadataUpsertItem, AssetService, AssetStatisticsFilter, AutoStackEngine,
    BulkUpdateAssetsDto, BulkUploadAction, BulkUploadCheckItem, BulkUploadReason, CopyAssetDto,
    CreateLibraryDto, FolderViewService, LibraryService, LibraryWatcher, PrimarySelectionStrategy,
    StackService, TimeBucketQuery, TimeBucketsQuery, TimelineService, TrashService, UpdateAssetDto,
    UpdateLibraryDto, UpsertAutoStackRuleDto, ValidateLibraryDto,
};
use immich_core::{
    ApiError, AssetFileType, AssetIngest, AssetOrder, AssetType, AssetVisibility, Clock,
    DomainEvent, JobName, PersonGroupId, StagedUpload, StorageKey, TagId,
};
use immich_db::JobQueue;
use immich_testkit::{
    create_album, create_album_shared_link, create_partner, create_user, FakeClock,
    RecordingEventBus, TestDb,
};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use sqlx::Row;
use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;

fn make_staged_upload(
    name: &str,
    content: &[u8],
    asset_type: AssetType,
    created_at: chrono::DateTime<Utc>,
) -> StagedUpload {
    let mut s1 = Sha1::new();
    s1.update(content);
    let sha1 = s1.finalize().to_vec();

    let mut s256 = Sha256::new();
    s256.update(content);
    let sha256 = s256.finalize().to_vec();

    StagedUpload {
        storage_key: StorageKey::parse(&format!("upload/test/{name}")).unwrap(),
        original_file_name: name.to_string(),
        mime_type: Some("image/jpeg".to_string()),
        asset_type,
        file_size_in_bytes: content.len() as i64,
        checksum_sha1: sha1,
        checksum_sha256: sha256,
        device_asset_id: format!("dev-{name}"),
        device_id: "ios-test-device".to_string(),
        file_created_at: created_at,
        file_modified_at: created_at,
        library_id: None,
        is_favorite: false,
        duration_ms: None,
        live_photo_video_id: None,
    }
}

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{prefix}_{}", Uuid::now_v7().simple()));
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

#[tokio::test]
async fn test_ingest_dedup_quota_and_transactional_jobs() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let clock = Arc::new(FakeClock::now_utc());
    let svc = AssetService::new(db.clone(), jobs.clone(), events.clone(), clock.clone());

    let user = create_user(db, "ingest@test.local", "pw", false, None).await;
    // Set user quota = 100 bytes
    sqlx::query("UPDATE users SET quota_size_in_bytes = 100 WHERE id = $1")
        .bind(user.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let principal = user.principal(false, clock.now());
    let payload_a = vec![42u8; 60];
    let staged_a = make_staged_upload("photo_a.jpg", &payload_a, AssetType::Image, clock.now());

    // 1. First ingest succeeds and increments quota_usage_in_bytes = 60
    let out1 = svc.ingest(&principal, staged_a.clone()).await.unwrap();
    assert_eq!(out1.status, "created");

    let used: i64 = sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
        .bind(user.id.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(used, 60);

    // Verify all 6 required jobs were transactionally enqueued
    let job_names: Vec<String> = sqlx::query_scalar("SELECT job_name FROM job_queue")
        .fetch_all(db.pool())
        .await
        .unwrap();
    for expected in [
        JobName::AssetExtractMetadata.as_str(),
        JobName::AssetGenerateThumbnails.as_str(),
        JobName::AssetDetectFaces.as_str(),
        JobName::SmartSearch.as_str(),
        JobName::Ocr.as_str(),
        JobName::WorkflowAssetTrigger.as_str(),
    ] {
        assert!(
            job_names.iter().any(|n| n == expected),
            "missing enqueued job {expected}; got {job_names:?}"
        );
    }

    // Verify DomainEvent::AssetUploaded published
    {
        let evs = events.events.read().unwrap();
        assert!(evs.iter().any(|e| matches!(
            e,
            DomainEvent::AssetUploaded { asset_id, owner_id }
                if *asset_id == out1.id && *owner_id == user.id
        )));
    }

    // 2. Duplicate SHA-1 ingest returns status = "duplicate" and does NOT increment quota
    let dup = svc.ingest(&principal, staged_a).await.unwrap();
    assert_eq!(dup.status, "duplicate");
    assert_eq!(dup.id, out1.id);

    let used_after_dup: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(used_after_dup, 60);

    // 3. Quota enforcement rejects upload exceeding remaining 40 bytes
    let payload_big = vec![99u8; 50];
    let staged_big = make_staged_upload("too_big.jpg", &payload_big, AssetType::Image, clock.now());
    let err = svc.ingest(&principal, staged_big).await.unwrap_err();
    assert!(matches!(err, ApiError::PayloadTooLarge(_)));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_bulk_upload_check_and_lifecycle_copy_metadata_files() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let clock = Arc::new(FakeClock::now_utc());
    let svc = AssetService::new(db.clone(), jobs.clone(), events.clone(), clock.clone());

    let user = create_user(db, "lifecycle@test.local", "pw", false, None).await;
    let p_unelevated = user.principal(false, clock.now());
    let p_elevated = user.principal(true, clock.now());

    let bytes1 = b"first-image-bytes";
    let bytes2 = b"second-image-bytes";
    let staged1 = make_staged_upload("one.jpg", bytes1, AssetType::Image, clock.now());
    let staged2 = make_staged_upload("two.jpg", bytes2, AssetType::Image, clock.now());
    let csum1_hex = hex::encode(&staged1.checksum_sha1);

    let res1 = svc.ingest(&p_unelevated, staged1).await.unwrap();
    let res2 = svc.ingest(&p_unelevated, staged2).await.unwrap();

    // bulk_upload_check: bytes1 -> reject(duplicate), fresh sha1 -> accept
    let mut fresh_sha1 = Sha1::new();
    fresh_sha1.update(b"brand-new-file");
    let fresh_hex = hex::encode(fresh_sha1.finalize());

    let check_res = svc
        .bulk_upload_check(
            &p_unelevated,
            &[
                BulkUploadCheckItem {
                    id: "dev-one.jpg".into(),
                    checksum: csum1_hex,
                },
                BulkUploadCheckItem {
                    id: "dev-fresh.jpg".into(),
                    checksum: fresh_hex,
                },
            ],
        )
        .await
        .unwrap();
    assert_eq!(check_res.len(), 2);
    assert_eq!(check_res[0].action, BulkUploadAction::Reject);
    assert_eq!(check_res[0].reason, Some(BulkUploadReason::Duplicate));
    assert_eq!(check_res[0].asset_id, Some(res1.id));
    assert_eq!(check_res[1].action, BulkUploadAction::Accept);
    assert_eq!(check_res[1].reason, None);

    // Metadata CRUD
    let m1 = svc
        .upsert_metadata(&p_unelevated, res1.id, "camera_profile", serde_json::json!({"mode": "vivid"}))
        .await
        .unwrap();
    assert_eq!(m1.key, "camera_profile");
    svc.bulk_upsert_metadata(
        &p_unelevated,
        res1.id,
        &[
            AssetMetadataUpsertItem {
                key: "k1".into(),
                value: serde_json::json!(1),
            },
            AssetMetadataUpsertItem {
                key: "k2".into(),
                value: serde_json::json!("two"),
            },
        ],
    )
    .await
    .unwrap();
    assert_eq!(svc.get_all_metadata(&p_unelevated, res1.id).await.unwrap().len(), 3);
    assert_eq!(
        svc.get_metadata_by_key(&p_unelevated, res1.id, "k2")
            .await
            .unwrap()
            .value,
        serde_json::json!("two")
    );

    // Update res1 favorite + description, put res1 in an album, then copy to res2
    svc.update_asset(
        &p_unelevated,
        res1.id,
        UpdateAssetDto {
            is_favorite: Some(true),
            description: Some("Sunset shot".into()),
            rating: Some(5),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let album_id = create_album(db, user.id, "Copy Album").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(album_id.into_inner())
        .bind(res1.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    svc.copy_asset(
        &p_unelevated,
        CopyAssetDto {
            source_id: res1.id,
            target_id: res2.id,
            albums: true,
            favorite: true,
            shared_links: true,
            stack: true,
            metadata: true,
        },
    )
    .await
    .unwrap();

    let copied = svc.get_asset(&p_unelevated, res2.id).await.unwrap();
    assert!(copied.is_favorite);
    assert_eq!(copied.exif_info.as_ref().unwrap().description, "Sunset shot");
    assert_eq!(copied.exif_info.as_ref().unwrap().rating, Some(5));
    assert_eq!(svc.get_all_metadata(&p_unelevated, res2.id).await.unwrap().len(), 3);

    let target_in_album: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM album_assets WHERE album_id = $1 AND asset_id = $2)",
    )
    .bind(album_id.into_inner())
    .bind(res2.id.into_inner())
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(target_in_album);

    // Delete metadata
    svc.delete_metadata(&p_unelevated, res1.id, "k1").await.unwrap();
    assert_eq!(
        svc.bulk_delete_metadata(&p_unelevated, res1.id, &["k2".into(), "camera_profile".into()])
            .await
            .unwrap(),
        2
    );

    // Asset files lookup & delete
    sqlx::query(
        "INSERT INTO asset_files (asset_id, type, path, file_size_in_bytes)
         VALUES ($1, 'thumbnail', 'thumbs/one.webp', 512)",
    )
    .bind(res1.id.into_inner())
    .execute(db.pool())
    .await
    .unwrap();
    let files = svc.list_asset_files(&p_unelevated, res1.id).await.unwrap();
    assert_eq!(files.len(), 1);
    let fetched = svc
        .get_asset_file(&p_unelevated, res1.id, AssetFileType::Thumbnail, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fetched.path, "thumbs/one.webp");
    let deleted_path = svc
        .delete_asset_file(&p_unelevated, res1.id, fetched.id)
        .await
        .unwrap();
    assert_eq!(deleted_path, "thumbs/one.webp");

    // Bulk lock routing via immich_db::lock_assets (must fail unelevated, succeed elevated & scrub album)
    let err_lock = svc
        .update_assets_bulk(
            &p_unelevated,
            BulkUpdateAssetsDto {
                ids: vec![res2.id],
                is_favorite: None,
                visibility: Some(AssetVisibility::Locked),
                date_time_original: None,
                latitude: None,
                longitude: None,
                rating: None,
                time_zone: None,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err_lock, ApiError::Forbidden(_)));

    svc.update_assets_bulk(
        &p_elevated,
        BulkUpdateAssetsDto {
            ids: vec![res2.id],
            is_favorite: None,
            visibility: Some(AssetVisibility::Locked),
            date_time_original: None,
            latitude: None,
            longitude: None,
            rating: None,
            time_zone: None,
        },
    )
    .await
    .unwrap();

    // Locked asset was scrubbed from album_assets by immich_db::lock_assets
    let locked_in_album: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM album_assets WHERE album_id = $1 AND asset_id = $2)",
    )
    .bind(album_id.into_inner())
    .bind(res2.id.into_inner())
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(!locked_in_album);

    // Statistics excludes locked by default
    let stats = svc
        .get_statistics(&p_unelevated, AssetStatisticsFilter::default())
        .await
        .unwrap();
    assert_eq!(stats.images, 1);
    assert_eq!(stats.total, 1);

    let locked_stats = svc
        .get_statistics(
            &p_elevated,
            AssetStatisticsFilter {
                visibility: Some(AssetVisibility::Locked),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(locked_stats.total, 1);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_trash_restore_empty_and_purge_with_quota_reclaim() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let clock = Arc::new(FakeClock::now_utc());
    let asset_svc = AssetService::new(db.clone(), jobs, events.clone(), clock.clone());
    let trash_svc = TrashService::new(db.clone(), events.clone(), clock.clone());

    let user = create_user(db, "trash@test.local", "pw", false, None).await;
    let p = user.principal(false, clock.now());

    let a1 = asset_svc
        .ingest(&p, make_staged_upload("t1.jpg", &[1u8; 100], AssetType::Image, clock.now()))
        .await
        .unwrap()
        .id;
    let a2 = asset_svc
        .ingest(&p, make_staged_upload("t2.jpg", &[2u8; 250], AssetType::Image, clock.now()))
        .await
        .unwrap()
        .id;
    let a3 = asset_svc
        .ingest(&p, make_staged_upload("t3.jpg", &[3u8; 400], AssetType::Image, clock.now()))
        .await
        .unwrap()
        .id;

    // Add derived asset_file on a2 to ensure storage_keys_to_purge includes it
    sqlx::query(
        "INSERT INTO asset_files (asset_id, type, path, file_size_in_bytes)
         VALUES ($1, 'preview', 'previews/t2_preview.webp', 32)",
    )
    .bind(a2.into_inner())
    .execute(db.pool())
    .await
    .unwrap();

    // Soft-delete a1 and a2
    let trashed = trash_svc.soft_delete_assets(&p, &[a1, a2]).await.unwrap();
    assert_eq!(trashed, 2);

    // Quota still 750 while in trash
    let used_trashed: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(used_trashed, 750);

    // Restore a1
    let restored = trash_svc.restore_assets(&p, &[a1]).await.unwrap();
    assert_eq!(restored, 1);

    // Empty trash permanently deletes a2, reclaims 250 bytes, and returns original + derived storage keys
    let empty_res = trash_svc.empty_trash(&p).await.unwrap();
    assert_eq!(empty_res.deleted_count, 1);
    assert_eq!(empty_res.freed_bytes, 250);
    assert!(empty_res
        .storage_keys_to_purge
        .contains(&"upload/test/t2.jpg".to_string()));
    assert!(empty_res
        .storage_keys_to_purge
        .contains(&"previews/t2_preview.webp".to_string()));

    let used_after_empty: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(used_after_empty, 500);

    // Test restore_all_trash & purge_expired_trash(30)
    trash_svc.soft_delete_assets(&p, &[a1, a3]).await.unwrap();
    assert_eq!(trash_svc.restore_all_trash(&p).await.unwrap(), 2);

    trash_svc.soft_delete_assets(&p, &[a3]).await.unwrap();
    // Advance FakeClock by 31 days
    clock.advance(Duration::days(31));
    let purged = trash_svc.purge_expired_trash(30).await.unwrap();
    assert_eq!(purged.deleted_count, 1);
    assert_eq!(purged.freed_bytes, 400);

    let used_final: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(used_final, 100);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_timeline_buckets_and_folder_view() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let jan = Utc.with_ymd_and_hms(2026, 1, 15, 10, 0, 0).unwrap();
    let feb = Utc.with_ymd_and_hms(2026, 2, 20, 12, 0, 0).unwrap();
    let clock = Arc::new(FakeClock::new(feb));

    let asset_svc = AssetService::new(db.clone(), jobs, events.clone(), clock.clone());
    let trash_svc = TrashService::new(db.clone(), events.clone(), clock.clone());
    let timeline_svc = TimelineService::new(db.clone(), clock.clone());
    let folder_svc = FolderViewService::new(db.clone());

    let owner = create_user(db, "tl_owner@test.local", "pw", false, None).await;
    let partner = create_user(db, "tl_partner@test.local", "pw", false, Some(owner.cluster_group_id)).await;
    create_partner(db, partner.id, owner.id, true).await;

    let p_owner = owner.principal(false, clock.now());
    let p_owner_elevated = owner.principal(true, clock.now());
    let p_partner = partner.principal(false, clock.now());

    // Jan active, Feb active, Feb trashed, Feb locked, Partner Feb active
    let mut s_jan = make_staged_upload("jan1.jpg", b"jan1", AssetType::Image, jan);
    s_jan.storage_key = StorageKey::parse("photos/2026/01/jan1.jpg").unwrap();
    let a_jan = asset_svc.ingest(&p_owner, s_jan).await.unwrap().id;

    let mut s_feb = make_staged_upload("feb1.jpg", b"feb1", AssetType::Image, feb);
    s_feb.storage_key = StorageKey::parse("photos/2026/02/feb1.jpg").unwrap();
    let _a_feb = asset_svc.ingest(&p_owner, s_feb).await.unwrap().id;

    let a_trashed = asset_svc
        .ingest(&p_owner, make_staged_upload("trash.jpg", b"trash", AssetType::Image, feb))
        .await
        .unwrap()
        .id;
    trash_svc.soft_delete_assets(&p_owner, &[a_trashed]).await.unwrap();

    let a_locked = asset_svc
        .ingest(&p_owner, make_staged_upload("secret.jpg", b"secret", AssetType::Image, feb))
        .await
        .unwrap()
        .id;
    immich_db::lock_assets(db, &p_owner_elevated, &[a_locked], clock.now())
        .await
        .unwrap();

    let _a_partner = asset_svc
        .ingest(&p_partner, make_staged_upload("partner.jpg", b"partner", AssetType::Image, feb))
        .await
        .unwrap()
        .id;

    // Default timeline buckets: excludes locked & trashed
    let buckets = timeline_svc
        .get_time_buckets(
            &p_owner,
            TimeBucketsQuery {
                order: Some(AssetOrder::Desc),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0].time_bucket, "2026-02-01T00:00:00.000Z");
    assert_eq!(buckets[0].count, 1);
    assert_eq!(buckets[1].time_bucket, "2026-01-01T00:00:00.000Z");
    assert_eq!(buckets[1].count, 1);

    // Even elevated owner does NOT see locked assets in default timeline buckets
    let buckets_elev_default = timeline_svc
        .get_time_buckets(&p_owner_elevated, TimeBucketsQuery::default())
        .await
        .unwrap();
    assert_eq!(buckets_elev_default[0].count, 1);

    // Locked buckets require elevation + explicit visibility = Locked
    assert!(timeline_svc
        .get_time_buckets(
            &p_owner,
            TimeBucketsQuery {
                visibility: Some(AssetVisibility::Locked),
                ..Default::default()
            },
        )
        .await
        .is_err());

    let locked_buckets = timeline_svc
        .get_time_buckets(
            &p_owner_elevated,
            TimeBucketsQuery {
                visibility: Some(AssetVisibility::Locked),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(locked_buckets.len(), 1);
    assert_eq!(locked_buckets[0].count, 1);

    // With partners
    let partner_buckets = timeline_svc
        .get_time_buckets(
            &p_owner,
            TimeBucketsQuery {
                with_partners: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(partner_buckets[0].count, 2);

    // Columnar get_time_bucket
    let col = timeline_svc
        .get_time_bucket(
            &p_owner,
            TimeBucketQuery {
                time_bucket: "2026-01-01T00:00:00.000Z".into(),
                filters: TimeBucketsQuery::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(col.id, vec![a_jan]);
    assert_eq!(col.is_image, vec![true]);

    // Shared link timeline respects album confinement & show_exif = false
    let album = create_album(db, owner.id, "Shared TL").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(album.into_inner())
        .bind(a_jan.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE asset_exif SET city = 'Oslo' WHERE asset_id = $1")
        .bind(a_jan.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let (link_id, _) = create_album_shared_link(db, owner.id, album).await;
    let link_principal = immich_core::Principal {
        user_id: owner.id,
        cluster_group_id: owner.cluster_group_id,
        is_admin: false,
        is_service_principal: false,
        session: None,
        api_key: None,
        shared_link: Some(immich_core::SharedLinkCtx {
            id: link_id,
            owner_id: owner.id,
            link_type: immich_core::SharedLinkType::Album,
            album_id: Some(album),
            smart_album_id: None,
            memory_id: None,
            allow_upload: false,
            allow_download: true,
            show_exif: false,
            show_people: false,
        }),
    };
    let sl_col = timeline_svc
        .get_time_bucket(
            &link_principal,
            TimeBucketQuery {
                time_bucket: "2026-01-01T00:00:00.000Z".into(),
                filters: TimeBucketsQuery::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(sl_col.id, vec![a_jan]);
    assert_eq!(sl_col.city, vec![None]);

    // FolderViewService: excludes locked & trashed
    let unique_paths = folder_svc.get_unique_original_paths(&p_owner).await.unwrap();
    assert_eq!(
        unique_paths,
        vec!["photos/2026/01".to_string(), "photos/2026/02".to_string()]
    );
    let jan_folder_assets = folder_svc
        .get_assets_by_original_path(&p_owner, "photos/2026/01")
        .await
        .unwrap();
    assert_eq!(jan_folder_assets.len(), 1);
    assert_eq!(jan_folder_assets[0].id, a_jan);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_external_library_scan_exclusions_offline_and_watcher() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let clock = Arc::new(FakeClock::now_utc());

    let asset_svc = AssetService::new(db.clone(), jobs.clone(), events.clone(), clock.clone());
    let lib_svc = LibraryService::with_system_clock(db.clone(), jobs.clone());

    let user = create_user(db, "lib@test.local", "pw", false, None).await;
    let p = user.principal(false, clock.now());

    let temp = TempDirGuard::new("immich_lib_test");
    let sub_keep = temp.path.join("vacation");
    let sub_skip = temp.path.join("raw_cache");
    std::fs::create_dir_all(&sub_keep).unwrap();
    std::fs::create_dir_all(&sub_skip).unwrap();

    let img1 = sub_keep.join("beach.jpg");
    let img2 = sub_keep.join("notes.txt"); // non-media skipped
    let img_excluded = sub_skip.join("thumb.jpg"); // excluded by glob
    let img_tmp = sub_keep.join("temp.tmp.jpg"); // excluded by glob

    std::fs::write(&img1, b"beach-jpeg-payload").unwrap();
    std::fs::write(&img2, b"not-an-image").unwrap();
    std::fs::write(&img_excluded, b"excluded-dir-jpeg").unwrap();
    std::fs::write(&img_tmp, b"excluded-tmp-jpeg").unwrap();

    // Create library
    let lib = lib_svc
        .create(
            &p,
            CreateLibraryDto {
                owner_id: None,
                name: "External Photos".into(),
                import_paths: vec![temp.path.to_string_lossy().into_owned()],
                exclusion_patterns: vec!["**/raw_cache/**".into(), "*.tmp.jpg".into()],
                is_read_only: true,
                watch_enabled: true,
            },
        )
        .await
        .unwrap();

    // Validate paths
    let val = lib_svc
        .validate_paths(&p, lib.id, ValidateLibraryDto::default())
        .await
        .unwrap();
    assert_eq!(val.import_paths.len(), 1);
    assert!(val.import_paths[0].is_valid);

    // Scan library -> imports ONLY beach.jpg with is_external = true
    let scan1 = lib_svc
        .scan_library(&p, lib.id, false, &asset_svc)
        .await
        .unwrap();
    assert_eq!(scan1.scanned, 1);
    assert_eq!(scan1.imported, 1);
    assert_eq!(scan1.duplicates, 0);
    assert_eq!(scan1.offline, 0);

    let is_ext: bool = sqlx::query_scalar("SELECT is_external FROM assets WHERE library_id = $1")
        .bind(lib.id.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert!(is_ext);

    let stats = lib_svc.statistics(&p, lib.id).await.unwrap();
    assert_eq!(stats.photos, 1);
    assert_eq!(stats.total, 1);

    // Remove beach.jpg and re-scan -> marked offline = 1
    std::fs::remove_file(&img1).unwrap();
    let scan2 = lib_svc
        .scan_library(&p, lib.id, false, &asset_svc)
        .await
        .unwrap();
    assert_eq!(scan2.offline, 1);

    let offline_flag: bool =
        sqlx::query_scalar("SELECT is_offline FROM assets WHERE library_id = $1")
            .bind(lib.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert!(offline_flag);

    // Update library & test LibraryWatcher
    let updated = lib_svc
        .update(
            &p,
            lib.id,
            UpdateLibraryDto {
                name: Some("Updated External".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(updated.name, "Updated External");

    let watcher = LibraryWatcher::start(db.clone(), jobs.clone()).unwrap();
    watcher
        .watch_library(
            lib.id,
            &[temp.path.to_string_lossy().into_owned()],
            &["**/raw_cache/**".into()],
        )
        .unwrap();

    // Trigger fs change inside watched directory
    std::fs::write(sub_keep.join("new_watch.jpg"), b"watch-trigger-bytes").unwrap();
    let mut found_sync_job = false;
    for _ in 0..30 {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM job_queue WHERE job_name = $1",
        )
        .bind(JobName::LibrarySyncFiles.as_str())
        .fetch_one(db.pool())
        .await
        .unwrap();
        if count > 0 {
            found_sync_job = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(found_sync_job, "LibraryWatcher should enqueue LibrarySyncFiles job on change");
    watcher.stop();

    // Delete library cleans up assets & quota
    lib_svc.delete(&p, lib.id).await.unwrap();
    assert!(lib_svc.get(&p, lib.id).await.is_err());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_manual_stacks_rejected_pairs_and_auto_stack_engine() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let base_time = Utc.with_ymd_and_hms(2026, 5, 10, 14, 0, 0).unwrap();
    let clock = Arc::new(FakeClock::new(base_time));

    let asset_svc = AssetService::new(db.clone(), jobs, events, clock.clone());
    let stack_svc = StackService::new(db.clone());
    let auto_engine = AutoStackEngine::new(db.clone());

    let user = create_user(db, "stacks@test.local", "pw", false, None).await;
    let p = user.principal(false, base_time);

    // 1. Mobile Edit pair: IMG_1234.JPG + IMG_E1234.JPG
    let orig = asset_svc
        .ingest(&p, make_staged_upload("IMG_1234.JPG", b"orig_1234", AssetType::Image, base_time))
        .await
        .unwrap()
        .id;
    let edit = asset_svc
        .ingest(
            &p,
            make_staged_upload(
                "IMG_E1234.JPG",
                b"edit_1234",
                AssetType::Image,
                base_time + Duration::seconds(2),
            ),
        )
        .await
        .unwrap()
        .id;

    // 2. RAW + JPEG pair: DSC_0001.NEF + DSC_0001.JPG
    let raw_id = asset_svc
        .ingest(
            &p,
            make_staged_upload(
                "DSC_0001.NEF",
                b"raw_nef_larger_data_bytes",
                AssetType::Image,
                base_time + Duration::minutes(5),
            ),
        )
        .await
        .unwrap()
        .id;
    let jpg_id = asset_svc
        .ingest(
            &p,
            make_staged_upload(
                "DSC_0001.JPG",
                b"jpg_data",
                AssetType::Image,
                base_time + Duration::minutes(5) + Duration::milliseconds(200),
            ),
        )
        .await
        .unwrap()
        .id;
    sqlx::query("UPDATE assets SET width = 4000, height = 3000 WHERE id = ANY($1)")
        .bind(&[raw_id.into_inner(), jpg_id.into_inner()][..])
        .execute(db.pool())
        .await
        .unwrap();

    // 3. Burst photos: 3 shots within 500ms each, same camera, close phash, plus 1 outlier far phash
    let burst_t = base_time + Duration::hours(1);
    let mut burst_ids = Vec::new();
    for (idx, ph) in [(0i64, 0x00FF_00FF_00FF_00FFi64), (1, 0x00FF_00FF_00FF_00FE), (2, 0x00FF_00FF_00FF_00FC)] {
        let id = asset_svc
            .ingest(
                &p,
                make_staged_upload(
                    &format!("BURST_{idx}.JPG"),
                    format!("burst-bytes-{idx}").as_bytes(),
                    AssetType::Image,
                    burst_t + Duration::milliseconds(idx * 400),
                ),
            )
            .await
            .unwrap()
            .id;
        sqlx::query("UPDATE assets SET phash = $2, width = 3000, height = 2000 WHERE id = $1")
            .bind(id.into_inner())
            .bind(ph)
            .execute(db.pool())
            .await
            .unwrap();
        sqlx::query("UPDATE asset_exif SET make = 'Sony', model = 'A7IV' WHERE asset_id = $1")
            .bind(id.into_inner())
            .execute(db.pool())
            .await
            .unwrap();
        burst_ids.push(id);
    }

    // Outlier: same camera & time, but Hamming distance 32 (> max_phash_distance 10) -> must NOT stack
    let outlier = asset_svc
        .ingest(
            &p,
            make_staged_upload(
                "BURST_OUTLIER.JPG",
                b"outlier-bytes",
                AssetType::Image,
                burst_t + Duration::milliseconds(1000),
            ),
        )
        .await
        .unwrap()
        .id;
    sqlx::query("UPDATE assets SET phash = $2 WHERE id = $1")
        .bind(outlier.into_inner())
        .bind(0xFFFF_FFFF_0000_0000u64 as i64)
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE asset_exif SET make = 'Sony', model = 'A7IV' WHERE asset_id = $1")
        .bind(outlier.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // Configure auto-stack rule: edited_first so IMG_E1234.JPG wins primary
    let rule = auto_engine
        .upsert_rule(
            &p,
            UpsertAutoStackRuleDto {
                id: None,
                name: "Default Auto Stack".into(),
                enabled: true,
                burst_window_ms: 2000,
                max_total_span_ms: 10000,
                max_phash_distance: 8,
                min_clip_similarity: 0.92,
                stack_mobile_edits: true,
                stack_raw_jpeg: true,
                primary_selection: PrimarySelectionStrategy::EditedFirst,
            },
        )
        .await
        .unwrap();
    assert_eq!(auto_engine.list_rules(&p).await.unwrap().len(), 1);

    // Run auto-stack
    let run1 = auto_engine.run_auto_stack(user.id).await.unwrap();
    assert_eq!(run1.stacks_created, 3, "expected mobile_edit, raw_jpeg, and burst stacks");
    assert_eq!(run1.assets_stacked, 7);

    // Verify mobile edit stack chose IMG_E1234.JPG as primary
    let stacks = stack_svc.search_stacks(&p, None).await.unwrap();
    let mobile_stack = stacks
        .iter()
        .find(|s| s.stack_reason.as_deref() == Some("mobile_edit"))
        .unwrap();
    assert_eq!(mobile_stack.primary_asset_id, edit);
    assert_eq!(mobile_stack.assets.len(), 2);

    // Verify burst stack has 3 assets and excluded outlier
    let burst_stack = stacks
        .iter()
        .find(|s| s.stack_reason.as_deref() == Some("burst"))
        .unwrap();
    assert_eq!(burst_stack.assets.len(), 3);
    assert!(!burst_stack.assets.iter().any(|a| a.id == outlier));

    // Manual unstack: remove burst_ids[0] from burst_stack -> records rejected pairs!
    stack_svc
        .remove_asset_from_stack(&p, burst_stack.id, burst_ids[0])
        .await
        .unwrap();

    // Update primary on remaining 2-asset burst stack
    let updated_burst = stack_svc
        .update_stack(&p, burst_stack.id, burst_ids[2])
        .await
        .unwrap();
    assert_eq!(updated_burst.primary_asset_id, burst_ids[2]);

    // Manually delete mobile_stack -> records (orig, edit) in stack_rejected_pairs
    stack_svc.delete_stack(&p, mobile_stack.id).await.unwrap();

    // Re-running auto-stack MUST NEVER re-stack (orig, edit) OR re-attach burst_ids[0]!
    let run2 = auto_engine.run_auto_stack(user.id).await.unwrap();
    assert_eq!(run2.stacks_created, 0);

    let orig_stack_after: Option<Uuid> =
        sqlx::query_scalar("SELECT stack_id FROM assets WHERE id = $1")
            .bind(orig.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(orig_stack_after, None);

    let burst0_stack_after: Option<Uuid> =
        sqlx::query_scalar("SELECT stack_id FROM assets WHERE id = $1")
            .bind(burst_ids[0].into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(burst0_stack_after, None);

    // Manual create_stack works even if previously rejected? Yes, manual stacking explicitly creates a stack!
    let manual = stack_svc
        .create_stack(&p, vec![orig, outlier])
        .await
        .unwrap();
    assert!(!manual.auto_stacked);
    assert_eq!(manual.primary_asset_id, orig);
    assert_eq!(manual.assets.len(), 2);

    // Cleanup rule
    auto_engine.delete_rule(&p, rule.id).await.unwrap();
    assert!(auto_engine.list_rules(&p).await.unwrap().is_empty());

    // Keep Row import used if needed or clean up
    let _: i64 = sqlx::query("SELECT COUNT(*) AS c FROM stack_rejected_pairs WHERE owner_id = $1")
        .bind(user.id.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap()
        .get("c");

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_autostack_max_span_exif_id_and_raw_first() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let base = Utc.with_ymd_and_hms(2026, 6, 1, 9, 0, 0).unwrap();
    let clock = Arc::new(FakeClock::new(base));

    let asset_svc = AssetService::new(db.clone(), jobs, events, clock.clone());
    let stack_svc = StackService::new(db.clone());
    let auto_engine = AutoStackEngine::new(db.clone());

    let user = create_user(db, "autostack2@test.local", "pw", false, None).await;
    let p = user.principal(false, base);

    // EXIF auto_stack_id pair
    let ex1 = asset_svc
        .ingest(&p, make_staged_upload("A1.JPG", b"ex1", AssetType::Image, base))
        .await
        .unwrap()
        .id;
    let ex2 = asset_svc
        .ingest(
            &p,
            make_staged_upload("A2.JPG", b"ex2", AssetType::Image, base + Duration::seconds(30)),
        )
        .await
        .unwrap()
        .id;
    sqlx::query("UPDATE asset_exif SET auto_stack_id = 'burst-uid-42' WHERE asset_id = ANY($1)")
        .bind(&[ex1.into_inner(), ex2.into_inner()][..])
        .execute(db.pool())
        .await
        .unwrap();

    // Burst chain test: 4 shots separated by 900ms each -> span 0, 900, 1800, 2700ms.
    // With burst_window_ms = 1200 and max_total_span_ms = 2000, shots 0,1,2 stack (<=2000ms), shot 3 does NOT chain!
    let bt = base + Duration::hours(1);
    let mut chain_ids = Vec::new();
    for i in 0..4i64 {
        let id = asset_svc
            .ingest(
                &p,
                make_staged_upload(
                    &format!("CHAIN_{i}.JPG"),
                    format!("chain-{i}").as_bytes(),
                    AssetType::Image,
                    bt + Duration::milliseconds(i * 900),
                ),
            )
            .await
            .unwrap()
            .id;
        sqlx::query("UPDATE assets SET phash = 123456 WHERE id = $1")
            .bind(id.into_inner())
            .execute(db.pool())
            .await
            .unwrap();
        chain_ids.push(id);
    }

    // RAW + JPEG with RawFirst strategy
    let rt = base + Duration::hours(2);
    let raw = asset_svc
        .ingest(&p, make_staged_upload("P100.ARW", b"raw-arw", AssetType::Image, rt))
        .await
        .unwrap()
        .id;
    let jpg = asset_svc
        .ingest(&p, make_staged_upload("P100.JPG", b"raw-jpg", AssetType::Image, rt))
        .await
        .unwrap()
        .id;

    auto_engine
        .upsert_rule(
            &p,
            UpsertAutoStackRuleDto {
                id: None,
                name: "Span Cap + RawFirst".into(),
                enabled: true,
                burst_window_ms: 1200,
                max_total_span_ms: 2000,
                max_phash_distance: 4,
                min_clip_similarity: 0.92,
                stack_mobile_edits: true,
                stack_raw_jpeg: true,
                primary_selection: PrimarySelectionStrategy::RawFirst,
            },
        )
        .await
        .unwrap();

    let res = auto_engine.run_auto_stack(user.id).await.unwrap();
    assert_eq!(res.stacks_created, 3);

    let stacks = stack_svc.search_stacks(&p, None).await.unwrap();
    let exif_stack = stacks
        .iter()
        .find(|s| s.stack_reason.as_deref() == Some("exif_auto_stack_id"))
        .unwrap();
    assert_eq!(exif_stack.assets.len(), 2);

    let raw_stack = stacks
        .iter()
        .find(|s| s.stack_reason.as_deref() == Some("raw_jpeg"))
        .unwrap();
    assert_eq!(raw_stack.primary_asset_id, raw);
    assert!(raw_stack.assets.iter().any(|a| a.id == jpg));

    let burst_stack = stacks
        .iter()
        .find(|s| s.stack_reason.as_deref() == Some("burst"))
        .unwrap();
    assert_eq!(burst_stack.assets.len(), 3);
    assert!(!burst_stack.assets.iter().any(|a| a.id == chain_ids[3]));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_timeline_person_tag_album_and_with_stacked_filters() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let t0 = Utc.with_ymd_and_hms(2026, 7, 15, 8, 0, 0).unwrap();
    let clock = Arc::new(FakeClock::new(t0));

    let asset_svc = AssetService::new(db.clone(), jobs, events, clock.clone());
    let timeline_svc = TimelineService::new(db.clone(), clock.clone());
    let stack_svc = StackService::new(db.clone());

    let user = create_user(db, "tl_filters@test.local", "pw", false, None).await;
    let other = create_user(db, "tl_other@test.local", "pw", false, None).await;
    let p = user.principal(false, t0);

    let a1 = asset_svc
        .ingest(&p, make_staged_upload("s1.jpg", b"s1", AssetType::Image, t0))
        .await
        .unwrap()
        .id;
    let a2 = asset_svc
        .ingest(&p, make_staged_upload("s2.jpg", b"s2", AssetType::Image, t0))
        .await
        .unwrap()
        .id;
    stack_svc.create_stack(&p, vec![a1, a2]).await.unwrap();

    // Default with_stacked = None hides stack child (count = 1); with_stacked = true shows both (count = 2)
    let b_collapsed = timeline_svc
        .get_time_buckets(&p, TimeBucketsQuery::default())
        .await
        .unwrap();
    assert_eq!(b_collapsed[0].count, 1);

    let b_expanded = timeline_svc
        .get_time_buckets(
            &p,
            TimeBucketsQuery {
                with_stacked: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(b_expanded[0].count, 2);

    // Person filter (with cluster_group access check)
    let person_id = PersonGroupId::new();
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
        .bind(person_id.into_inner())
        .bind(user.cluster_group_id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO asset_faces (asset_id, person_group_id, image_width, image_height, bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2)
         VALUES ($1, $2, 100, 100, 0, 0, 50, 50)",
    )
    .bind(a1.into_inner())
    .bind(person_id.into_inner())
    .execute(db.pool())
    .await
    .unwrap();

    let b_person = timeline_svc
        .get_time_buckets(
            &p,
            TimeBucketsQuery {
                person_id: Some(person_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(b_person[0].count, 1);

    // Other user in different cluster group cannot probe person_id
    let p_other = other.principal(false, t0);
    assert!(timeline_svc
        .get_time_buckets(
            &p_other,
            TimeBucketsQuery {
                person_id: Some(person_id),
                ..Default::default()
            },
        )
        .await
        .is_err());

    // Hierarchical tag filter via tag_closure
    let parent_tag = TagId::new();
    let child_tag = TagId::new();
    sqlx::query("INSERT INTO tags (id, user_id, value) VALUES ($1, $2, 'Travel'), ($3, $2, 'Travel/Japan')")
        .bind(parent_tag.into_inner())
        .bind(user.id.into_inner())
        .bind(child_tag.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO tag_closure (ancestor_id, descendant_id, depth) VALUES ($1, $1, 0), ($2, $2, 0), ($1, $2, 1)",
    )
    .bind(parent_tag.into_inner())
    .bind(child_tag.into_inner())
    .execute(db.pool())
    .await
    .unwrap();
    sqlx::query("INSERT INTO tag_assets (tag_id, asset_id) VALUES ($1, $2)")
        .bind(child_tag.into_inner())
        .bind(a1.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let b_tag = timeline_svc
        .get_time_buckets(
            &p,
            TimeBucketsQuery {
                tag_id: Some(parent_tag),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(b_tag[0].count, 1);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_library_symlink_safety_and_modified_rehash() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let jobs = JobQueue::new(db.clone());
    let events = Arc::new(RecordingEventBus::default());
    let clock = Arc::new(FakeClock::now_utc());

    let asset_svc = AssetService::new(db.clone(), jobs.clone(), events, clock.clone());
    let lib_svc = LibraryService::with_system_clock(db.clone(), jobs);
    let user = create_user(db, "libsym@test.local", "pw", false, None).await;
    let p = user.principal(false, clock.now());

    let lib_root = TempDirGuard::new("immich_lib_root");
    let outside = TempDirGuard::new("immich_outside");
    let outside_img = outside.path.join("secret_outside.jpg");
    std::fs::write(&outside_img, b"outside-data").unwrap();

    let inside_img = lib_root.path.join("inside.jpg");
    std::fs::write(&inside_img, b"v1-data").unwrap();

    #[cfg(unix)]
    {
        let escape_link = lib_root.path.join("escape.jpg");
        std::os::unix::fs::symlink(&outside_img, &escape_link).unwrap();
    }

    let lib = lib_svc
        .create(
            &p,
            CreateLibraryDto {
                owner_id: None,
                name: "Symlink Safe Lib".into(),
                import_paths: vec![lib_root.path.to_string_lossy().into_owned()],
                exclusion_patterns: vec![],
                is_read_only: true,
                watch_enabled: false,
            },
        )
        .await
        .unwrap();

    let scan1 = lib_svc.scan_library(&p, lib.id, false, &asset_svc).await.unwrap();
    assert_eq!(scan1.imported, 1, "only inside.jpg should be imported, symlink escape rejected");
    assert_eq!(scan1.scanned, 1);

    // Modify inside.jpg on disk and force-refresh -> updates size & checksum
    std::fs::write(&inside_img, b"v2-longer-data-payload").unwrap();
    let scan2 = lib_svc.scan_library(&p, lib.id, true, &asset_svc).await.unwrap();
    assert_eq!(scan2.updated, 1);

    let size_after: i64 =
        sqlx::query_scalar("SELECT file_size_in_bytes FROM assets WHERE library_id = $1")
            .bind(lib.id.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert_eq!(size_after, b"v2-longer-data-payload".len() as i64);

    tdb.cleanup().await;
}
