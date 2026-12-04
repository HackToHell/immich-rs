use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use immich_config::{AppConfig, ConfigHandle, RateLimitConfig, SystemConfigDto};
use immich_core::{
    ApiError, AssetId, AssetType, IntegrityReportType, StorageBackend, StorageKey, TimeoutPolicy,
};
use immich_db::JobQueue;
use immich_storage::{
    format_repr_digest_sha256, normalize_prefix, parse_repr_digest_sha256, sha1_bytes,
    sha256_array, sha256_bytes, ArchiveBuilder, ArchiveEntry, InitiateUploadRequest,
    IntegrityScanner, LocalFsBackend, MigrationOutcome, ResumableUploadService, S3StorageBackend,
    StorageTemplateMigrator, UploadProtocol, UploadSessionStatus,
};
use immich_testkit::{
    create_album, create_album_shared_link, create_user, FakeClock, MemoryStorage, TestDb,
};
use object_store::memory::InMemory;
use std::io::{Cursor, Read};
use std::path::PathBuf;
use std::sync::Arc;
use uuid::Uuid;
use zip::ZipArchive;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{prefix}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn make_config_handle(media_location: PathBuf, max_open_shared_uploads: i64) -> ConfigHandle {
    let app = AppConfig {
        media_location,
        rate_limits: RateLimitConfig {
            shared_link_max_open_uploads: max_open_shared_uploads,
            ..RateLimitConfig::default()
        },
        ..AppConfig::default()
    };
    ConfigHandle::new(app, SystemConfigDto::default())
}

#[tokio::test]
async fn local_fs_atomic_write_range_copy_delete_list_and_traversal_rejection() {
    let root_guard = TempDirGuard::new("immich-storage-local");
    let outside_guard = TempDirGuard::new("immich-storage-outside");

    let outside_file = outside_guard.path().join("secret.txt");
    std::fs::write(&outside_file, b"TOP_SECRET").expect("write outside file");

    let backend = LocalFsBackend::new(root_guard.path().to_path_buf(), TimeoutPolicy::default())
        .expect("init LocalFsBackend");

    // 1. Traversal rejection at StorageKey::parse level
    assert!(matches!(
        StorageKey::parse("../escape.txt"),
        Err(ApiError::BadRequest(_))
    ));
    assert!(matches!(
        StorageKey::parse("/etc/passwd"),
        Err(ApiError::BadRequest(_))
    ));
    assert!(matches!(
        StorageKey::parse("a\\b\\c"),
        Err(ApiError::BadRequest(_))
    ));
    assert!(matches!(
        StorageKey::parse("a/./b"),
        Err(ApiError::BadRequest(_))
    ));

    // 2. Atomic write + read + SHA-256 + no leftover temp files
    let key = StorageKey::parse("upload/user1/photo.bin").expect("valid key");
    let payload = Bytes::from_static(b"0123456789abcdefghijklmnopqrstuvwxyz");
    let meta = backend.put_bytes(&key, payload.clone()).await.expect("put");
    assert_eq!(meta.size, payload.len() as u64);
    assert_eq!(meta.sha256.as_deref(), Some(sha256_bytes(&payload).as_slice()));

    let parent_dir = backend.root().join("upload/user1");
    let leftovers: Vec<_> = std::fs::read_dir(&parent_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with(".immich-tmp-"))
        .collect();
    assert!(leftovers.is_empty(), "leftover temp files found");

    let got = backend.get_bytes(&key).await.expect("get_bytes");
    assert_eq!(got, payload);
    assert_eq!(
        backend.compute_sha256(&key).await.expect("sha256"),
        sha256_bytes(&payload)
    );

    // 3. Range reads
    assert_eq!(
        backend.get_range(&key, 5..15).await.expect("mid range"),
        Bytes::from_static(b"56789abcde")
    );
    assert_eq!(
        backend.get_range(&key, 30..999).await.expect("clamped eof range"),
        Bytes::from_static(b"uvwxyz")
    );
    assert_eq!(
        backend.get_range(&key, 999..1010).await.expect("past eof"),
        Bytes::new()
    );
    assert!(matches!(
        backend.get_range(&key, std::ops::Range { start: 10, end: 5 }).await,
        Err(ApiError::BadRequest(_))
    ));

    // 4. Copy + list_prefix + head + delete
    let copy_key = StorageKey::parse("upload/user1/photo-copy.bin").expect("copy key");
    backend.copy(&key, &copy_key).await.expect("copy");
    assert_eq!(backend.get_bytes(&copy_key).await.unwrap(), payload);

    let listed = backend.list_prefix("upload/user1/photo").await.expect("list");
    let listed_keys: Vec<_> = listed.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(
        listed_keys,
        vec!["upload/user1/photo-copy.bin", "upload/user1/photo.bin"]
    );
    assert!(backend.list_prefix("upload/missing/").await.unwrap().is_empty());

    // 5. Symlink escape rejection (Unix)
    #[cfg(unix)]
    {
        let link_path = backend.root().join("upload/user1/escape_link.txt");
        std::os::unix::fs::symlink(&outside_file, &link_path).expect("create escape symlink");

        let escape_key = StorageKey::parse("upload/user1/escape_link.txt").unwrap();
        assert!(matches!(
            backend.get_bytes(&escape_key).await,
            Err(ApiError::Forbidden(_))
        ));
        assert!(matches!(
            backend.head(&escape_key).await,
            Err(ApiError::Forbidden(_))
        ));
        assert!(matches!(
            backend.put_bytes(&escape_key, Bytes::from_static(b"x")).await,
            Err(ApiError::Forbidden(_))
        ));

        // Escaping directory symlink
        let dir_link = backend.root().join("upload/dir_escape");
        std::os::unix::fs::symlink(outside_guard.path(), &dir_link).expect("create dir symlink");
        let via_dir_key = StorageKey::parse("upload/dir_escape/secret.txt").unwrap();
        assert!(matches!(
            backend.get_bytes(&via_dir_key).await,
            Err(ApiError::Forbidden(_))
        ));

        // list_prefix must never leak escaping symlink targets
        let listed_after = backend.list_prefix("upload").await.unwrap();
        assert!(listed_after.iter().all(|m| !m.key.as_str().contains("escape")));
    }

    // 6. Delete + idempotent delete
    backend.delete(&copy_key).await.expect("delete copy");
    assert!(backend.head(&copy_key).await.unwrap().is_none());
    backend.delete(&copy_key).await.expect("idempotent delete");
}

#[tokio::test]
async fn s3_backend_prefix_normalization_and_crud() {
    assert_eq!(normalize_prefix("///immich//media/").unwrap(), "immich/media");
    assert_eq!(normalize_prefix("").unwrap(), "");
    assert!(normalize_prefix("../bad").is_err());

    let mem = Arc::new(InMemory::new());
    let s3 = S3StorageBackend::from_store(mem, "/tenant-a/prod/", TimeoutPolicy::default())
        .expect("s3 backend");
    assert_eq!(s3.backend_name(), "s3");
    assert_eq!(s3.prefix(), "tenant-a/prod");

    let k1 = StorageKey::parse("library/u1/a.jpg").unwrap();
    let k2 = StorageKey::parse("library/u1/b.jpg").unwrap();
    s3.put_bytes(&k1, Bytes::from_static(b"hello s3 world"))
        .await
        .expect("s3 put");
    assert_eq!(
        s3.get_range(&k1, 6..8).await.expect("s3 range"),
        Bytes::from_static(b"s3")
    );
    s3.copy(&k1, &k2).await.expect("s3 copy");
    assert_eq!(
        s3.get_bytes(&k2).await.expect("s3 get"),
        Bytes::from_static(b"hello s3 world")
    );
    let listed = s3.list_prefix("library/u1/").await.expect("s3 list");
    assert_eq!(listed.len(), 2);
    s3.delete(&k1).await.expect("s3 delete");
    assert!(s3.head(&k1).await.unwrap().is_none());
}

#[tokio::test]
async fn rufh_chunked_upload_lifecycle_dedup_abort_and_cleanup() {
    let tdb = TestDb::new().await;
    let clock = Arc::new(FakeClock::new(
        DateTime::parse_from_rfc3339("2026-12-02T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc),
    ));
    let storage: Arc<dyn StorageBackend> = Arc::new(MemoryStorage::default());
    let jobs = JobQueue::new(tdb.db.clone());
    let cfg = make_config_handle(PathBuf::from("/tmp/unused"), 2);
    let svc = ResumableUploadService::new(tdb.db.clone(), storage.clone(), jobs, clock.clone(), cfg);

    let user = create_user(&tdb.db, "uploader@example.com", "pw123", false, None).await;
    // Set user quota to 100 bytes
    sqlx::query("UPDATE users SET quota_size_in_bytes = 100 WHERE id = $1")
        .bind(user.id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    // 1. Quota rejection on initiate_upload
    let too_big = svc
        .initiate_upload(
            user.id,
            InitiateUploadRequest {
                original_file_name: "../../evil.jpg".into(),
                mime_type: Some("image/jpeg".into()),
                upload_length: 101,
                protocol: UploadProtocol::Rufh,
                shared_link_id: None,
                expected_repr_digest: None,
                asset_type: None,
                device_asset_id: None,
                device_id: None,
                file_created_at: None,
                file_modified_at: None,
                is_favorite: None,
                duration_ms: None,
                metadata_json: None,
                ttl: None,
            },
        )
        .await;
    assert!(matches!(too_big, Err(ApiError::PayloadTooLarge(_))));

    // 2. Initiate valid 30-byte upload (2 chunks: 12 + 18)
    let full_bytes = b"0123456789abCDEFGHIJKLMNOPQRST";
    assert_eq!(full_bytes.len(), 30);
    let full_repr = format_repr_digest_sha256(&sha256_bytes(full_bytes));
    assert_eq!(
        parse_repr_digest_sha256(&full_repr).unwrap(),
        sha256_array(full_bytes)
    );

    let session = svc
        .initiate_upload(
            user.id,
            InitiateUploadRequest {
                original_file_name: "../../client-name.jpg".into(),
                mime_type: Some("image/jpeg".into()),
                upload_length: 30,
                protocol: UploadProtocol::Rufh,
                shared_link_id: None,
                expected_repr_digest: Some(full_repr.clone()),
                asset_type: None,
                device_asset_id: Some("dev-1".into()),
                device_id: Some("phone".into()),
                file_created_at: None,
                file_modified_at: None,
                is_favorite: Some(true),
                duration_ms: None,
                metadata_json: None,
                ttl: None,
            },
        )
        .await
        .expect("initiate_upload");

    assert_eq!(session.upload_offset, 0);
    assert_eq!(session.upload_length, 30);
    assert_eq!(session.status, UploadSessionStatus::Open);
    // Storage key must NEVER contain client filename
    assert!(!session.storage_key.contains("client-name"));
    assert!(session.storage_key.contains(&session.session_id.to_string()));

    // Check reserved quota + hidden partial asset in DB
    let quota_after_init: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap();
    assert_eq!(quota_after_init, 30);

    let asset_state: (String, String) =
        sqlx::query_as("SELECT status, visibility FROM assets WHERE id = $1")
            .bind(session.asset_id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap();
    assert_eq!(asset_state, ("partial".into(), "hidden".into()));

    // 3. Out-of-order offset rejection & bad digest rejection
    let chunk1 = Bytes::from_static(&full_bytes[..12]);
    let chunk2 = Bytes::from_static(&full_bytes[12..]);

    assert!(matches!(
        svc.append_chunk(session.session_id, user.id, 5, chunk1.clone(), None, None)
            .await,
        Err(ApiError::Conflict(_))
    ));
    assert!(matches!(
        svc.append_chunk(
            session.session_id,
            user.id,
            0,
            chunk1.clone(),
            Some([0xAA; 32]),
            None
        )
        .await,
        Err(ApiError::BadRequest(_))
    ));

    // 4. Append chunks with valid Repr-Digest
    let c1_digest = format_repr_digest_sha256(&sha256_bytes(&chunk1));
    let s1 = svc
        .append_chunk(
            session.session_id,
            user.id,
            0,
            chunk1,
            None,
            Some(&c1_digest),
        )
        .await
        .expect("append chunk 1");
    assert_eq!(s1.upload_offset, 12);

    let s2 = svc
        .append_chunk(
            session.session_id,
            user.id,
            12,
            chunk2,
            Some(sha256_array(&full_bytes[12..])),
            None,
        )
        .await
        .expect("append chunk 2");
    assert_eq!(s2.upload_offset, 30);

    // HEAD reflects offset 30 and emits RUFH + TUS headers
    let head = svc.head_upload(session.session_id, user.id).await.unwrap();
    assert_eq!(head.upload_offset, 30);
    let headers = head.response_headers(true);
    assert!(headers.iter().any(|(k, v)| *k == "Upload-Complete" && v == "?1"));
    assert!(headers.iter().any(|(k, v)| *k == "Tus-Resumable" && v == "1.0.0"));

    // 5. Idempotent complete_upload
    let done1 = svc
        .complete_upload(session.session_id, user.id)
        .await
        .expect("complete 1");
    assert!(!done1.duplicate);
    assert_eq!(done1.asset_id, session.asset_id);
    assert_eq!(done1.checksum_sha1_hex, hex::encode(sha1_bytes(full_bytes)));
    assert_eq!(done1.checksum_sha256_hex, hex::encode(sha256_bytes(full_bytes)));

    // Second complete_upload is idempotent
    let done2 = svc
        .complete_upload(session.session_id, user.id)
        .await
        .expect("complete 2 idempotent");
    assert_eq!(done2.asset_id, done1.asset_id);
    assert_eq!(done2.duplicate, done1.duplicate);

    // Asset promoted to active + timeline; final file in storage; temp chunks cleaned up
    let promoted: (String, String) =
        sqlx::query_as("SELECT status, visibility FROM assets WHERE id = $1")
            .bind(session.asset_id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap();
    assert_eq!(promoted, ("active".into(), "timeline".into()));
    let final_key = StorageKey::parse(&session.storage_key).unwrap();
    assert_eq!(
        storage.get_bytes(&final_key).await.unwrap(),
        Bytes::from_static(full_bytes)
    );
    assert!(storage.list_prefix("upload-chunks/").await.unwrap().is_empty());

    // ExtractMetadata + GenerateThumbnails jobs enqueued
    let job_names: Vec<String> = sqlx::query_scalar(
        "SELECT job_name FROM job_queue ORDER BY job_name ASC",
    )
    .fetch_all(tdb.pool())
    .await
    .unwrap();
    assert_eq!(
        job_names,
        vec!["AssetExtractMetadata", "AssetGenerateThumbnails"]
    );

    // 6. Per-user SHA-1 dedup refunds reserved quota
    let dup_sess = svc
        .initiate_upload(
            user.id,
            InitiateUploadRequest {
                original_file_name: "dup.jpg".into(),
                mime_type: Some("image/jpeg".into()),
                upload_length: 30,
                protocol: UploadProtocol::Tus,
                shared_link_id: None,
                expected_repr_digest: None,
                asset_type: Some(AssetType::Image),
                device_asset_id: None,
                device_id: None,
                file_created_at: None,
                file_modified_at: None,
                is_favorite: None,
                duration_ms: None,
                metadata_json: None,
                ttl: None,
            },
        )
        .await
        .unwrap();
    svc.append_chunk(
        dup_sess.session_id,
        user.id,
        0,
        Bytes::from_static(full_bytes),
        None,
        None,
    )
    .await
    .unwrap();
    let dup_done = svc
        .complete_upload(dup_sess.session_id, user.id)
        .await
        .expect("dup complete");
    assert!(dup_done.duplicate);
    assert_eq!(dup_done.asset_id, done1.asset_id);

    // Quota refunded back to 30
    let quota_after_dup: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap();
    assert_eq!(quota_after_dup, 30);

    // 7. Abort upload refunds reserved quota & deletes temp chunks
    let abort_sess = svc
        .initiate_upload(
            user.id,
            InitiateUploadRequest {
                original_file_name: "abort.jpg".into(),
                mime_type: None,
                upload_length: 25,
                protocol: UploadProtocol::Rufh,
                shared_link_id: None,
                expected_repr_digest: None,
                asset_type: None,
                device_asset_id: None,
                device_id: None,
                file_created_at: None,
                file_modified_at: None,
                is_favorite: None,
                duration_ms: None,
                metadata_json: None,
                ttl: None,
            },
        )
        .await
        .unwrap();
    svc.append_chunk(
        abort_sess.session_id,
        user.id,
        0,
        Bytes::from_static(b"12345"),
        None,
        None,
    )
    .await
    .unwrap();
    svc.abort_upload(abort_sess.session_id, user.id)
        .await
        .expect("abort");
    let quota_after_abort: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap();
    assert_eq!(quota_after_abort, 30);
    assert!(storage.list_prefix("upload-chunks/").await.unwrap().is_empty());

    // 8. Shared-link open session cap (cap = 2)
    let sl_album = create_album(&tdb.db, user.id, "Shared Uploads").await;
    let (sl_id, _) = create_album_shared_link(&tdb.db, user.id, sl_album).await;
    for i in 0..2 {
        svc.initiate_upload(
            user.id,
            InitiateUploadRequest {
                original_file_name: format!("sl-{i}.jpg"),
                mime_type: None,
                upload_length: 10,
                protocol: UploadProtocol::Rufh,
                shared_link_id: Some(sl_id),
                expected_repr_digest: None,
                asset_type: None,
                device_asset_id: None,
                device_id: None,
                file_created_at: None,
                file_modified_at: None,
                is_favorite: None,
                duration_ms: None,
                metadata_json: None,
                ttl: None,
            },
        )
        .await
        .unwrap();
    }
    let sl_over = svc
        .initiate_upload(
            user.id,
            InitiateUploadRequest {
                original_file_name: "sl-over.jpg".into(),
                mime_type: None,
                upload_length: 10,
                protocol: UploadProtocol::Rufh,
                shared_link_id: Some(sl_id),
                expected_repr_digest: None,
                asset_type: None,
                device_asset_id: None,
                device_id: None,
                file_created_at: None,
                file_modified_at: None,
                is_favorite: None,
                duration_ms: None,
                metadata_json: None,
                ttl: None,
            },
        )
        .await;
    assert!(matches!(sl_over, Err(ApiError::TooManyRequests(_))));

    // 9. Expired upload cleanup (> 72h) reclaims quota & deletes partial assets
    clock.advance(Duration::hours(73));
    let cleanup = svc
        .cleanup_expired_uploads(None)
        .await
        .expect("cleanup_expired_uploads");
    assert_eq!(cleanup.expired_sessions, 2);
    assert_eq!(cleanup.reclaimed_quota_bytes, 20);
    assert!(cleanup.deleted_partial_assets >= 2);

    let final_quota: i64 =
        sqlx::query_scalar("SELECT quota_usage_in_bytes FROM users WHERE id = $1")
            .bind(user.id.into_inner())
            .fetch_one(tdb.pool())
            .await
            .unwrap();
    assert_eq!(final_quota, 30);

    tdb.cleanup().await;
}

#[tokio::test]
async fn storage_template_migration_collision_and_crash_recovery() {
    let tdb = TestDb::new().await;
    let storage: Arc<dyn StorageBackend> = Arc::new(MemoryStorage::default());
    let cfg = make_config_handle(PathBuf::from("/tmp/unused"), 20);
    let migrator = StorageTemplateMigrator::new(tdb.db.clone(), storage.clone(), cfg);

    let user = create_user(&tdb.db, "migrator@example.com", "pw", false, None).await;
    sqlx::query("UPDATE users SET storage_label = 'alice' WHERE id = $1")
        .bind(user.id.into_inner())
        .execute(tdb.pool())
        .await
        .unwrap();

    let album_id = create_album(&tdb.db, user.id, "Norway").await;

    let data1 = Bytes::from_static(b"image-bytes-one");
    let data2 = Bytes::from_static(b"image-bytes-two");
    let a1 = AssetId::new();
    let a2 = AssetId::new();
    let k1 = StorageKey::parse(&format!("upload/{}/{a1}", user.id)).unwrap();
    let k2 = StorageKey::parse(&format!("upload/{}/{a2}", user.id)).unwrap();
    storage.put_bytes(&k1, data1.clone()).await.unwrap();
    storage.put_bytes(&k2, data2.clone()).await.unwrap();

    let ts = DateTime::parse_from_rfc3339("2026-07-15T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);

    for (aid, key, bytes) in [(a1, &k1, &data1), (a2, &k2, &data2)] {
        sqlx::query(
            "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, checksum_sha256, file_size_in_bytes, local_date_time)
             VALUES ($1, $2, 'IMAGE', 'active', 'timeline', $3, 'IMG_0001.jpg', $4, $5, $6, $7)",
        )
        .bind(aid.into_inner())
        .bind(user.id.into_inner())
        .bind(key.as_str())
        .bind(sha1_bytes(bytes))
        .bind(sha256_bytes(bytes))
        .bind(bytes.len() as i64)
        .bind(ts)
        .execute(tdb.pool())
        .await
        .unwrap();

        sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
            .bind(album_id.into_inner())
            .bind(aid.into_inner())
            .execute(tdb.pool())
            .await
            .unwrap();
    }

    let tmpl = "{{y}}/{{MM}}/{{album}}/{{filename}}";
    let res1 = migrator
        .migrate_asset_with_template(a1, tmpl, true)
        .await
        .expect("migrate a1");
    let new_path_1 = match res1 {
        MigrationOutcome::Moved { new_path, .. } => new_path,
        other => panic!("expected Moved, got {other:?}"),
    };
    assert_eq!(new_path_1, "library/alice/2026/07/Norway/IMG_0001.jpg");
    assert!(storage.head(&k1).await.unwrap().is_none());
    assert_eq!(
        storage
            .get_bytes(&StorageKey::parse(&new_path_1).unwrap())
            .await
            .unwrap(),
        data1
    );

    // Second asset renders to same path -> disambiguated cleanly without violating move_history UNIQUE(new_path)
    let res2 = migrator
        .migrate_asset_with_template(a2, tmpl, true)
        .await
        .expect("migrate a2 collision");
    let new_path_2 = match res2 {
        MigrationOutcome::Moved { new_path, .. } => new_path,
        other => panic!("expected Moved, got {other:?}"),
    };
    assert_ne!(new_path_2, new_path_1);
    assert!(new_path_2.starts_with("library/alice/2026/07/Norway/IMG_0001+"));
    assert!(new_path_2.ends_with(".jpg"));

    // Crash recovery test: simulate crash after inserting move_history row before DB update
    let a3 = AssetId::new();
    let data3 = Bytes::from_static(b"image-bytes-three");
    let k3_old = StorageKey::parse(&format!("upload/{}/{a3}", user.id)).unwrap();
    let k3_new = StorageKey::parse("library/alice/2026/07/recovered.jpg").unwrap();
    storage.put_bytes(&k3_old, data3.clone()).await.unwrap();

    sqlx::query(
        "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, checksum_sha256, file_size_in_bytes, local_date_time)
         VALUES ($1, $2, 'IMAGE', 'active', 'timeline', $3, 'recovered.jpg', $4, $5, $6, $7)",
    )
    .bind(a3.into_inner())
    .bind(user.id.into_inner())
    .bind(k3_old.as_str())
    .bind(sha1_bytes(&data3))
    .bind(sha256_bytes(&data3))
    .bind(data3.len() as i64)
    .bind(ts)
    .execute(tdb.pool())
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO move_history (entity_id, path_type, old_path, new_path)
         VALUES ($1, 'original', $2, $3)",
    )
    .bind(a3.into_inner())
    .bind(k3_old.as_str())
    .bind(k3_new.as_str())
    .execute(tdb.pool())
    .await
    .unwrap();

    let recovered = migrator
        .recover_pending_moves(true)
        .await
        .expect("recover pending moves");
    assert_eq!(recovered, 1);

    let db_path_3: String = sqlx::query_scalar("SELECT original_path FROM assets WHERE id = $1")
        .bind(a3.into_inner())
        .fetch_one(tdb.pool())
        .await
        .unwrap();
    assert_eq!(db_path_3, k3_new.as_str());
    assert!(storage.head(&k3_old).await.unwrap().is_none());
    assert_eq!(storage.get_bytes(&k3_new).await.unwrap(), data3);

    tdb.cleanup().await;
}

#[tokio::test]
async fn integrity_scanner_reports_summary_and_csv() {
    let tdb = TestDb::new().await;
    let storage: Arc<dyn StorageBackend> = Arc::new(MemoryStorage::default());
    let scanner = IntegrityScanner::new(tdb.db.clone(), storage.clone());
    let user = create_user(&tdb.db, "integrity@example.com", "pw", false, None).await;

    // 1. Valid asset + valid asset_file
    let a_ok = AssetId::new();
    let k_ok = StorageKey::parse("library/ok.jpg").unwrap();
    let b_ok = Bytes::from_static(b"valid-image");
    storage.put_bytes(&k_ok, b_ok.clone()).await.unwrap();
    sqlx::query(
        "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, checksum_sha256, file_size_in_bytes)
         VALUES ($1, $2, 'IMAGE', 'active', 'timeline', $3, 'ok.jpg', $4, $5, $6)",
    )
    .bind(a_ok.into_inner())
    .bind(user.id.into_inner())
    .bind(k_ok.as_str())
    .bind(sha1_bytes(&b_ok))
    .bind(sha256_bytes(&b_ok))
    .bind(b_ok.len() as i64)
    .execute(tdb.pool())
    .await
    .unwrap();

    // 2. Missing file asset (in DB, absent from storage)
    let a_missing = AssetId::new();
    sqlx::query(
        "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, file_size_in_bytes)
         VALUES ($1, $2, 'IMAGE', 'active', 'timeline', 'library/missing.jpg', 'missing.jpg', $3, 10)",
    )
    .bind(a_missing.into_inner())
    .bind(user.id.into_inner())
    .bind(sha1_bytes(b"missing"))
    .execute(tdb.pool())
    .await
    .unwrap();

    // 3. Checksum mismatch asset
    let a_bad_hash = AssetId::new();
    let k_bad_hash = StorageKey::parse("library/corrupt.jpg").unwrap();
    storage
        .put_bytes(&k_bad_hash, Bytes::from_static(b"corrupted-bytes"))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, checksum_sha256, file_size_in_bytes)
         VALUES ($1, $2, 'IMAGE', 'active', 'timeline', $3, 'corrupt.jpg', $4, $5, 15)",
    )
    .bind(a_bad_hash.into_inner())
    .bind(user.id.into_inner())
    .bind(k_bad_hash.as_str())
    .bind(sha1_bytes(b"expected-bytes"))
    .bind(sha256_bytes(b"expected-bytes"))
    .execute(tdb.pool())
    .await
    .unwrap();

    // 4. Untracked file in storage
    let k_stray = StorageKey::parse("library/untracked,stray.jpg").unwrap();
    storage
        .put_bytes(&k_stray, Bytes::from_static(b"stray"))
        .await
        .unwrap();

    let summary = scanner.scan(true).await.expect("scan");
    assert_eq!(summary.missing_file, 1);
    assert_eq!(summary.checksum_mismatch, 1);
    assert_eq!(summary.untracked_file, 1);
    assert_eq!(summary.total, 3);

    assert_eq!(scanner.summary().await.unwrap().total, 3);
    let missing = scanner
        .list_reports(Some(IntegrityReportType::MissingFile))
        .await
        .unwrap();
    assert_eq!(missing.len(), 1);
    assert_eq!(missing[0].path, "library/missing.jpg");

    let csv = scanner.export_csv(None).await.expect("export_csv");
    assert!(csv.starts_with("id,type,path,assetId,fileAssetId,createdAt\n"));
    assert!(csv.contains("missing_file,library/missing.jpg"));
    assert!(csv.contains("checksum_mismatch,library/corrupt.jpg"));
    assert!(csv.contains("untracked_file,\"library/untracked,stray.jpg\""));

    // Fix all 3 issues and verify refresh clears integrity_reports
    storage
        .put_bytes(&StorageKey::parse("library/missing.jpg").unwrap(), Bytes::from_static(b"x"))
        .await
        .unwrap();
    storage
        .put_bytes(&k_bad_hash, Bytes::from_static(b"expected-bytes"))
        .await
        .unwrap();
    storage.delete(&k_stray).await.unwrap();

    let clean = scanner.scan(true).await.expect("rescan");
    assert_eq!(clean.total, 0);
    let count_in_db: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM integrity_reports")
        .fetch_one(tdb.pool())
        .await
        .unwrap();
    assert_eq!(count_in_db, 0);

    tdb.cleanup().await;
}

#[tokio::test]
async fn archive_builder_plans_chunks_and_builds_valid_zip() {
    let storage: Arc<dyn StorageBackend> = Arc::new(MemoryStorage::default());
    let k1 = StorageKey::parse("a/1.jpg").unwrap();
    let k2 = StorageKey::parse("a/2.jpg").unwrap();
    let k3 = StorageKey::parse("a/3.jpg").unwrap();

    storage.put_bytes(&k1, Bytes::from(vec![b'A'; 600])).await.unwrap();
    storage.put_bytes(&k2, Bytes::from(vec![b'B'; 600])).await.unwrap();
    storage.put_bytes(&k3, Bytes::from(vec![b'C'; 400])).await.unwrap();

    let builder =
        ArchiveBuilder::new(storage.clone(), TimeoutPolicy::default()).with_max_archive_bytes(5_000);

    let entries = vec![
        ArchiveEntry {
            archive_filename: "../trip/photo.jpg".into(),
            storage_key: k1.clone(),
            asset_id: Some(AssetId::new()),
            size_hint: None,
        },
        ArchiveEntry {
            archive_filename: "trip/photo.jpg".into(),
            storage_key: k2.clone(),
            asset_id: Some(AssetId::new()),
            size_hint: None,
        },
        ArchiveEntry {
            archive_filename: "trip/small.jpg".into(),
            storage_key: k3.clone(),
            asset_id: Some(AssetId::new()),
            size_hint: None,
        },
    ];

    let info = builder
        .plan_archives(entries.clone(), 1_000)
        .await
        .expect("plan_archives");
    assert_eq!(info.total_size, 1_600);
    // Chunk 1: k1 (600); Chunk 2: k2 (600) + k3 (400) = 1000
    assert_eq!(info.archives.len(), 2);
    assert_eq!(info.archives[0].total_size, 600);
    assert_eq!(info.archives[1].total_size, 1_000);

    let zip_bytes = builder.build_zip_bytes(&entries).await.expect("build_zip");
    let mut reader = ZipArchive::new(Cursor::new(zip_bytes.as_ref())).expect("parse zip");
    assert_eq!(reader.len(), 3);

    let mut f1 = Vec::new();
    reader
        .by_name("trip/photo.jpg")
        .expect("entry 1")
        .read_to_end(&mut f1)
        .unwrap();
    assert_eq!(f1, vec![b'A'; 600]);

    let mut f2 = Vec::new();
    reader
        .by_name("trip/photo (1).jpg")
        .expect("dedup entry 2")
        .read_to_end(&mut f2)
        .unwrap();
    assert_eq!(f2, vec![b'B'; 600]);

    // Bounded size rejection
    let tiny_builder =
        ArchiveBuilder::new(storage, TimeoutPolicy::default()).with_max_archive_bytes(500);
    assert!(matches!(
        tiny_builder.plan_archives(entries.clone(), 1_000).await,
        Err(ApiError::PayloadTooLarge(_))
    ));
    assert!(matches!(
        tiny_builder.build_zip_bytes(&entries).await,
        Err(ApiError::PayloadTooLarge(_))
    ));
}

#[tokio::test]
async fn repr_digest_parsing_and_storage_timeout_enforcement() {
    let data = b"hello repr digest";
    let digest = sha256_bytes(data);
    let hdr = format_repr_digest_sha256(&digest);
    assert_eq!(parse_repr_digest_sha256(&hdr).unwrap(), sha256_array(data));
    assert_eq!(
        parse_repr_digest_sha256(&format!("sha-512=:AAAA:, {hdr}")).unwrap(),
        sha256_array(data)
    );
    assert!(parse_repr_digest_sha256("sha-512=:AAAA:").is_err());
    assert!(parse_repr_digest_sha256("sha-256=not-colons").is_err());

    // Zero-ms storage timeout triggers ApiError::Timeout
    let root_guard = TempDirGuard::new("immich-storage-timeout");
    let timeouts = TimeoutPolicy {
        storage_op_ms: 0,
        ..TimeoutPolicy::default()
    };
    let backend = LocalFsBackend::new(root_guard.path().to_path_buf(), timeouts).unwrap();
    let res = backend
        .put_bytes(&StorageKey::parse("a/b.bin").unwrap(), Bytes::from_static(b"x"))
        .await;
    assert!(matches!(res, Err(ApiError::Timeout(_))));
}
