use chrono::{Duration, Utc};
use immich_core::{
    AssetVisibility, Principal, RealtimeHub, SessionCtx, SessionId, SyncEntityType,
    SyncRequestType, UserId,
};
use immich_db::lock_assets;
use immich_sync::{
    realtime_events, validate_backup_filename, DatabaseBackupService, MaintenanceAction,
    MaintenanceService, ParsedAck, SocketIoRealtimeHub, SyncService, SyncStreamEvent,
};
use immich_testkit::{
    add_user_to_group, create_album, create_asset, create_cluster_group, create_partner,
    create_session_token, create_user, create_user_group, grant_album_to_group, FakeClock, TestDb,
};
use std::sync::Arc;
use uuid::Uuid;

fn session_principal(
    user_id: UserId,
    cluster_group_id: immich_core::ClusterGroupId,
    session_id: SessionId,
    elevated: bool,
    now: chrono::DateTime<Utc>,
) -> Principal {
    Principal {
        user_id,
        cluster_group_id,
        is_admin: false,
        is_service_principal: false,
        session: Some(SessionCtx {
            id: session_id,
            pin_expires_at: if elevated {
                Some(now + Duration::minutes(30))
            } else {
                None
            },
            is_pending_sync_reset: false,
        }),
        api_key: None,
        shared_link: None,
    }
}

#[tokio::test]
async fn test_sync_v2_full_roundtrip_ndjson_acks_and_xid8_delete() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let owner = create_user(db, "sync-owner@test.local", "pw123", false, None).await;
    let member = create_user(db, "sync-member@test.local", "pw123", false, None).await;
    let (owner_sid, _) = create_session_token(db, owner.id, None).await;
    let owner_p = session_principal(owner.id, owner.cluster_group_id, owner_sid, false, now);

    let asset = create_asset(db, owner.id, "vacation.jpg", AssetVisibility::Timeline).await;
    let album = create_album(db, owner.id, "Summer 2026").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(album.into_inner())
        .bind(asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let grp = create_user_group(db, owner.id, "Travel Group").await;
    add_user_to_group(db, grp, member.id).await;
    grant_album_to_group(db, album, grp, owner.id).await;

    let sync = SyncService::new(db.clone());
    let req_types = vec![
        SyncRequestType::AuthUsersV2,
        SyncRequestType::AssetsV2,
        SyncRequestType::AlbumsV2,
        SyncRequestType::AlbumUsersV1,
        SyncRequestType::AlbumToAssetsV1,
    ];

    // 1. Initial sync stream + NDJSON serialization
    let events = sync
        .stream_sync_events(&owner_p, &req_types, 500)
        .await
        .unwrap();

    assert!(
        events
            .iter()
            .any(|e| e.entity_type == SyncEntityType::AuthUserV2),
        "expected AuthUserV2"
    );
    assert!(
        events
            .iter()
            .any(|e| e.entity_type == SyncEntityType::AssetV2
                && e.data["id"] == asset.into_inner().to_string()),
        "expected AssetV2 for created asset"
    );
    assert!(
        events
            .iter()
            .any(|e| e.entity_type == SyncEntityType::AlbumV2
                && e.data["id"] == album.into_inner().to_string()),
        "expected AlbumV2 for created album"
    );
    assert!(
        events
            .iter()
            .any(|e| e.entity_type == SyncEntityType::AlbumUserV1
                && e.data["albumId"] == album.into_inner().to_string()
                && e.data["userId"] == member.id.into_inner().to_string()),
        "expected AlbumUserV1 expanded from group membership via v_album_users"
    );
    assert_eq!(
        events.last().map(|e| e.entity_type),
        Some(SyncEntityType::SyncCompleteV1),
        "trailing event must be SyncCompleteV1"
    );

    let ndjson = SyncService::serialize_ndjson(&events).unwrap();
    let ndjson_str = std::str::from_utf8(&ndjson).unwrap();
    let lines: Vec<&str> = ndjson_str.lines().collect();
    assert_eq!(lines.len(), events.len());
    for line in &lines {
        let parsed: SyncStreamEvent = serde_json::from_str(line).unwrap();
        assert!(ParsedAck::parse(&parsed.ack).is_ok());
    }

    // 2. Persist acks and verify second stream returns zero duplicate entity events
    let acks: Vec<String> = events.iter().map(|e| e.ack.clone()).collect();
    sync.set_acks(owner_sid, &acks).await.unwrap();

    let stored_acks = sync.get_acks(owner_sid).await.unwrap();
    assert!(!stored_acks.is_empty());

    let second = sync
        .stream_sync_events(&owner_p, &req_types, 500)
        .await
        .unwrap();
    assert_eq!(
        second.len(),
        1,
        "second stream with no mutations must emit only SyncCompleteV1, got: {second:?}"
    );
    assert_eq!(second[0].entity_type, SyncEntityType::SyncCompleteV1);

    // 3. Delete asset and verify AssetDeleteV1 arrives below xid8 horizon.
    // Note: `pg_snapshot_xmin` is cluster-wide, so a concurrent test's active write transaction
    // can momentarily hold back xmin by a few milliseconds under parallel `cargo test`.
    sqlx::query("DELETE FROM assets WHERE id = $1")
        .bind(asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let mut after_delete = Vec::new();
    for _ in 0..40 {
        after_delete = sync
            .stream_sync_events(&owner_p, &req_types, 500)
            .await
            .unwrap();
        if after_delete
            .iter()
            .any(|e| e.entity_type == SyncEntityType::AssetDeleteV1)
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let del_ev = after_delete
        .iter()
        .find(|e| e.entity_type == SyncEntityType::AssetDeleteV1)
        .expect("expected AssetDeleteV1 after delete");
    assert_eq!(del_ev.data["assetId"], asset.into_inner().to_string());

    // Ack delete cursor and verify next stream does not repeat the delete
    let del_acks: Vec<String> = after_delete.iter().map(|e| e.ack.clone()).collect();
    sync.set_acks(owner_sid, &del_acks).await.unwrap();
    let after_del_ack = sync
        .stream_sync_events(&owner_p, &req_types, 500)
        .await
        .unwrap();
    assert_eq!(after_del_ack.len(), 1);
    assert_eq!(after_del_ack[0].entity_type, SyncEntityType::SyncCompleteV1);

    // delete_acks clears specific type cleanly
    sync.delete_acks(owner_sid, Some(&[SyncEntityType::AssetV2]))
        .await
        .unwrap();
    let remaining_acks = sync.get_acks(owner_sid).await.unwrap();
    assert!(!remaining_acks.iter().any(|a| a.entity_type == "AssetV2"));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_sync_v2_30_day_stale_ack_and_pending_reset_emit_sync_reset() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let start = Utc::now();
    let clock = Arc::new(FakeClock::new(start));

    let user = create_user(db, "reset@test.local", "pw123", false, None).await;
    let (sid, _) = create_session_token(db, user.id, None).await;
    let principal = session_principal(user.id, user.cluster_group_id, sid, false, start);

    let sync = SyncService::with_clock(db.clone(), clock.clone());

    // Initial sync
    let events = sync
        .stream_sync_events(&principal, &[SyncRequestType::AuthUsersV2], 100)
        .await
        .unwrap();
    let acks: Vec<String> = events.iter().map(|e| e.ack.clone()).collect();
    sync.set_acks(sid, &acks).await.unwrap();

    // Advance clock 31 days -> SyncCompleteV1 checkpoint is stale -> must emit SyncResetV1
    clock.advance(Duration::days(31));
    let reset_events = sync
        .stream_sync_events(&principal, &[SyncRequestType::AuthUsersV2], 100)
        .await
        .unwrap();
    assert_eq!(reset_events.len(), 1);
    assert_eq!(reset_events[0].entity_type, SyncEntityType::SyncResetV1);
    assert_eq!(reset_events[0].ack, "SyncResetV1|reset");

    // Subsequent sync after reset succeeds normally (checkpoints were cleared)
    let post_reset = sync
        .stream_sync_events(&principal, &[SyncRequestType::AuthUsersV2], 100)
        .await
        .unwrap();
    assert!(post_reset
        .iter()
        .any(|e| e.entity_type == SyncEntityType::AuthUserV2));
    assert_eq!(
        post_reset.last().map(|e| e.entity_type),
        Some(SyncEntityType::SyncCompleteV1)
    );

    // Also verify sessions.is_pending_sync_reset == true triggers SyncResetV1 and clears the flag
    sqlx::query("UPDATE sessions SET is_pending_sync_reset = true WHERE id = $1")
        .bind(sid.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let pending_events = sync
        .stream_sync_events(&principal, &[SyncRequestType::AuthUsersV2], 100)
        .await
        .unwrap();
    assert_eq!(pending_events.len(), 1);
    assert_eq!(pending_events[0].entity_type, SyncEntityType::SyncResetV1);

    let flag_after: bool =
        sqlx::query_scalar("SELECT is_pending_sync_reset FROM sessions WHERE id = $1")
            .bind(sid.into_inner())
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert!(!flag_after, "pending sync reset flag must be cleared");

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_sync_v2_locked_assets_never_leak_to_unelevated_or_partners() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let cg = create_cluster_group(db, Some("SyncFamily")).await;
    let owner = create_user(db, "vault-owner@test.local", "pw123", false, Some(cg)).await;
    let partner = create_user(db, "vault-partner@test.local", "pw123", false, Some(cg)).await;
    create_partner(db, owner.id, partner.id, true).await;

    let (owner_sid, _) = create_session_token(db, owner.id, None).await;
    let (partner_sid, _) = create_session_token(db, partner.id, None).await;

    let secret = create_asset(db, owner.id, "locked_secret.jpg", AssetVisibility::Timeline).await;
    let visible = create_asset(db, owner.id, "visible_photo.jpg", AssetVisibility::Timeline).await;

    // Add face on secret asset in shared cluster group
    let face_id = Uuid::now_v7();
    sqlx::query(
        "INSERT INTO asset_faces (id, asset_id, image_width, image_height, bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2)
         VALUES ($1, $2, 100, 100, 0, 0, 50, 50)",
    )
    .bind(face_id)
    .bind(secret.into_inner())
    .execute(db.pool())
    .await
    .unwrap();

    let elevated_owner = session_principal(owner.id, cg, owner_sid, true, now);
    let unelevated_owner = session_principal(owner.id, cg, owner_sid, false, now);
    let elevated_partner = session_principal(partner.id, cg, partner_sid, true, now);

    lock_assets(db, &elevated_owner, &[secret], now)
        .await
        .unwrap();

    let sync = SyncService::new(db.clone());
    let req_types = vec![
        SyncRequestType::AssetsV2,
        SyncRequestType::AssetExifsV1,
        SyncRequestType::PartnerAssetsV2,
        SyncRequestType::PartnerAssetExifsV1,
        SyncRequestType::AssetFacesV3,
    ];

    // 1. Un-elevated owner NEVER sees locked asset, its exif, or its face upserts (only AssetDeleteV1 tombstone to evict cached copies)
    let owner_unelev_events = sync
        .stream_sync_events(&unelevated_owner, &req_types, 500)
        .await
        .unwrap();
    assert!(!owner_unelev_events.iter().any(|e| {
        e.entity_type != SyncEntityType::AssetDeleteV1
            && (e.data.get("id").and_then(|v| v.as_str()) == Some(&secret.into_inner().to_string())
                || e.data.get("assetId").and_then(|v| v.as_str())
                    == Some(&secret.into_inner().to_string()))
    }));
    assert!(owner_unelev_events.iter().any(|e| {
        e.entity_type == SyncEntityType::AssetV2
            && e.data["id"] == visible.into_inner().to_string()
    }));

    // 2. PIN-elevated partner STILL NEVER sees owner's locked asset, exif, or face upserts
    let partner_events = sync
        .stream_sync_events(&elevated_partner, &req_types, 500)
        .await
        .unwrap();
    assert!(!partner_events.iter().any(|e| {
        e.entity_type != SyncEntityType::PartnerAssetDeleteV1
            && (e.data.get("id").and_then(|v| v.as_str()) == Some(&secret.into_inner().to_string())
                || e.data.get("assetId").and_then(|v| v.as_str())
                    == Some(&secret.into_inner().to_string()))
    }));
    assert!(partner_events.iter().any(|e| {
        e.entity_type == SyncEntityType::PartnerAssetV2
            && e.data["id"] == visible.into_inner().to_string()
    }));

    // 3. PIN-elevated owner DOES see their own locked asset
    let owner_elev_events = sync
        .stream_sync_events(&elevated_owner, &[SyncRequestType::AssetsV2], 500)
        .await
        .unwrap();
    assert!(owner_elev_events.iter().any(|e| {
        e.entity_type == SyncEntityType::AssetV2
            && e.data["id"] == secret.into_inner().to_string()
    }));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_sync_v2_legacy_memories_filter_out_smart_memory_types() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let user = create_user(db, "mem@test.local", "pw123", false, None).await;
    let (sid, _) = create_session_token(db, user.id, None).await;
    let principal = session_principal(user.id, user.cluster_group_id, sid, false, now);
    let asset = create_asset(db, user.id, "mem.jpg", AssetVisibility::Timeline).await;

    let m_otd = Uuid::now_v7();
    let m_bday = Uuid::now_v7();
    let m_trip = Uuid::now_v7();
    let m_event = Uuid::now_v7();

    for (id, ty) in [
        (m_otd, "on_this_day"),
        (m_bday, "birthday"),
        (m_trip, "trip"),
        (m_event, "event"),
    ] {
        sqlx::query(
            "INSERT INTO memories (id, owner_id, type, data, memory_at) VALUES ($1, $2, $3, '{}'::jsonb, now())",
        )
        .bind(id)
        .bind(user.id.into_inner())
        .bind(ty)
        .execute(db.pool())
        .await
        .unwrap();

        sqlx::query("INSERT INTO memory_assets (memory_id, asset_id) VALUES ($1, $2)")
            .bind(id)
            .bind(asset.into_inner())
            .execute(db.pool())
            .await
            .unwrap();
    }

    let sync = SyncService::new(db.clone());
    let events_v2 = sync
        .stream_sync_events(
            &principal,
            &[SyncRequestType::MemoriesV2, SyncRequestType::MemoryToAssetsV2],
            100,
        )
        .await
        .unwrap();

    let mem_ids: Vec<String> = events_v2
        .iter()
        .filter(|e| e.entity_type == SyncEntityType::MemoryV2)
        .filter_map(|e| e.data["id"].as_str().map(ToOwned::to_owned))
        .collect();
    assert_eq!(mem_ids.len(), 2);
    assert!(mem_ids.contains(&m_otd.to_string()));
    assert!(mem_ids.contains(&m_bday.to_string()));
    assert!(!mem_ids.contains(&m_trip.to_string()));
    assert!(!mem_ids.contains(&m_event.to_string()));

    let link_mem_ids: Vec<String> = events_v2
        .iter()
        .filter(|e| e.entity_type == SyncEntityType::MemoryToAssetV2)
        .filter_map(|e| e.data["memoryId"].as_str().map(ToOwned::to_owned))
        .collect();
    assert_eq!(link_mem_ids.len(), 2);
    assert!(!link_mem_ids.contains(&m_trip.to_string()));
    assert!(!link_mem_ids.contains(&m_event.to_string()));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_sync_v2_group_join_automatic_backfill() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let owner = create_user(db, "grp-owner@test.local", "pw123", false, None).await;
    let late_joiner = create_user(db, "grp-late@test.local", "pw123", false, None).await;

    let (joiner_sid, _) = create_session_token(db, late_joiner.id, None).await;
    let joiner_p = session_principal(
        late_joiner.id,
        late_joiner.cluster_group_id,
        joiner_sid,
        false,
        now,
    );

    // Owner already has an album + asset + group grant BEFORE late_joiner joins the group
    let existing_album = create_album(db, owner.id, "Pre-existing Group Album").await;
    let existing_asset = create_asset(db, owner.id, "group_pic.jpg", AssetVisibility::Timeline).await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(existing_album.into_inner())
        .bind(existing_asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let grp = create_user_group(db, owner.id, "Club").await;
    grant_album_to_group(db, existing_album, grp, owner.id).await;

    // Also give late_joiner one own album so AlbumUserV1 / AlbumToAssetV1 checkpoints exist
    let own_album = create_album(db, late_joiner.id, "My Own Album").await;
    let own_asset = create_asset(db, late_joiner.id, "mine.jpg", AssetVisibility::Timeline).await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(own_album.into_inner())
        .bind(own_asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let sync = SyncService::new(db.clone());
    let req_types = vec![
        SyncRequestType::AlbumsV2,
        SyncRequestType::AlbumUsersV1,
        SyncRequestType::AlbumToAssetsV1,
    ];

    let first = sync
        .stream_sync_events(&joiner_p, &req_types, 500)
        .await
        .unwrap();
    assert!(!first.iter().any(|e| {
        e.data.get("id").and_then(|v| v.as_str()) == Some(&existing_album.into_inner().to_string())
    }));
    let acks: Vec<String> = first.iter().map(|e| e.ack.clone()).collect();
    sync.set_acks(joiner_sid, &acks).await.unwrap();

    // Now add late_joiner to the group; v_album_users exposes GREATEST(grant.create_id, member.create_id)
    add_user_to_group(db, grp, late_joiner.id).await;
    // Allow safe_entity_update_watermark's 1ms anti-skip safety horizon to advance past the insert
    tokio::time::sleep(std::time::Duration::from_millis(10)).await;

    let after_join = sync
        .stream_sync_events(&joiner_p, &req_types, 500)
        .await
        .unwrap();

    assert!(
        after_join.iter().any(|e| {
            e.entity_type == SyncEntityType::AlbumV2
                && e.data["id"] == existing_album.into_inner().to_string()
        }),
        "late group joiner must receive AlbumV2"
    );
    assert!(
        after_join.iter().any(|e| {
            e.entity_type == SyncEntityType::AlbumUserBackfillV1
                && e.data["albumId"] == existing_album.into_inner().to_string()
                && e.data["userId"] == owner.id.into_inner().to_string()
        }),
        "late group joiner must receive AlbumUserBackfillV1 for pre-existing album owner"
    );
    assert!(
        after_join.iter().any(|e| {
            e.entity_type == SyncEntityType::AlbumUserV1
                && e.data["albumId"] == existing_album.into_inner().to_string()
                && e.data["userId"] == late_joiner.id.into_inner().to_string()
        }),
        "late group joiner must receive AlbumUserV1 for their new group membership"
    );
    assert!(
        after_join.iter().any(|e| {
            e.entity_type == SyncEntityType::AlbumToAssetBackfillV1
                && e.data["albumId"] == existing_album.into_inner().to_string()
                && e.data["assetId"] == existing_asset.into_inner().to_string()
        }),
        "late group joiner must receive AlbumToAssetBackfillV1"
    );

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_realtime_hub_maintenance_and_backup_ops() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;

    // 1. SocketIoRealtimeHub broadcast mirror & upstream event names
    let (_layer, hub) = SocketIoRealtimeHub::new(db.clone());
    let mut rx = hub.subscribe();
    let uid = UserId::new();

    hub.emit_upload_success(uid, serde_json::json!({ "assetId": "a1" }))
        .await
        .unwrap();
    hub.emit_to_user(
        uid,
        realtime_events::ON_ASSET_UPDATE,
        serde_json::json!({ "id": "a1" }),
    )
    .await
    .unwrap();
    hub.broadcast(
        realtime_events::ON_SERVER_VERSION,
        serde_json::json!({ "major": 3 }),
    )
    .await
    .unwrap();

    let ev1 = rx.recv().await.unwrap();
    assert_eq!(ev1.event, realtime_events::ON_UPLOAD_SUCCESS);
    assert_eq!(ev1.room.as_deref(), Some(format!("user:{uid}").as_str()));

    let ev2 = rx.recv().await.unwrap();
    assert_eq!(ev2.event, realtime_events::ON_ASSET_UPDATE);

    let ev3 = rx.recv().await.unwrap();
    assert_eq!(ev3.event, realtime_events::ON_SERVER_VERSION);
    assert_eq!(ev3.user_id, None);

    // 2. MaintenanceService state transitions & token verification
    let temp_root = std::env::temp_dir().join(format!("immich_sync_test_{}", Uuid::now_v7().simple()));
    std::fs::create_dir_all(temp_root.join("upload")).unwrap();
    std::fs::write(temp_root.join("upload/sample.jpg"), b"hello").unwrap();

    let maint = MaintenanceService::new(db.clone(), temp_root.clone());
    let initial = maint.get_status().await.unwrap();
    assert!(!initial.active);
    assert_eq!(initial.action, MaintenanceAction::End);

    let started = maint
        .set_mode(MaintenanceAction::Start, None, None, None)
        .await
        .unwrap();
    assert!(started.active);
    assert_eq!(started.action, MaintenanceAction::Start);

    // Missing filename on SelectDatabaseRestore fails
    assert!(maint
        .set_mode(MaintenanceAction::SelectDatabaseRestore, None, None, None)
        .await
        .is_err());

    let selected = maint
        .set_mode(
            MaintenanceAction::SelectDatabaseRestore,
            Some("immich-db-backup-20261202T010203-v0.1.0-pg17.sql".into()),
            None,
            None,
        )
        .await
        .unwrap();
    assert!(selected.active);
    assert_eq!(selected.action, MaintenanceAction::SelectDatabaseRestore);

    let restoring = maint
        .set_mode(MaintenanceAction::RestoreDatabase, None, None, None)
        .await
        .unwrap();
    assert_eq!(restoring.action, MaintenanceAction::RestoreDatabase);

    let ended = maint
        .set_mode(MaintenanceAction::End, None, None, None)
        .await
        .unwrap();
    assert!(!ended.active);
    assert_eq!(ended.action, MaintenanceAction::End);

    let token = maint.issue_maintenance_token("admin").await.unwrap();
    assert!(maint.verify_maintenance_token(&token).await.unwrap());
    assert!(!maint.verify_maintenance_token("wrong-token").await.unwrap());
    assert!(!maint.verify_maintenance_token("").await.unwrap());

    let detected = maint.detect_prior_install().await.unwrap();
    let upload_folder = detected
        .storage
        .iter()
        .find(|s| s.folder == "upload")
        .unwrap();
    assert!(upload_folder.readable);
    assert!(upload_folder.writable);
    assert_eq!(upload_folder.files, 1);

    // 3. DatabaseBackupService: filename validation, upload registration, listing, deletion, absent pg_dump
    assert!(validate_backup_filename("../../etc/passwd.sql").is_err());
    assert!(validate_backup_filename("dir/backup.sql").is_err());
    assert!(validate_backup_filename("valid-backup_1.sql.gz").is_ok());

    let backup_dir = temp_root.join("backups");
    let backups = DatabaseBackupService::new(
        db.clone(),
        backup_dir.clone(),
        "postgres://immich:immich@127.0.0.1:55432/immich",
    )
    .with_binaries("nonexistent_pg_dump_binary_xyz", "pg_restore", "psql");

    let missing_bin_err = backups.create_backup(5).await.unwrap_err();
    assert!(
        missing_bin_err.to_string().contains("not found"),
        "expected clear error for missing pg_dump, got: {missing_bin_err}"
    );

    let uploaded = backups
        .register_uploaded_backup("manual-backup.sql", b"-- SQL dump\nSELECT 1;\n")
        .await
        .unwrap();
    assert_eq!(uploaded.filename, "manual-backup.sql");
    assert!(uploaded.filesize > 0);

    let list = backups.list_backups().await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].filename, "manual-backup.sql");

    backups.delete_backup("manual-backup.sql").await.unwrap();
    assert!(backups.list_backups().await.unwrap().is_empty());

    let _ = std::fs::remove_dir_all(&temp_root);
    tdb.cleanup().await;
}
