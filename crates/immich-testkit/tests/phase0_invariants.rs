use chrono::Utc;
use immich_core::search::{
    EnumFilterAssetVisibility, IdsFilter, SearchFilter, SearchFilterBranch, SearchOrder,
    StringPatternFilter,
};
use immich_core::{
    AssetVisibility, Job, Permission, Principal, QueueName, SharedLinkCtx, SharedLinkType,
    DEFAULT_CLIP_SPACE_ID,
};
use immich_db::{
    lock_assets, read_user_changelog, search_asset_ids, AssetScope, JobQueue,
};
use immich_testkit::{
    add_user_to_group, create_album, create_album_shared_link, create_asset, create_cluster_group,
    create_partner, create_user, create_user_group, grant_album_to_group, grant_album_to_user,
    StubMlClient, TestDb,
};
use pgvector::HalfVector;
use std::time::Duration;
use uuid::Uuid;

#[tokio::test]
async fn test_locked_vault_zero_leak_across_every_relation() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    // Shared cluster group so cross-user person feature face can be tested
    let cg = create_cluster_group(db, Some("Family")).await;
    let owner = create_user(db, "owner@test.local", "pw123", false, Some(cg)).await;
    let partner = create_user(db, "partner@test.local", "pw123", false, Some(cg)).await;
    let album_member = create_user(db, "member@test.local", "pw123", false, None).await;
    let group_member = create_user(db, "groupie@test.local", "pw123", false, None).await;

    let secret = create_asset(db, owner.id, "secret_vault.jpg", AssetVisibility::Timeline).await;
    let public_asset = create_asset(db, owner.id, "public_beach.jpg", AssetVisibility::Timeline).await;

    // Seed secret asset into EVERY derived & shared relation:
    // 1. Album + Album cover + direct album grant + group album grant + shared link
    let album = create_album(db, owner.id, "Shared Trip").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2), ($1, $3)")
        .bind(album.into_inner())
        .bind(secret.into_inner())
        .bind(public_asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("UPDATE albums SET album_thumbnail_asset_id = $1 WHERE id = $2")
        .bind(secret.into_inner())
        .bind(album.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    grant_album_to_user(db, album, album_member.id, owner.id).await;
    let grp = create_user_group(db, owner.id, "Friends").await;
    add_user_to_group(db, grp, group_member.id).await;
    grant_album_to_group(db, album, grp, owner.id).await;
    let (link_id, _) = create_album_shared_link(db, owner.id, album).await;

    // 2. Partner sharing (in_timeline = true)
    create_partner(db, owner.id, partner.id, true).await;

    // 3. Direct asset grant
    sqlx::query("INSERT INTO resource_grants (asset_id, grantee_user_id, role, granted_by_id) VALUES ($1, $2, 'viewer', $3)")
        .bind(secret.into_inner())
        .bind(album_member.id.into_inner())
        .bind(owner.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // 4. Smart album materialized membership + thumbnail
    let smart_album_id = Uuid::now_v7();
    sqlx::query("INSERT INTO smart_albums (id, owner_id, name, filter_ast, album_thumbnail_asset_id) VALUES ($1, $2, 'Auto', '{}'::jsonb, $3)")
        .bind(smart_album_id)
        .bind(owner.id.into_inner())
        .bind(secret.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO smart_album_assets (smart_album_id, asset_id) VALUES ($1, $2)")
        .bind(smart_album_id)
        .bind(secret.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // 5. Memory
    let mem_id = Uuid::now_v7();
    sqlx::query("INSERT INTO memories (id, owner_id, type, memory_at) VALUES ($1, $2, 'on_this_day', now())")
        .bind(mem_id)
        .bind(owner.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO memory_assets (memory_id, asset_id) VALUES ($1, $2)")
        .bind(mem_id)
        .bind(secret.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // 6. Cross-user person feature face pointing at secret asset's face
    let pg_id = Uuid::now_v7();
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
        .bind(pg_id)
        .bind(cg.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let face_id = Uuid::now_v7();
    sqlx::query("INSERT INTO asset_faces (id, asset_id, person_group_id, image_width, image_height, bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2) VALUES ($1, $2, $3, 100, 100, 0, 0, 50, 50)")
        .bind(face_id)
        .bind(secret.into_inner())
        .bind(pg_id)
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name, thumbnail_path, face_asset_id) VALUES ($1, $2, $3, 'Alice', 'thumbs/alice.jpg', $4)")
        .bind(partner.id.into_inner())
        .bind(pg_id)
        .bind(cg.into_inner())
        .bind(face_id)
        .execute(db.pool())
        .await
        .unwrap();

    // Non-elevated owner CANNOT lock assets
    let unelevated_owner = owner.principal(false, now);
    assert!(lock_assets(db, &unelevated_owner, &[secret], now).await.is_err());

    // PIN-elevated owner locks the asset atomically
    let elevated_owner = owner.principal(true, now);
    let locked_n = lock_assets(db, &elevated_owner, &[secret], now).await.unwrap();
    assert_eq!(locked_n, 1);

    // Assert EVERY derived relation was scrubbed cleanly
    let in_album: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM album_assets WHERE asset_id = $1")
        .bind(secret.into_inner()).fetch_one(db.pool()).await.unwrap();
    assert_eq!(in_album, 0);

    let album_cover: Option<Uuid> = sqlx::query_scalar("SELECT album_thumbnail_asset_id FROM albums WHERE id = $1")
        .bind(album.into_inner()).fetch_one(db.pool()).await.unwrap();
    assert_eq!(album_cover, None);

    let in_smart: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM smart_album_assets WHERE asset_id = $1")
        .bind(secret.into_inner()).fetch_one(db.pool()).await.unwrap();
    assert_eq!(in_smart, 0);

    let in_mem: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM memory_assets WHERE asset_id = $1")
        .bind(secret.into_inner()).fetch_one(db.pool()).await.unwrap();
    assert_eq!(in_mem, 0);

    let in_grants: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM resource_grants WHERE asset_id = $1")
        .bind(secret.into_inner()).fetch_one(db.pool()).await.unwrap();
    assert_eq!(in_grants, 0);

    // Trigger updated asset_faces.asset_visibility = 'locked' & cleared partner's cross-user feature face
    let face_vis: String = sqlx::query_scalar("SELECT asset_visibility FROM asset_faces WHERE id = $1")
        .bind(face_id).fetch_one(db.pool()).await.unwrap();
    assert_eq!(face_vis, "locked");

    let partner_face_ref: Option<Uuid> = sqlx::query_scalar(
        "SELECT face_asset_id FROM person_profiles WHERE owner_id = $1 AND person_group_id = $2",
    )
    .bind(partner.id.into_inner()).bind(pg_id).fetch_one(db.pool()).await.unwrap();
    assert_eq!(partner_face_ref, None);

    // Search leak check across ALL actors:
    let empty_filter = SearchFilter::default();
    let order = SearchOrder::default();

    // 1. Un-elevated owner: sees ONLY public_asset, NEVER secret
    let s1 = AssetScope::resolve(db, &unelevated_owner, &empty_filter, now, true).await.unwrap();
    let r1 = search_asset_ids(db, &empty_filter, &s1, &order, 100, 0).await.unwrap();
    assert!(!r1.contains(&secret.into_inner()));
    assert!(r1.contains(&public_asset.into_inner()));

    // 2. Partner (even if partner is PIN-elevated for THEIR own vault!): NEVER sees owner's locked asset
    let elevated_partner = partner.principal(true, now);
    let s2 = AssetScope::resolve(db, &elevated_partner, &empty_filter, now, true).await.unwrap();
    let r2 = search_asset_ids(db, &empty_filter, &s2, &order, 100, 0).await.unwrap();
    assert!(!r2.contains(&secret.into_inner()));
    assert!(r2.contains(&public_asset.into_inner()));

    // 3. Album member & Group member querying the shared album: NEVER sees secret
    let album_filter = SearchFilter {
        root: SearchFilterBranch {
            album_ids: Some(IdsFilter { any: Some(vec![album.into_inner()]), all: None, none: None }),
            ..Default::default()
        },
        or: None,
    };
    for p in [album_member.principal(false, now), group_member.principal(false, now)] {
        let sc = AssetScope::resolve(db, &p, &album_filter, now, true).await.unwrap();
        let res = search_asset_ids(db, &album_filter, &sc, &order, 100, 0).await.unwrap();
        assert!(!res.contains(&secret.into_inner()));
        assert!(res.contains(&public_asset.into_inner()));
    }

    // 4. Shared-link visitor querying the album: NEVER sees secret
    let link_principal = Principal {
        user_id: owner.id,
        cluster_group_id: cg,
        is_admin: false,
        is_service_principal: false,
        session: None,
        api_key: None,
        shared_link: Some(SharedLinkCtx {
            id: link_id,
            owner_id: owner.id,
            link_type: SharedLinkType::Album,
            album_id: Some(album),
            smart_album_id: None,
            memory_id: None,
            allow_upload: false,
            allow_download: true,
            show_exif: true,
            show_people: false,
        }),
    };
    let sl_scope = AssetScope::resolve(db, &link_principal, &album_filter, now, false).await.unwrap();
    let sl_res = search_asset_ids(db, &album_filter, &sl_scope, &order, 100, 0).await.unwrap();
    assert!(!sl_res.contains(&secret.into_inner()));
    assert!(sl_res.contains(&public_asset.into_inner()));

    // 5. ONLY PIN-elevated owner explicitly filtering visibility=locked sees secret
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
    assert!(AssetScope::resolve(db, &unelevated_owner, &locked_filter, now, true).await.is_err());
    let s_lock = AssetScope::resolve(db, &elevated_owner, &locked_filter, now, true).await.unwrap();
    let r_lock = search_asset_ids(db, &locked_filter, &s_lock, &order, 100, 0).await.unwrap();
    assert_eq!(r_lock, vec![secret.into_inner()]);

    // Elevated partner querying visibility=locked NEVER sees owner's locked asset
    let sp_lock = AssetScope::resolve(db, &elevated_partner, &locked_filter, now, true).await.unwrap();
    let rp_lock = search_asset_ids(db, &locked_filter, &sp_lock, &order, 100, 0).await.unwrap();
    assert!(rp_lock.is_empty());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_job_queue_fencing_dedup_rerun_pause_and_singleton() {
    let tdb = TestDb::new().await;
    let queue = JobQueue::new(tdb.db.clone());
    let user = create_user(&tdb.db, "jobs@test.local", "pw", false, None).await;
    let asset = create_asset(&tdb.db, user.id, "img.jpg", AssetVisibility::Timeline).await;

    // 1. Transactional enqueue + dedup coalescing while waiting
    let job = Job::GenerateThumbnails { asset_id: asset, force: false };
    let id1 = queue.enqueue_now(&job, 1, None).await.unwrap();
    let id2 = queue.enqueue_now(&job, 5, None).await.unwrap();
    assert_eq!(id1, id2, "waiting dedup must coalesce to single row");

    // 2. Pause enforced directly inside dequeue SQL
    queue.set_paused(QueueName::ThumbnailGeneration, true).await.unwrap();
    let leased_paused = queue.lease(QueueName::ThumbnailGeneration, "w1", 5, Duration::from_secs(30)).await.unwrap();
    assert!(leased_paused.is_empty());
    queue.set_paused(QueueName::ThumbnailGeneration, false).await.unwrap();

    // 3. Lease + active-job rerun_requested coalescing (never lose updates arriving while running!)
    let leased = queue.lease(QueueName::ThumbnailGeneration, "w1", 5, Duration::from_secs(30)).await.unwrap();
    assert_eq!(leased.len(), 1);
    let active = &leased[0];

    let job_updated = Job::GenerateThumbnails { asset_id: asset, force: true };
    let id3 = queue.enqueue_now(&job_updated, 10, None).await.unwrap();
    assert_eq!(id3, active.id, "active dedup sets rerun_requested on running row");

    // 4. Stale lease token rejected (fencing)
    let stale_token = Uuid::now_v7();
    assert!(!queue.heartbeat(active.id, stale_token, Duration::from_secs(30)).await.unwrap());
    assert!(!queue.complete(active.id, stale_token).await.unwrap());

    // 5. Real lease token completes, deletes row, increments metrics, AND re-enqueues rerun!
    assert!(queue.complete(active.id, active.lease_token).await.unwrap());
    let rerun = queue.lease(QueueName::ThumbnailGeneration, "w2", 5, Duration::from_secs(30)).await.unwrap();
    assert_eq!(rerun.len(), 1);
    assert_ne!(rerun[0].id, active.id);
    assert!(queue.complete(rerun[0].id, rerun[0].lease_token).await.unwrap());

    // Verify completed_count = 2 and job_queue has 0 completed rows (zero bloat!)
    let stats = queue.stats().await.unwrap();
    let thumb_stats = stats.iter().find(|s| s.name == QueueName::ThumbnailGeneration.as_str()).unwrap();
    assert_eq!(thumb_stats.completed, 2);
    assert_eq!(thumb_stats.waiting, 0);
    assert_eq!(thumb_stats.active, 0);

    // 6. Singleton queue (facialRecognition) only leases 1 job globally at a time
    let cg1 = create_cluster_group(&tdb.db, None).await;
    let cg2 = create_cluster_group(&tdb.db, None).await;
    queue.enqueue_now(&Job::RecognizeFaces { cluster_group_id: cg1, deferred: false }, 0, None).await.unwrap();
    queue.enqueue_now(&Job::RecognizeFaces { cluster_group_id: cg2, deferred: false }, 0, None).await.unwrap();
    let first = queue.lease(QueueName::FacialRecognition, "w1", 5, Duration::from_secs(30)).await.unwrap();
    assert_eq!(first.len(), 1);
    let second = queue.lease(QueueName::FacialRecognition, "w2", 5, Duration::from_secs(30)).await.unwrap();
    assert!(second.is_empty(), "global singleton queue must block concurrent second lease");

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_search_v2_id_access_checks_and_like_escaping() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let alice = create_user(db, "alice@test.local", "pw", false, None).await;
    let bob = create_user(db, "bob@test.local", "pw", false, None).await;

    let a_lit = create_asset(db, alice.id, "100%_real_photo.jpg", AssetVisibility::Timeline).await;
    let _a_other = create_asset(db, alice.id, "1000XrealXphoto.jpg", AssetVisibility::Timeline).await;

    // Bob's private tag & album must NOT be probeable by Alice
    let bob_album = create_album(db, bob.id, "Bob Secret").await;
    let bob_tag = Uuid::now_v7();
    sqlx::query("INSERT INTO tags (id, user_id, value) VALUES ($1, $2, 'private')")
        .bind(bob_tag)
        .bind(bob.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let alice_p = alice.principal(false, now);

    let probe_album = SearchFilter {
        root: SearchFilterBranch {
            album_ids: Some(IdsFilter { any: Some(vec![bob_album.into_inner()]), all: None, none: None }),
            ..Default::default()
        },
        or: None,
    };
    assert!(AssetScope::resolve(db, &alice_p, &probe_album, now, true).await.is_err());

    let probe_tag = SearchFilter {
        root: SearchFilterBranch {
            tag_ids: Some(IdsFilter { any: Some(vec![bob_tag]), all: None, none: None }),
            ..Default::default()
        },
        or: None,
    };
    assert!(AssetScope::resolve(db, &alice_p, &probe_tag, now, true).await.is_err());

    // LIKE escaping: "100%_real" matches ONLY "100%_real_photo.jpg", NOT "1000XrealXphoto.jpg"
    let like_filter = SearchFilter {
        root: SearchFilterBranch {
            original_file_name: Some(StringPatternFilter {
                like: Some("100%_real".into()),
                ..Default::default()
            }),
            ..Default::default()
        },
        or: None,
    };
    let sc = AssetScope::resolve(db, &alice_p, &like_filter, now, true).await.unwrap();
    let res = search_asset_ids(db, &like_filter, &sc, &SearchOrder::default(), 50, 0).await.unwrap();
    assert_eq!(res, vec![a_lit.into_inner()]);

    // Verify all 172+ permissions parsed accurately
    assert!(Permission::all().len() >= 180);
    assert_eq!(Permission::from_str_opt("asset.read"), Some(Permission::AssetRead));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_pgvector_partitioned_halfvec_hnsw_and_sync_xid8_horizon() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;

    let user = create_user(db, "ai@test.local", "pw", false, None).await;
    let a1 = create_asset(db, user.id, "sunset_beach.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(db, user.id, "snowy_mountain.jpg", AssetVisibility::Timeline).await;

    // 1. Insert 512-d halfvec embeddings into seeded default CLIP partition
    let v1 = HalfVector::from_f32_slice(&StubMlClient::deterministic_vec(b"sunset", 512));
    let v2 = HalfVector::from_f32_slice(&StubMlClient::deterministic_vec(b"mountain", 512));
    let model_id = Uuid::parse_str("01900000-0000-7000-8000-000000000101").unwrap();

    sqlx::query(
        "INSERT INTO asset_embeddings (embedding_space_id, asset_id, ai_model_id, modality, frame_offset_ms, embedding)
         VALUES ($1, $2, $4, 'image', 0, $5), ($1, $3, $4, 'image', 0, $6)",
    )
    .bind(DEFAULT_CLIP_SPACE_ID.into_inner())
    .bind(a1.into_inner())
    .bind(a2.into_inner())
    .bind(model_id)
    .bind(&v1)
    .bind(&v2)
    .execute(db.pool())
    .await
    .unwrap();

    // 2. Run cosine search with pgvector 0.8 iterative_scan = relaxed_order
    let mut tx = db.begin().await.unwrap();
    sqlx::query("SET LOCAL hnsw.iterative_scan = relaxed_order").execute(tx.as_conn()).await.unwrap();
    sqlx::query("SET LOCAL hnsw.max_scan_tuples = 2000").execute(tx.as_conn()).await.unwrap();
    let best: Uuid = sqlx::query_scalar(
        "SELECT asset_id FROM asset_embeddings
          WHERE embedding_space_id = '01900000-0000-7000-8000-000000000001'::uuid
          ORDER BY (embedding::halfvec(512)) <=> $1::halfvec(512)
          LIMIT 1",
    )
    .bind(&v1)
    .fetch_one(tx.as_conn())
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(best, a1.into_inner());

    // 3. Dynamically create a 768-d embedding space partition (zero-downtime multi-model upgrade)
    let siglip_space = Uuid::now_v7();
    sqlx::query("INSERT INTO embedding_spaces (id, name, task, dimensions, is_active) VALUES ($1, 'siglip-base-768', 'clip', 768, false)")
        .bind(siglip_space)
        .execute(db.pool())
        .await
        .unwrap();
    let part_name: String = sqlx::query_scalar("SELECT public.ensure_embedding_space_partition($1, 768)")
        .bind(siglip_space)
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert!(part_name.starts_with("asset_embeddings_sp_"));

    // Dimension CHECK rejects wrong-sized 512-d vector inserted into 768-d partition
    let wrong_dim_res = sqlx::query(
        "INSERT INTO asset_embeddings (embedding_space_id, asset_id, ai_model_id, modality, frame_offset_ms, embedding)
         VALUES ($1, $2, $3, 'image', 0, $4)",
    )
    .bind(siglip_space)
    .bind(a1.into_inner())
    .bind(model_id)
    .bind(&v1)
    .execute(db.pool())
    .await;
    assert!(wrong_dim_res.is_err(), "CHECK (vector_dims(embedding) = 768) must reject 512-d vector");

    // 4. Sync changelog trigger + xid8 horizon test:
    // Because pg_snapshot_xmin is cluster-wide, concurrent tests on the shared PG server may briefly
    // pin xmin below this transaction's txid until they commit; wait up to 2s for xmin to advance.
    sqlx::query("DELETE FROM assets WHERE id = $1")
        .bind(a1.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let mut found = false;
    for _ in 0..40 {
        let (_xmin, entries) = read_user_changelog(db, user.id.into_inner(), user.cluster_group_id.into_inner(), 0, 0, 100)
            .await
            .unwrap();
        if entries.iter().any(|e| e.entity_type == "AssetDeleteV1" && e.entity_id == a1.into_inner()) {
            found = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        found,
        "statement-level AFTER DELETE trigger must record AssetDeleteV1 below xmin horizon"
    );

    tdb.cleanup().await;
}
