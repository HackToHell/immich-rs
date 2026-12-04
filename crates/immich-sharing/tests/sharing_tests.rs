use chrono::{Duration, Utc};
use immich_core::search::{IdsFilter, SearchFilter, SearchFilterBranch, SearchOrder};
use immich_core::{
    AccessEvaluator, ApiError, ApiKeyCtx, AssetId, AssetVisibility, Clock, EvaluationMode,
    GrantRole, MemoryId, Permission, PersonGroupId, PersonUpdateStrategy, Principal, QueueName,
    ResourceKind, SharedLinkCtx, SharedLinkType, SharingDirection, UserGroupRole,
    DEFAULT_CLIP_SPACE_ID,
};
use immich_db::{read_user_changelog, search_asset_ids, AssetScope, JobQueue, SyncChangelogEntry};

async fn read_changelog_settled(
    db: &immich_db::Db,
    user_id: Uuid,
    cluster_group_id: Uuid,
) -> Vec<SyncChangelogEntry> {
    let max_txid: Option<i64> = sqlx::query_scalar(
        "SELECT MAX(txid::text::bigint) FROM sync_changelog",
    )
    .fetch_one(db.pool())
    .await
    .unwrap();

    if let Some(target_txid) = max_txid {
        for _ in 0..40 {
            let xmin = immich_db::current_safe_xid_horizon(db).await.unwrap();
            if xmin > target_txid {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    let (_xmin, entries) = read_user_changelog(db, user_id, cluster_group_id, 0, 0, 100)
        .await
        .unwrap();
    entries
}
use immich_sharing::{
    ActivityKind, ActivityLevel, ActivityService, ActivityTarget, AddAlbumGroupItem,
    AddAlbumUserItem, AlbumService, ClusterGroupAndPeopleService, CreateActivityRequest,
    CreateAlbumRequest, CreateClusterGroupRequest, CreateGrantRequest, CreateSharedLinkRequest,
    CreateSmartAlbumRequest, CreateTagRequest, CreateUserGroupRequest, GrantService,
    PartnerService, SharedLinkService, SmartAlbumService, TagService, UnifiedAccessEvaluator,
    UpdatePersonRequest, UpdateSmartAlbumRequest, UpdateTagRequest, UserGroupService,
};
use immich_testkit::{
    add_user_to_group, create_album, create_album_shared_link, create_asset, create_cluster_group,
    create_partner, create_user, create_user_group, grant_album_to_group, FakeClock,
    StubMlClient, TestDb,
};
use pgvector::HalfVector;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[tokio::test]
async fn test_unified_access_evaluator_matrix_and_locked_exclusion() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let clock = Arc::new(FakeClock::now_utc());
    let now = clock.now();
    let eval = UnifiedAccessEvaluator::with_clock(db.clone(), clock.clone());

    let cg = create_cluster_group(db, Some("SharedCG")).await;
    let owner = create_user(db, "owner@sharing.local", "pw", false, Some(cg)).await;
    let direct_user = create_user(db, "direct@sharing.local", "pw", false, Some(cg)).await;
    let group_user = create_user(db, "group@sharing.local", "pw", false, None).await;
    let partner = create_user(db, "partner@sharing.local", "pw", false, Some(cg)).await;
    let stranger = create_user(db, "stranger@sharing.local", "pw", false, None).await;

    let public_asset = create_asset(db, owner.id, "public.jpg", AssetVisibility::Timeline).await;
    let locked_asset = create_asset(db, owner.id, "vault.jpg", AssetVisibility::Locked).await;
    let direct_asset = create_asset(db, owner.id, "direct.jpg", AssetVisibility::Timeline).await;

    // Album with public_asset, shared with direct_user (with expiry) and group (no download)
    let album = create_album(db, owner.id, "Vacation").await;
    sqlx::query("INSERT INTO album_assets (album_id, asset_id) VALUES ($1, $2)")
        .bind(album.into_inner())
        .bind(public_asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let grant_svc = GrantService::with_clock(db.clone(), clock.clone());
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Album,
                resource_id: album.into_inner(),
                grantee_user_id: Some(direct_user.id),
                grantee_group_id: None,
                role: GrantRole::Editor,
                can_download: Some(true),
                can_upload: Some(true),
                can_comment: Some(false),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: Some(now + Duration::hours(1)),
            },
        )
        .await
        .unwrap();

    let grp = create_user_group(db, owner.id, "Viewers").await;
    add_user_to_group(db, grp, group_user.id).await;
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Album,
                resource_id: album.into_inner(),
                grantee_user_id: None,
                grantee_group_id: Some(grp),
                role: GrantRole::Viewer,
                can_download: Some(false),
                can_upload: Some(false),
                can_comment: Some(true),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();

    // Direct asset grant with explicit capability matrix
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Asset,
                resource_id: direct_asset.into_inner(),
                grantee_user_id: Some(stranger.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(false),
                can_upload: Some(false),
                can_comment: Some(false),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();

    // Locked asset cannot be granted directly
    assert!(grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Asset,
                resource_id: locked_asset.into_inner(),
                grantee_user_id: Some(stranger.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(false),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .is_err());

    // Partner sharing
    create_partner(db, owner.id, partner.id, false).await;

    // 1) Locked asset visibility matrix:
    // - Non-elevated owner: denied
    assert!(!eval
        .check_access(
            &owner.principal(false, now),
            ResourceKind::Asset,
            Permission::AssetRead,
            locked_asset.into_inner()
        )
        .await
        .unwrap());
    // - Elevated owner: allowed
    assert!(eval
        .check_access(
            &owner.principal(true, now),
            ResourceKind::Asset,
            Permission::AssetRead,
            locked_asset.into_inner()
        )
        .await
        .unwrap());
    // - Elevated partner: STILL denied!
    assert!(!eval
        .check_access(
            &partner.principal(true, now),
            ResourceKind::Asset,
            Permission::AssetRead,
            locked_asset.into_inner()
        )
        .await
        .unwrap());
    // - Service principal for owner: NEVER elevated -> denied!
    assert!(!eval
        .check_access(
            &Principal::service_for_user(owner.id, owner.cluster_group_id),
            ResourceKind::Asset,
            Permission::AssetRead,
            locked_asset.into_inner()
        )
        .await
        .unwrap());

    // 2) Capability matrix checks:
    // - direct_user (editor, can_download=true, can_comment=false)
    let du_p = direct_user.principal(false, now);
    assert!(eval
        .check_access(&du_p, ResourceKind::Album, Permission::AlbumUpdate, album.into_inner())
        .await
        .unwrap());
    assert!(eval
        .check_access(&du_p, ResourceKind::Album, Permission::AlbumDownload, album.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&du_p, ResourceKind::Album, Permission::ActivityCreate, album.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&du_p, ResourceKind::Album, Permission::AlbumDelete, album.into_inner())
        .await
        .unwrap());

    // - group_user (viewer, can_download=false, can_comment=true)
    let gu_p = group_user.principal(false, now);
    assert!(eval
        .check_access(&gu_p, ResourceKind::Album, Permission::AlbumRead, album.into_inner())
        .await
        .unwrap());
    assert!(eval
        .check_access(&gu_p, ResourceKind::Asset, Permission::AssetRead, public_asset.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&gu_p, ResourceKind::Asset, Permission::AssetDownload, public_asset.into_inner())
        .await
        .unwrap());
    assert!(eval
        .check_access(&gu_p, ResourceKind::Album, Permission::ActivityCreate, album.into_inner())
        .await
        .unwrap());

    // - stranger with direct asset grant (can_read=true, can_download=false)
    let st_p = stranger.principal(false, now);
    assert!(eval
        .check_access(&st_p, ResourceKind::Asset, Permission::AssetRead, direct_asset.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&st_p, ResourceKind::Asset, Permission::AssetDownload, direct_asset.into_inner())
        .await
        .unwrap());

    // - partner sees public_asset + direct_asset even when in_timeline = false
    let pa_p = partner.principal(false, now);
    assert!(eval
        .check_access(&pa_p, ResourceKind::Asset, Permission::AssetRead, public_asset.into_inner())
        .await
        .unwrap());
    assert!(eval
        .check_access(&pa_p, ResourceKind::PartnerCollection, Permission::PartnerRead, owner.id.into_inner())
        .await
        .unwrap());

    // 3) Shared link evaluation
    let (link_id, _) = create_album_shared_link(db, owner.id, album).await;
    let link_p = Principal {
        user_id: owner.id,
        cluster_group_id: owner.cluster_group_id,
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
    assert!(eval
        .check_access(&link_p, ResourceKind::Asset, Permission::AssetRead, public_asset.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&link_p, ResourceKind::Asset, Permission::AssetRead, direct_asset.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&link_p, ResourceKind::Asset, Permission::AssetRead, locked_asset.into_inner())
        .await
        .unwrap());

    // 4) API key permission scope respected
    let mut perms = HashSet::new();
    perms.insert(Permission::AssetRead);
    let limited_key_p = Principal {
        user_id: owner.id,
        cluster_group_id: owner.cluster_group_id,
        is_admin: false,
        is_service_principal: false,
        session: None,
        api_key: Some(ApiKeyCtx {
            id: immich_core::ApiKeyId::new(),
            permissions: perms,
        }),
        shared_link: None,
    };
    assert!(eval
        .check_access(&limited_key_p, ResourceKind::Asset, Permission::AssetRead, public_asset.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&limited_key_p, ResourceKind::Asset, Permission::AssetDownload, public_asset.into_inner())
        .await
        .unwrap());

    // 5) Grant expiration enforced by FakeClock
    clock.advance(Duration::hours(2));
    assert!(!eval
        .check_access(&du_p, ResourceKind::Album, Permission::AlbumRead, album.into_inner())
        .await
        .unwrap());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_user_groups_owner_only_mutation_and_set_difference_revocation() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let clock = Arc::new(FakeClock::now_utc());
    let now = clock.now();

    let owner = create_user(db, "gowner@test.local", "pw", false, None).await;
    let server_admin = create_user(db, "sysadmin@test.local", "pw", true, None).await;
    let group_admin = create_user(db, "gadmin@test.local", "pw", false, None).await;
    let alice = create_user(db, "alice@test.local", "pw", false, None).await;
    let bob = create_user(db, "bob@test.local", "pw", false, None).await;

    let ug_svc = UserGroupService::with_clock(db.clone(), clock.clone());
    let grant_svc = GrantService::with_clock(db.clone(), clock.clone());

    let grp1 = ug_svc
        .create_group(
            &owner.principal(false, now),
            CreateUserGroupRequest {
                name: "Family".into(),
                description: "Close family".into(),
                avatar_color: None,
                member_ids: vec![alice.id],
            },
        )
        .await
        .unwrap();
    let grp2 = ug_svc
        .create_group(
            &owner.principal(false, now),
            CreateUserGroupRequest {
                name: "Travelers".into(),
                description: "".into(),
                avatar_color: None,
                member_ids: vec![alice.id],
            },
        )
        .await
        .unwrap();

    // Add group_admin with role = Admin
    ug_svc
        .add_members(
            &owner.principal(false, now),
            grp1.id,
            &[group_admin.id],
            UserGroupRole::Admin,
        )
        .await
        .unwrap();

    // CRITICAL: Neither group_admin (role='admin') NOR server_admin (is_admin=true) can mutate membership!
    let res_gadmin = ug_svc
        .add_members(
            &group_admin.principal(false, now),
            grp1.id,
            &[bob.id],
            UserGroupRole::Member,
        )
        .await;
    assert!(matches!(res_gadmin, Err(ApiError::Forbidden(_))));

    let res_sysadmin = ug_svc
        .remove_member(&server_admin.principal(false, now), grp1.id, alice.id)
        .await;
    assert!(matches!(res_sysadmin, Err(ApiError::Forbidden(_))));

    // Set-difference revocation fanout test:
    // - album_only_g1 granted ONLY via grp1
    // - album_both granted via BOTH grp1 AND grp2
    let album_only_g1 = create_album(db, owner.id, "OnlyG1").await;
    let album_both = create_album(db, owner.id, "BothGroups").await;
    grant_album_to_group(db, album_only_g1, grp1.id, owner.id).await;
    grant_album_to_group(db, album_both, grp1.id, owner.id).await;
    grant_album_to_group(db, album_both, grp2.id, owner.id).await;

    // Remove Alice from grp1
    ug_svc
        .remove_member(&owner.principal(false, now), grp1.id, alice.id)
        .await
        .unwrap();

    let entries = read_changelog_settled(
        db,
        alice.id.into_inner(),
        alice.cluster_group_id.into_inner(),
    )
    .await;

    assert!(
        entries.iter().any(|e| {
            e.entity_id == album_only_g1.into_inner()
                && e.recipient_user_id == Some(alice.id.into_inner())
                && e.op == "revoke"
        }),
        "Alice lost all access to album_only_g1 -> tombstone MUST be emitted"
    );
    assert!(
        !entries.iter().any(|e| e.entity_id == album_both.into_inner()),
        "Alice still has access to album_both via grp2 -> NO tombstone may be emitted!"
    );

    // Direct grant expiry sweep with set-difference:
    // Give Alice an expiring direct grant to album_both (she still has grp2), AND an expiring direct grant to album_only_g1.
    let g_exp_both = grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Album,
                resource_id: album_both.into_inner(),
                grantee_user_id: Some(alice.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(true),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: Some(now + Duration::minutes(10)),
            },
        )
        .await
        .unwrap();

    // Also test revoking direct grant while grp2 still grants access -> zero tombstone!
    grant_svc
        .revoke_grant(&owner.principal(false, now), g_exp_both.id)
        .await
        .unwrap();

    let entries2 = read_changelog_settled(
        db,
        alice.id.into_inner(),
        alice.cluster_group_id.into_inner(),
    )
    .await;
    assert!(
        !entries2.iter().any(|e| e.entity_id == album_both.into_inner()),
        "direct grant revocation must suppress trg_audit_grant_delete tombstone when grp2 still provides access"
    );

    // Expiring grant sweep on album_only_g1
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Album,
                resource_id: album_only_g1.into_inner(),
                grantee_user_id: Some(alice.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(true),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: Some(now + Duration::minutes(5)),
            },
        )
        .await
        .unwrap();
    clock.advance(Duration::minutes(10));
    let swept = grant_svc.sweep_expired_grants().await.unwrap();
    assert_eq!(swept, 1);

    // Transfer ownership to group_admin -> now group_admin CAN add bob
    ug_svc
        .transfer_ownership(&owner.principal(false, now), grp1.id, group_admin.id)
        .await
        .unwrap();
    let members = ug_svc
        .add_members(
            &group_admin.principal(false, now),
            grp1.id,
            &[bob.id],
            UserGroupRole::Member,
        )
        .await
        .unwrap();
    assert!(members.iter().any(|m| m.user_id == bob.id));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_albums_v_album_users_and_activities() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let owner = create_user(db, "aowner@test.local", "pw", false, None).await;
    let member = create_user(db, "amember@test.local", "pw", false, None).await;
    let no_comment = create_user(db, "quiet@test.local", "pw", false, None).await;

    let photo = create_asset(db, owner.id, "beach.jpg", AssetVisibility::Timeline).await;
    let locked = create_asset(db, owner.id, "secret.jpg", AssetVisibility::Locked).await;

    let album_svc = AlbumService::new(db.clone());
    let ug_svc = UserGroupService::new(db.clone());
    let act_svc = ActivityService::new(db.clone());
    let grant_svc = GrantService::new(db.clone());

    let grp = ug_svc
        .create_group(
            &owner.principal(false, now),
            CreateUserGroupRequest {
                name: "AlbumGroup".into(),
                description: "".into(),
                avatar_color: None,
                member_ids: vec![member.id],
            },
        )
        .await
        .unwrap();

    // Creating album with [photo, locked] silently excludes locked
    let detail = album_svc
        .create_album(
            &owner.principal(false, now),
            CreateAlbumRequest {
                album_name: "Summer".into(),
                description: "2026".into(),
                asset_ids: vec![photo, locked],
                album_users: vec![],
                is_activity_enabled: Some(true),
                order: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(detail.album.asset_count, 1);
    assert_eq!(detail.assets.len(), 1);
    assert_eq!(detail.assets[0].id, photo);

    // Add group to album -> v_album_users expands member with GREATEST(grant.create_id, member.create_id)
    let after_group = album_svc
        .add_user_groups(
            &owner.principal(false, now),
            detail.album.id,
            &[AddAlbumGroupItem {
                group_id: grp.id,
                role: GrantRole::Editor,
            }],
        )
        .await
        .unwrap();
    assert!(after_group
        .album_users
        .iter()
        .any(|u| u.user.id == member.id));

    let v_album_row: Option<Uuid> = sqlx::query_scalar(
        "SELECT create_id FROM v_album_users WHERE album_id = $1 AND user_id = $2",
    )
    .bind(detail.album.id.into_inner())
    .bind(member.id.into_inner())
    .fetch_optional(db.pool())
    .await
    .unwrap();
    assert!(v_album_row.is_some());

    // Member sees album via list_albums (backed by v_album_users)
    let member_albums = album_svc
        .list_albums(&member.principal(false, now), None, Some(true))
        .await
        .unwrap();
    assert_eq!(member_albums.len(), 1);

    let stats = album_svc
        .get_statistics(&owner.principal(false, now))
        .await
        .unwrap();
    assert_eq!(stats.owned, 1);
    assert_eq!(stats.shared, 1);
    assert_eq!(stats.not_shared, 0);

    // Activities: member can like and comment
    let like = act_svc
        .create_activity(
            &member.principal(false, now),
            CreateActivityRequest {
                album_id: Some(detail.album.id),
                smart_album_id: None,
                memory_id: None,
                asset_id: Some(photo),
                kind: ActivityKind::Like,
                comment: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(like.kind, ActivityKind::Like);

    let comment = act_svc
        .create_activity(
            &member.principal(false, now),
            CreateActivityRequest {
                album_id: Some(detail.album.id),
                smart_album_id: None,
                memory_id: None,
                asset_id: None,
                kind: ActivityKind::Comment,
                comment: Some("Awesome photo!".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(comment.comment.as_deref(), Some("Awesome photo!"));

    // User granted with can_comment = false is rejected
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Album,
                resource_id: detail.album.id.into_inner(),
                grantee_user_id: Some(no_comment.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(false),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();
    assert!(act_svc
        .create_activity(
            &no_comment.principal(false, now),
            CreateActivityRequest {
                album_id: Some(detail.album.id),
                smart_album_id: None,
                memory_id: None,
                asset_id: None,
                kind: ActivityKind::Comment,
                comment: Some("Should fail".into()),
            },
        )
        .await
        .is_err());

    let act_stats = act_svc
        .get_statistics(&owner.principal(false, now), ActivityTarget::Album(detail.album.id), None)
        .await
        .unwrap();
    assert_eq!(act_stats.likes, 1);
    assert_eq!(act_stats.comments, 1);

    let asset_level = act_svc
        .list_activities(
            &member.principal(false, now),
            ActivityTarget::Album(detail.album.id),
            None,
            Some(ActivityLevel::Asset),
        )
        .await
        .unwrap();
    assert_eq!(asset_level.len(), 1);

    // Owner can delete member's activity
    act_svc
        .delete_activity(&owner.principal(false, now), comment.id)
        .await
        .unwrap();

    // Removing asset from album
    let removed = album_svc
        .remove_assets(&owner.principal(false, now), detail.album.id, &[photo])
        .await
        .unwrap();
    assert!(removed[0].success);

    // Deleting album
    album_svc
        .delete_album(&owner.principal(false, now), detail.album.id)
        .await
        .unwrap();

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_smart_albums_materialization_partner_isolation_and_gin_invalidation() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let owner = create_user(db, "sa_owner@test.local", "pw", false, None).await;
    let partner = create_user(db, "sa_partner@test.local", "pw", false, None).await;
    let viewer = create_user(db, "sa_viewer@test.local", "pw", false, None).await;

    // Partner shares timeline with owner!
    create_partner(db, partner.id, owner.id, true).await;

    let fav_owner = create_asset(db, owner.id, "fav_owner.jpg", AssetVisibility::Timeline).await;
    let locked_fav = create_asset(db, owner.id, "locked_fav.jpg", AssetVisibility::Locked).await;
    let fav_partner = create_asset(db, partner.id, "fav_partner.jpg", AssetVisibility::Timeline).await;

    sqlx::query("UPDATE assets SET is_favorite = true WHERE id = ANY($1)")
        .bind(vec![
            fav_owner.into_inner(),
            locked_fav.into_inner(),
            fav_partner.into_inner(),
        ])
        .execute(db.pool())
        .await
        .unwrap();

    let sa_svc = SmartAlbumService::new(db.clone());
    let link_svc = SharedLinkService::new(db.clone());
    let grant_svc = GrantService::new(db.clone());

    // 1) Reject filter referencing another smart album
    assert!(sa_svc
        .create(
            &owner.principal(false, now),
            CreateSmartAlbumRequest {
                name: "Recursive".into(),
                description: "".into(),
                filter_ast: serde_json::json!({ "smartAlbumIds": { "any": [Uuid::now_v7()] } }),
                semantic_query: None,
                semantic_space_id: None,
                semantic_embedding: None,
                semantic_threshold: None,
                order: None,
                max_assets: None,
                evaluation_mode: None,
                include_partner_assets: None,
                is_activity_enabled: None,
            },
        )
        .await
        .is_err());

    // 2) Materialize with default include_partner_assets = false:
    //    MUST include fav_owner, MUST NOT leak locked_fav, MUST NOT leak fav_partner!
    let sa = sa_svc
        .create(
            &owner.principal(true, now), // even if owner is PIN-elevated when creating!
            CreateSmartAlbumRequest {
                name: "My Favorites".into(),
                description: "".into(),
                filter_ast: serde_json::json!({ "isFavorite": { "eq": true } }),
                semantic_query: None,
                semantic_space_id: None,
                semantic_embedding: None,
                semantic_threshold: None,
                order: None,
                max_assets: None,
                evaluation_mode: Some(EvaluationMode::Materialized),
                include_partner_assets: None, // defaults to false
                is_activity_enabled: Some(true),
            },
        )
        .await
        .unwrap();

    assert!(!sa.include_partner_assets);
    assert_eq!(sa.asset_count, 1);
    assert!(sa.last_evaluated_at.is_some());

    let assets = sa_svc
        .get_assets(&owner.principal(true, now), sa.id, 100, 0)
        .await
        .unwrap();
    let ids: Vec<AssetId> = assets.iter().map(|a| a.id).collect();
    assert_eq!(ids, vec![fav_owner]);
    assert!(!ids.contains(&locked_fav));
    assert!(!ids.contains(&fav_partner));

    // Share SmartAlbum with viewer -> viewer gets fav_owner only
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::SmartAlbum,
                resource_id: sa.id.into_inner(),
                grantee_user_id: Some(viewer.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(true),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();
    let viewer_assets = sa_svc
        .get_assets(&viewer.principal(false, now), sa.id, 100, 0)
        .await
        .unwrap();
    assert_eq!(viewer_assets.len(), 1);
    assert_eq!(viewer_assets[0].id, fav_owner);

    // 3) Create shared link on materialized smart album, then verify switching to `live` is REJECTED!
    let link = link_svc
        .create(
            &owner.principal(false, now),
            CreateSharedLinkRequest {
                link_type: SharedLinkType::SmartAlbum,
                album_id: None,
                smart_album_id: Some(sa.id),
                memory_id: None,
                asset_ids: vec![],
                description: None,
                password: None,
                expires_at: None,
                allow_upload: None,
                allow_download: Some(true),
                show_exif: Some(true),
                show_people: Some(false),
                slug: None,
            },
        )
        .await
        .unwrap();

    assert!(sa_svc
        .update(
            &owner.principal(false, now),
            sa.id,
            UpdateSmartAlbumRequest {
                evaluation_mode: Some(EvaluationMode::Live),
                ..Default::default()
            },
        )
        .await
        .is_err());

    // Verify legacy list hides SMART_ALBUM shared link, non-legacy shows it
    let legacy_links = link_svc
        .list(&owner.principal(false, now), None, true)
        .await
        .unwrap();
    assert!(legacy_links.is_empty());
    let all_links = link_svc
        .list(&owner.principal(false, now), None, false)
        .await
        .unwrap();
    assert_eq!(all_links.len(), 1);
    assert_eq!(all_links[0].id, link.id);

    // 4) Live smart album cannot be targeted by shared link
    let live_sa = sa_svc
        .create(
            &owner.principal(false, now),
            CreateSmartAlbumRequest {
                name: "LiveFavs".into(),
                description: "".into(),
                filter_ast: serde_json::json!({ "isFavorite": { "eq": true } }),
                semantic_query: None,
                semantic_space_id: None,
                semantic_embedding: None,
                semantic_threshold: None,
                order: None,
                max_assets: None,
                evaluation_mode: Some(EvaluationMode::Live),
                include_partner_assets: Some(true),
                is_activity_enabled: Some(true),
            },
        )
        .await
        .unwrap();
    assert!(link_svc
        .create(
            &owner.principal(false, now),
            CreateSharedLinkRequest {
                link_type: SharedLinkType::SmartAlbum,
                album_id: None,
                smart_album_id: Some(live_sa.id),
                memory_id: None,
                asset_ids: vec![],
                description: None,
                password: None,
                expires_at: None,
                allow_upload: None,
                allow_download: None,
                show_exif: None,
                show_people: None,
                slug: None,
            },
        )
        .await
        .is_err());

    // 5) Semantic + referenced_fields GIN invalidation check
    let v_sun = StubMlClient::deterministic_vec(b"sunny", 512);
    let model_id = Uuid::parse_str("01900000-0000-7000-8000-000000000101").unwrap();
    sqlx::query(
        "INSERT INTO asset_embeddings (embedding_space_id, asset_id, ai_model_id, modality, frame_offset_ms, embedding)
         VALUES ($1, $2, $3, 'image', 0, $4)",
    )
    .bind(DEFAULT_CLIP_SPACE_ID.into_inner())
    .bind(fav_owner.into_inner())
    .bind(model_id)
    .bind(HalfVector::from_f32_slice(&v_sun))
    .execute(db.pool())
    .await
    .unwrap();

    let sa_sem = sa_svc
        .create(
            &owner.principal(false, now),
            CreateSmartAlbumRequest {
                name: "SemanticFavs".into(),
                description: "".into(),
                filter_ast: serde_json::json!({ "city": { "eq": "Oslo" } }),
                semantic_query: Some("sunny".into()),
                semantic_space_id: Some(DEFAULT_CLIP_SPACE_ID),
                semantic_embedding: Some(v_sun),
                semantic_threshold: Some(0.5),
                order: None,
                max_assets: None,
                evaluation_mode: Some(EvaluationMode::Materialized),
                include_partner_assets: None,
                is_activity_enabled: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(sa_sem.asset_count, 0);

    // Enqueue affected smart albums using referenced_fields && changed_fields
    let enq_miss = sa_svc
        .enqueue_affected_smart_albums(owner.id, &["rating".to_string()])
        .await
        .unwrap();
    assert!(enq_miss.is_empty());

    let enq_hit = sa_svc
        .enqueue_affected_smart_albums(owner.id, &["isFavorite".to_string()])
        .await
        .unwrap();
    assert_eq!(enq_hit, vec![sa.id]);

    let jq = JobQueue::new(db.clone());
    let queued = jq
        .list_jobs(QueueName::BackgroundTask, Some("waiting"), 10)
        .await
        .unwrap();
    assert_eq!(queued.len(), 1);

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_partners_and_shared_links_password_argon2() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let alice = create_user(db, "p_alice@test.local", "pw", false, None).await;
    let bob = create_user(db, "p_bob@test.local", "pw", false, None).await;
    let photo = create_asset(db, alice.id, "shared.jpg", AssetVisibility::Timeline).await;
    let locked = create_asset(db, alice.id, "locked.jpg", AssetVisibility::Locked).await;

    let partner_svc = PartnerService::new(db.clone());
    let link_svc = SharedLinkService::new(db.clone());

    let created = partner_svc
        .create_partner(&alice.principal(false, now), bob.id, Some(false))
        .await
        .unwrap();
    assert!(!created.in_timeline);

    // Grantee (bob) updates his own partner_preferences.in_timeline
    let updated = partner_svc
        .update_partner_preferences(&bob.principal(false, now), alice.id, true)
        .await
        .unwrap();
    assert!(updated.in_timeline);

    let shared_with_bob = partner_svc
        .list_partners(&bob.principal(false, now), SharingDirection::SharedWith)
        .await
        .unwrap();
    assert_eq!(shared_with_bob.len(), 1);
    assert!(shared_with_bob[0].in_timeline);

    // Shared link with password & slug (locked asset filtered out)
    let link = link_svc
        .create(
            &alice.principal(false, now),
            CreateSharedLinkRequest {
                link_type: SharedLinkType::Individual,
                album_id: None,
                smart_album_id: None,
                memory_id: None,
                asset_ids: vec![photo, locked],
                description: Some("Secret share".into()),
                password: Some("hunter2".into()),
                expires_at: None,
                allow_upload: Some(false),
                allow_download: Some(true),
                show_exif: Some(false),
                show_people: Some(false),
                slug: Some("alice-pics".into()),
            },
        )
        .await
        .unwrap();

    // Without password -> password_required = true, authenticated = false
    let prompt = link_svc.login_by_key_or_slug("alice-pics", None).await.unwrap();
    assert!(prompt.password_required);
    assert!(!prompt.authenticated);
    assert!(prompt.asset_ids.is_empty());

    // Wrong password -> Unauthorized
    assert!(matches!(
        link_svc.login_by_key_or_slug(&link.key, Some("wrong")).await,
        Err(ApiError::Unauthorized(_))
    ));

    // Correct password -> authenticated = true, only unlocked photo returned
    let ok = link_svc
        .login_by_key_or_slug("alice-pics", Some("hunter2"))
        .await
        .unwrap();
    assert!(ok.authenticated);
    assert_eq!(ok.asset_ids, vec![photo]);

    // Remove partner emits PartnerDeleteV1 changelog
    partner_svc
        .remove_partner(&alice.principal(false, now), bob.id)
        .await
        .unwrap();
    let entries = read_changelog_settled(
        db,
        bob.id.into_inner(),
        bob.cluster_group_id.into_inner(),
    )
    .await;
    assert!(entries
        .iter()
        .any(|e| e.entity_type == "PartnerDeleteV1" && e.entity_id == alice.id.into_inner()));

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_cluster_group_join_share_person_and_leave_forking() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let alice = create_user(db, "cg_alice@test.local", "pw", false, None).await;
    let bob = create_user(db, "cg_bob@test.local", "pw", false, None).await;
    let outsider = create_user(db, "cg_outsider@test.local", "pw", false, None).await;

    let a_photo = create_asset(db, alice.id, "a.jpg", AssetVisibility::Timeline).await;
    let b_photo = create_asset(db, bob.id, "b.jpg", AssetVisibility::Timeline).await;

    let svc = ClusterGroupAndPeopleService::new(db.clone());

    // Bob creates a person_group in his own cluster group before joining Alice
    let bob_pg = PersonGroupId::new();
    sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
        .bind(bob_pg.into_inner())
        .bind(bob.cluster_group_id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let bob_face = Uuid::now_v7();
    sqlx::query("INSERT INTO asset_faces (id, asset_id, person_group_id, image_width, image_height, bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2) VALUES ($1, $2, $3, 100, 100, 0, 0, 50, 50)")
        .bind(bob_face)
        .bind(b_photo.into_inner())
        .bind(bob_pg.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    sqlx::query("INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name, face_asset_id) VALUES ($1, $2, $3, 'BobSelf', $4)")
        .bind(bob.id.into_inner())
        .bind(bob_pg.into_inner())
        .bind(bob.cluster_group_id.into_inner())
        .bind(bob_face)
        .execute(db.pool())
        .await
        .unwrap();

    // Alice invites Bob to Alice's cluster group
    let req = svc
        .create_request(
            &alice.principal(false, now),
            CreateClusterGroupRequest {
                target_user_id: Some(bob.id),
                cluster_group_id: None,
            },
        )
        .await
        .unwrap();

    // Bob accepts -> Bob and bob_pg move into Alice's cluster_group_id
    let new_cg = svc
        .accept_request(&bob.principal(false, now), req.id)
        .await
        .unwrap();
    assert_eq!(new_cg, alice.cluster_group_id);

    let mut bob_updated = bob.clone();
    bob_updated.cluster_group_id = new_cg;

    let cg_users = svc.list_users(&alice.principal(false, now)).await.unwrap();
    assert_eq!(cg_users.len(), 2);

    // Cross-cluster share_person to outsider MUST fail
    assert!(svc
        .share_person(
            &bob_updated.principal(false, now),
            bob_pg,
            outsider.id,
            GrantRole::Editor,
        )
        .await
        .is_err());

    // Share Bob's person with Alice (same cluster group) -> auto-creates Alice's person_profiles row!
    svc.share_person(
        &bob_updated.principal(false, now),
        bob_pg,
        alice.id,
        GrantRole::Editor,
    )
    .await
    .unwrap();

    let alice_view = svc
        .get_person(&alice.principal(false, now), bob_pg)
        .await
        .unwrap();
    assert_eq!(alice_view.name, "BobSelf");

    // Alice updates with SelfOnly -> Bob's name unchanged
    svc.update_person(
        &alice.principal(false, now),
        bob_pg,
        UpdatePersonRequest {
            name: Some("Bobby".into()),
            update_strategy: Some(PersonUpdateStrategy::SelfOnly),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let bob_view = svc
        .get_person(&bob_updated.principal(false, now), bob_pg)
        .await
        .unwrap();
    assert_eq!(bob_view.name, "BobSelf");

    // Alice updates with Everyone -> propagates to Bob's profile too!
    svc.update_person(
        &alice.principal(false, now),
        bob_pg,
        UpdatePersonRequest {
            name: Some("Robert".into()),
            update_strategy: Some(PersonUpdateStrategy::Everyone),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let bob_view2 = svc
        .get_person(&bob_updated.principal(false, now), bob_pg)
        .await
        .unwrap();
    assert_eq!(bob_view2.name, "Robert");

    // Also add an Alice face into bob_pg so bob_pg is shared before Bob leaves!
    let alice_face = Uuid::now_v7();
    sqlx::query("INSERT INTO asset_faces (id, asset_id, person_group_id, image_width, image_height, bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2) VALUES ($1, $2, $3, 100, 100, 0, 0, 50, 50)")
        .bind(alice_face)
        .bind(a_photo.into_inner())
        .bind(bob_pg.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    // Bob leaves cluster group -> forks bob_pg cleanly into Bob's new cluster group!
    let forked_cg = svc
        .leave_cluster_group(&bob_updated.principal(false, now))
        .await
        .unwrap();
    assert_ne!(forked_cg, alice.cluster_group_id);

    // Alice still retains bob_pg in her cluster group, while Bob's face is now in a forked person_group in forked_cg!
    let bob_face_pg: (Uuid, Uuid) = sqlx::query_as(
        "SELECT person_group_id, cluster_group_id FROM asset_faces WHERE id = $1",
    )
    .bind(bob_face)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_ne!(bob_face_pg.0, bob_pg.into_inner());
    assert_eq!(bob_face_pg.1, forked_cg.into_inner());

    let alice_face_pg: (Uuid, Uuid) = sqlx::query_as(
        "SELECT person_group_id, cluster_group_id FROM asset_faces WHERE id = $1",
    )
    .bind(alice_face)
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert_eq!(alice_face_pg.0, bob_pg.into_inner());
    assert_eq!(alice_face_pg.1, alice.cluster_group_id.into_inner());

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_hierarchical_tags_closure_rename_move_and_search() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let user = create_user(db, "tags@test.local", "pw", false, None).await;
    let p = user.principal(false, now);
    let a1 = create_asset(db, user.id, "oslo.jpg", AssetVisibility::Timeline).await;
    let a2 = create_asset(db, user.id, "paris.jpg", AssetVisibility::Timeline).await;

    let tag_svc = TagService::new(db.clone());
    let norway = tag_svc
        .create_tag(
            &p,
            CreateTagRequest {
                name: "Travel/Europe/Norway".into(),
                color: Some("#00ff00".into()),
                parent_id: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(norway.name, "Norway");
    assert_eq!(norway.value, "Travel/Europe/Norway");

    let all_tags = tag_svc.list_tags(&p).await.unwrap();
    assert_eq!(all_tags.len(), 3);
    let travel = all_tags.iter().find(|t| t.value == "Travel").unwrap();
    let europe = all_tags.iter().find(|t| t.value == "Travel/Europe").unwrap();

    // Closure table has depth 0, 1, 2
    let desc = tag_svc.get_descendant_tag_ids(&p, travel.id).await.unwrap();
    assert_eq!(desc, vec![travel.id, europe.id, norway.id]);

    // Tag asset with leaf tag `Norway` -> Search v2 querying `Travel` finds it via `tag_closure`!
    tag_svc.tag_assets(&p, norway.id, &[a1]).await.unwrap();

    let filter = SearchFilter {
        root: SearchFilterBranch {
            tag_ids: Some(IdsFilter {
                any: Some(vec![travel.id.into_inner()]),
                all: None,
                none: None,
            }),
            ..Default::default()
        },
        or: None,
    };
    let scope = AssetScope::resolve(db, &p, &filter, now, true).await.unwrap();
    let hits = search_asset_ids(db, &filter, &scope, &SearchOrder::default(), 50, 0)
        .await
        .unwrap();
    assert_eq!(hits, vec![a1.into_inner()]);

    // Rename "Travel/Europe" -> "Travel/EU" -> updates descendant "Travel/EU/Norway"
    let renamed_eu = tag_svc
        .update_tag(
            &p,
            europe.id,
            UpdateTagRequest {
                name: Some("EU".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(renamed_eu.value, "Travel/EU");

    let norway_after_rename = tag_svc.get_tag(&p, norway.id).await.unwrap();
    assert_eq!(norway_after_rename.value, "Travel/EU/Norway");

    // Bulk upsert new root "Trips" and move "EU" subtree under "Trips"
    let trips_list = tag_svc
        .bulk_upsert(&p, &["Trips".into(), "Trips/France".into()])
        .await
        .unwrap();
    let trips = &trips_list[0];

    // Prevent cycle: moving `travel` under `norway` MUST fail
    assert!(tag_svc
        .update_tag(
            &p,
            travel.id,
            UpdateTagRequest {
                parent_id: Some(Some(norway.id)),
                ..Default::default()
            },
        )
        .await
        .is_err());

    let moved_eu = tag_svc
        .update_tag(
            &p,
            europe.id,
            UpdateTagRequest {
                parent_id: Some(Some(trips.id)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(moved_eu.value, "Trips/EU");

    let norway_moved = tag_svc.get_tag(&p, norway.id).await.unwrap();
    assert_eq!(norway_moved.value, "Trips/EU/Norway");

    // Now `Travel` no longer matches a1, while `Trips` DOES match a1!
    let hits_travel = search_asset_ids(db, &filter, &scope, &SearchOrder::default(), 50, 0)
        .await
        .unwrap();
    assert!(hits_travel.is_empty());

    let trips_filter = SearchFilter {
        root: SearchFilterBranch {
            tag_ids: Some(IdsFilter {
                any: Some(vec![trips.id.into_inner()]),
                all: None,
                none: None,
            }),
            ..Default::default()
        },
        or: None,
    };
    let trips_scope = AssetScope::resolve(db, &p, &trips_filter, now, true)
        .await
        .unwrap();
    let hits_trips = search_asset_ids(
        db,
        &trips_filter,
        &trips_scope,
        &SearchOrder::default(),
        50,
        0,
    )
    .await
    .unwrap();
    assert_eq!(hits_trips, vec![a1.into_inner()]);

    // Untag & delete unused tag
    let france = &trips_list[1];
    tag_svc.tag_assets(&p, france.id, &[a2]).await.unwrap();
    let untagged = tag_svc.untag_assets(&p, france.id, &[a2]).await.unwrap();
    assert_eq!(untagged, vec![a2]);
    tag_svc.delete_tag(&p, france.id).await.unwrap();

    tdb.cleanup().await;
}

#[tokio::test]
async fn test_libraries_memories_smart_album_activities_and_shared_link_mutations() {
    let tdb = TestDb::new().await;
    let db = &tdb.db;
    let now = Utc::now();

    let owner = create_user(db, "extra_owner@test.local", "pw", false, None).await;
    let guest = create_user(db, "extra_guest@test.local", "pw", false, None).await;

    let eval = UnifiedAccessEvaluator::new(db.clone());
    let grant_svc = GrantService::new(db.clone());
    let album_svc = AlbumService::new(db.clone());
    let act_svc = ActivityService::new(db.clone());
    let sa_svc = SmartAlbumService::new(db.clone());
    let link_svc = SharedLinkService::new(db.clone());

    // 1) Library & Memory grants
    let lib_id = Uuid::now_v7();
    sqlx::query("INSERT INTO libraries (id, owner_id, name) VALUES ($1, $2, 'External')")
        .bind(lib_id)
        .bind(owner.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let lib_asset = create_asset(db, owner.id, "ext.jpg", AssetVisibility::Timeline).await;
    sqlx::query("UPDATE assets SET library_id = $1 WHERE id = $2")
        .bind(lib_id)
        .bind(lib_asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Library,
                resource_id: lib_id,
                grantee_user_id: Some(guest.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(false),
                can_upload: Some(false),
                can_comment: Some(false),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();

    let gp = guest.principal(false, now);
    assert!(eval
        .check_access(&gp, ResourceKind::Library, Permission::LibraryRead, lib_id)
        .await
        .unwrap());
    assert!(eval
        .check_access(&gp, ResourceKind::Asset, Permission::AssetRead, lib_asset.into_inner())
        .await
        .unwrap());
    assert!(!eval
        .check_access(&gp, ResourceKind::Asset, Permission::AssetDownload, lib_asset.into_inner())
        .await
        .unwrap());

    let mem_id = MemoryId::new();
    sqlx::query("INSERT INTO memories (id, owner_id, type, memory_at) VALUES ($1, $2, 'on_this_day', now())")
        .bind(mem_id.into_inner())
        .bind(owner.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();
    let mem_asset = create_asset(db, owner.id, "mem.jpg", AssetVisibility::Timeline).await;
    sqlx::query("INSERT INTO memory_assets (memory_id, asset_id) VALUES ($1, $2)")
        .bind(mem_id.into_inner())
        .bind(mem_asset.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::Memory,
                resource_id: mem_id.into_inner(),
                grantee_user_id: Some(guest.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(true),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();
    assert!(eval
        .check_access(&gp, ResourceKind::Memory, Permission::MemoryRead, mem_id.into_inner())
        .await
        .unwrap());
    assert!(eval
        .check_access(&gp, ResourceKind::Asset, Permission::AssetDownload, mem_asset.into_inner())
        .await
        .unwrap());

    // 2) Materialized Smart Album activity
    let sa = sa_svc
        .create(
            &owner.principal(false, now),
            CreateSmartAlbumRequest {
                name: "All".into(),
                description: "".into(),
                filter_ast: serde_json::json!({}),
                semantic_query: None,
                semantic_space_id: None,
                semantic_embedding: None,
                semantic_threshold: None,
                order: None,
                max_assets: None,
                evaluation_mode: Some(EvaluationMode::Materialized),
                include_partner_assets: None,
                is_activity_enabled: Some(true),
            },
        )
        .await
        .unwrap();
    grant_svc
        .create_grant(
            &owner.principal(false, now),
            CreateGrantRequest {
                resource_type: ResourceKind::SmartAlbum,
                resource_id: sa.id.into_inner(),
                grantee_user_id: Some(guest.id),
                grantee_group_id: None,
                role: GrantRole::Viewer,
                can_download: Some(true),
                can_upload: Some(false),
                can_comment: Some(true),
                can_see_exif: Some(true),
                can_see_people: Some(false),
                expires_at: None,
            },
        )
        .await
        .unwrap();
    let sa_comment = act_svc
        .create_activity(
            &gp,
            CreateActivityRequest {
                album_id: None,
                smart_album_id: Some(sa.id),
                memory_id: None,
                asset_id: Some(mem_asset),
                kind: ActivityKind::Comment,
                comment: Some("Nice smart album!".into()),
            },
        )
        .await
        .unwrap();
    assert_eq!(sa_comment.smart_album_id, Some(sa.id));

    // 3) Album add_users / update_user_role / remove_user
    let al = album_svc
        .create_album(
            &owner.principal(false, now),
            CreateAlbumRequest {
                album_name: "UsersTest".into(),
                description: "".into(),
                asset_ids: vec![],
                album_users: vec![AddAlbumUserItem {
                    user_id: guest.id,
                    role: GrantRole::Viewer,
                }],
                is_activity_enabled: Some(true),
                order: None,
            },
        )
        .await
        .unwrap();
    album_svc
        .update_user_role(&owner.principal(false, now), al.album.id, guest.id, GrantRole::Editor)
        .await
        .unwrap();
    assert!(eval
        .check_access(&gp, ResourceKind::Album, Permission::AlbumUpdate, al.album.id.into_inner())
        .await
        .unwrap());
    album_svc
        .remove_user(&owner.principal(false, now), al.album.id, guest.id)
        .await
        .unwrap();
    assert!(!eval
        .check_access(&gp, ResourceKind::Album, Permission::AlbumRead, al.album.id.into_inner())
        .await
        .unwrap());

    // 4) Individual shared link add_assets / remove_assets
    let link = link_svc
        .create(
            &owner.principal(false, now),
            CreateSharedLinkRequest {
                link_type: SharedLinkType::Individual,
                album_id: None,
                smart_album_id: None,
                memory_id: None,
                asset_ids: vec![lib_asset],
                description: None,
                password: None,
                expires_at: None,
                allow_upload: None,
                allow_download: None,
                show_exif: None,
                show_people: None,
                slug: None,
            },
        )
        .await
        .unwrap();
    let added = link_svc
        .add_assets(&owner.principal(false, now), link.id, &[mem_asset])
        .await
        .unwrap();
    assert_eq!(added, vec![mem_asset]);
    let removed = link_svc
        .remove_assets(&owner.principal(false, now), link.id, &[lib_asset])
        .await
        .unwrap();
    assert_eq!(removed, vec![lib_asset]);
    let auth = link_svc.login_by_key_or_slug(&link.key, None).await.unwrap();
    assert_eq!(auth.asset_ids, vec![mem_asset]);

    tdb.cleanup().await;
}
