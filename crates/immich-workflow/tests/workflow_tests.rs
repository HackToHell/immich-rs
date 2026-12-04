use chrono::{DateTime, Duration, Utc};
use immich_config::SystemConfigDto;
use immich_core::{
    AccessEvaluator, ApiError, AssetVisibility, Clock, NotificationLevel, NotificationType,
    PluginId, TimeoutPolicy, WorkflowResult,
};
use immich_db::JobQueue;
use immich_testkit::{
    add_user_to_group, create_album, create_asset, create_user, create_user_group,
    BasicDbAccessEvaluator, FakeClock, TestDb,
};
use immich_workflow::{
    preview_email_template, render_email_template, CreateNotificationInput, CreateWorkflowInput,
    CronScheduler, EmailDispatcher, EmailTemplateKind, ExtismPluginRuntime, GroupNotificationInput,
    ListNotificationsFilter, NotificationService, RegisterPluginInput, RegisterPluginMethodInput,
    ScheduledTaskKind, SsrfGuard, UpdateNotificationInput, UpdateWorkflowInput, WorkflowEngine,
    WorkflowStepInput, BUILTIN_ACTION_ADD_TAG, BUILTIN_ACTION_ADD_TO_ALBUM,
    BUILTIN_ACTION_ENQUEUE_JOB, BUILTIN_ACTION_NOTIFY_USER, BUILTIN_ACTION_SET_ARCHIVED,
    BUILTIN_ACTION_SET_FAVORITE, BUILTIN_ACTION_WEBHOOK, BUILTIN_FILTER_SEARCH_AST,
};
use reqwest::Method;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use uuid::Uuid;

/// Valid minimal WASM module exporting `run() -> i32` returning 0.
const MINIMAL_RUN_WASM: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // magic + version 1
    0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,       // type 0: () -> i32
    0x03, 0x02, 0x01, 0x00,                         // func 0: type 0
    0x07, 0x07, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x00, // export "run" -> func 0
    0x0a, 0x06, 0x01, 0x04, 0x00, 0x41, 0x00, 0x0b, // code: i32.const 0; end
];

/// Valid WASM module exporting `run() -> i32` containing an infinite loop.
const INFINITE_LOOP_WASM: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // magic + version 1
    0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f,       // type 0: () -> i32
    0x03, 0x02, 0x01, 0x00,                         // func 0: type 0
    0x07, 0x07, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x00, // export "run" -> func 0
    0x0a, 0x0b, 0x01, 0x09, 0x00, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x41, 0x00, 0x0b, // loop br 0 end
];

#[tokio::test]
async fn ssrf_guard_blocks_private_loopback_metadata_and_non_allowlisted_hosts() {
    let timeouts = TimeoutPolicy::default();

    // Even if someone tries to allowlist private/metadata IPs, SSRFGuard MUST still block them.
    let permissive_allowlist = vec![
        "169.254.169.254".to_string(),
        "127.0.0.1".to_string(),
        "10.0.0.1".to_string(),
        "172.16.0.1".to_string(),
        "192.168.1.1".to_string(),
        "::1".to_string(),
        "fe80::1".to_string(),
        "fc00::1".to_string(),
        "0.0.0.0".to_string(),
        "224.0.0.1".to_string(),
        "::ffff:127.0.0.1".to_string(),
        "localhost".to_string(),
        "93.184.216.34".to_string(),
        "2606:4700:4700::1111".to_string(),
        "*.example.com".to_string(),
    ];
    let guard = SsrfGuard::new(permissive_allowlist, timeouts.clone());

    let blocked_urls = [
        "http://169.254.169.254/latest/meta-data/",
        "http://127.0.0.1:8080/admin",
        "http://10.0.0.1/internal",
        "http://172.16.0.1/internal",
        "http://192.168.1.1/router",
        "http://[::1]:8080/",
        "http://[fe80::1]/",
        "http://[fc00::1]/",
        "http://0.0.0.0/",
        "http://224.0.0.1/",
        "http://[::ffff:127.0.0.1]/",
        "http://localhost/hook",
        "file:///etc/passwd",
        "https://evil.invalid/steal",
    ];

    for url in blocked_urls {
        let res = guard.validate_url(url).await;
        assert!(
            matches!(res, Err(ApiError::Forbidden(_))),
            "expected SSRF block for {url}, got {res:?}"
        );
    }

    // Empty allowlist must fail closed even for public IPs.
    let empty_guard = SsrfGuard::new(vec![], timeouts.clone());
    assert!(matches!(
        empty_guard.validate_url("https://93.184.216.34/webhook").await,
        Err(ApiError::Forbidden(_))
    ));

    // Non-allowlisted host blocked even with public IP/hostname.
    let strict_guard = SsrfGuard::new(vec!["api.example.com".into()], timeouts);
    assert!(matches!(
        strict_guard.validate_url("https://other.example.com/hook").await,
        Err(ApiError::Forbidden(_))
    ));

    // Allowed public IPv4 & IPv6 literals pass.
    let ok_v4 = guard
        .validate_url("https://93.184.216.34/webhook")
        .await
        .expect("public IPv4 allowed");
    assert_eq!(ok_v4.addrs[0].ip(), IpAddr::V4(Ipv4Addr::new(93, 184, 216, 34)));

    let ok_v6 = guard
        .validate_url("https://[2606:4700:4700::1111]/webhook")
        .await
        .expect("public IPv6 allowed");
    assert_eq!(
        ok_v6.addrs[0].ip(),
        IpAddr::V6("2606:4700:4700::1111".parse::<Ipv6Addr>().unwrap())
    );

    // Wildcard subdomain matching for host allowlist check + pattern validation
    assert!(guard.check_host_allowed("hooks.example.com").is_ok());
    assert!(guard.check_host_allowed("evil.org").is_err());
    assert!(matches!(
        SsrfGuard::validate_allowed_host_pattern("*"),
        Err(ApiError::Forbidden(_))
    ));
    assert!(matches!(
        SsrfGuard::validate_allowed_host_pattern("169.254.169.254"),
        Err(ApiError::Forbidden(_))
    ));
    assert_eq!(
        SsrfGuard::validate_allowed_host_pattern("Hooks.Example.COM").unwrap(),
        "hooks.example.com"
    );
}

#[tokio::test]
async fn extism_plugin_runtime_crud_and_sandboxed_execution() {
    let test_db = TestDb::new().await;
    let timeouts = TimeoutPolicy {
        wasm_wall_ms: 80,
        wasm_fuel: 50_000_000,
        wasm_max_memory_bytes: 16 * 1024 * 1024,
        ..TimeoutPolicy::default()
    };
    let runtime = ExtismPluginRuntime::new(test_db.db.clone(), timeouts.clone());

    // 1) Reject invalid WASM magic header
    let bad_reg = runtime
        .register_plugin(RegisterPluginInput {
            enabled: true,
            name: "bad-plugin".into(),
            version: "1.0.0".into(),
            title: "Bad".into(),
            description: String::new(),
            author: String::new(),
            wasm_bytes: b"not-wasm-bytes".to_vec(),
            templates: serde_json::json!([]),
            methods: vec![],
        })
        .await;
    assert!(matches!(bad_reg, Err(ApiError::BadRequest(_))));

    // 2) Reject unsafe allowed_hosts on plugin registration
    let ssrf_reg = runtime
        .register_plugin(RegisterPluginInput {
            enabled: true,
            name: "ssrf-plugin".into(),
            version: "1.0.0".into(),
            title: "SSRF".into(),
            description: String::new(),
            author: String::new(),
            wasm_bytes: MINIMAL_RUN_WASM.to_vec(),
            templates: serde_json::json!([]),
            methods: vec![RegisterPluginMethodInput {
                name: "run".into(),
                title: "Run".into(),
                description: String::new(),
                types: vec!["AssetV1".into()],
                host_functions: false,
                allowed_hosts: vec!["169.254.169.254".into()],
                schema: None,
                ui_hints: vec![],
            }],
        })
        .await;
    assert!(matches!(ssrf_reg, Err(ApiError::Forbidden(_))));

    // 3) Register valid plugin + templates + method
    let created = runtime
        .register_plugin(RegisterPluginInput {
            enabled: true,
            name: "minimal-runner".into(),
            version: "0.1.0".into(),
            title: "Minimal Runner".into(),
            description: "Minimal valid WASM plugin".into(),
            author: "immich-rs".into(),
            wasm_bytes: MINIMAL_RUN_WASM.to_vec(),
            templates: serde_json::json!([{"name": "Default Template", "trigger": "AssetUpload"}]),
            methods: vec![RegisterPluginMethodInput {
                name: "run".into(),
                title: "Run".into(),
                description: "Executes run()".into(),
                types: vec!["AssetV1".into()],
                host_functions: false,
                allowed_hosts: vec![],
                schema: Some(serde_json::json!({"type": "object"})),
                ui_hints: vec![],
            }],
        })
        .await
        .expect("register plugin");

    assert_eq!(created.sha256_hash.len(), 64);
    assert_eq!(created.methods.len(), 1);

    let list = runtime.list_plugins().await.expect("list plugins");
    assert_eq!(list.len(), 1);
    let fetched = runtime.get_plugin(created.id).await.expect("get plugin");
    assert_eq!(fetched.name, "minimal-runner");

    let methods = runtime.list_methods(Some(created.id)).await.expect("list methods");
    assert_eq!(methods.len(), 1);
    let templates = runtime.list_templates().await.expect("list templates");
    assert_eq!(templates.len(), 1);

    // 4) Execute valid minimal WASM module via DB method & direct execution
    let out = runtime
        .execute_method_by_id(methods[0].id, &serde_json::json!({"assetId": "abc"}))
        .await
        .expect("execute minimal wasm method");
    assert_eq!(out, serde_json::Value::Null);

    // 5) Missing method returns NotFound
    let missing = ExtismPluginRuntime::execute_plugin_method(
        MINIMAL_RUN_WASM.to_vec(),
        "does_not_exist",
        &serde_json::json!({}),
        &[],
        &timeouts,
    )
    .await;
    assert!(matches!(missing, Err(ApiError::NotFound(_))));

    // 6) Infinite-loop WASM terminates cleanly due to fuel / wall-clock timeout
    let tight_timeouts = TimeoutPolicy {
        wasm_wall_ms: 40,
        wasm_fuel: 100_000,
        wasm_max_memory_bytes: 16 * 1024 * 1024,
        ..TimeoutPolicy::default()
    };
    let loop_res = ExtismPluginRuntime::execute_plugin_method(
        INFINITE_LOOP_WASM.to_vec(),
        "run",
        &serde_json::json!({}),
        &[],
        &tight_timeouts,
    )
    .await;
    assert!(
        matches!(loop_res, Err(ApiError::Timeout(_)) | Err(ApiError::BadRequest(_))),
        "expected sandbox timeout/fuel termination, got {loop_res:?}"
    );

    // 7) SSRF-unsafe host in direct execute_plugin_method rejected before instantiation
    let ssrf_exec = ExtismPluginRuntime::execute_plugin_method(
        MINIMAL_RUN_WASM.to_vec(),
        "run",
        &serde_json::json!({}),
        &["127.0.0.1".into()],
        &timeouts,
    )
    .await;
    assert!(matches!(ssrf_exec, Err(ApiError::Forbidden(_))));

    // 8) Delete plugin
    runtime.delete_plugin(created.id).await.expect("delete plugin");
    assert!(matches!(
        runtime.get_plugin(PluginId::from_uuid(created.id.into_inner())).await,
        Err(ApiError::NotFound(_))
    ));

    test_db.cleanup().await;
}

#[tokio::test]
async fn live_pg17_workflow_crud_execution_filter_actions_and_locked_vault_isolation() {
    let test_db = TestDb::new().await;
    let db = test_db.db.clone();
    let clock = Arc::new(FakeClock::now_utc());
    let timeouts = TimeoutPolicy::default();
    let access: Arc<dyn AccessEvaluator> = Arc::new(BasicDbAccessEvaluator::new(db.clone()));
    let jobs = JobQueue::new(db.clone());
    let notifications = NotificationService::new(db.clone());
    let plugins = ExtismPluginRuntime::new(db.clone(), timeouts.clone());

    let engine = WorkflowEngine::new(
        db.clone(),
        access,
        jobs,
        notifications.clone(),
        plugins.clone(),
        clock.clone(),
        timeouts.clone(),
    );

    let alice = create_user(&db, "alice@workflow.test", "pw123456", false, None).await;
    let matching_asset = create_asset(&db, alice.id, "IMG_2026_001.jpg", AssetVisibility::Timeline).await;
    let non_matching_asset = create_asset(&db, alice.id, "DOC_scan.jpg", AssetVisibility::Timeline).await;
    let locked_asset = create_asset(&db, alice.id, "IMG_secret_locked.jpg", AssetVisibility::Locked).await;
    let album = create_album(&db, alice.id, "Workflow Favorites").await;

    // Register a WASM plugin to also verify plugin step execution inside a workflow
    let plugin = plugins
        .register_plugin(RegisterPluginInput {
            enabled: true,
            name: "wf-hook".into(),
            version: "1.0.0".into(),
            title: "WF Hook".into(),
            description: String::new(),
            author: String::new(),
            wasm_bytes: MINIMAL_RUN_WASM.to_vec(),
            templates: serde_json::json!([]),
            methods: vec![RegisterPluginMethodInput {
                name: "run".into(),
                title: "Run".into(),
                description: String::new(),
                types: vec!["AssetV1".into()],
                host_functions: false,
                allowed_hosts: vec![],
                schema: None,
                ui_hints: vec![],
            }],
        })
        .await
        .expect("register plugin");

    // Create workflow: filter.search_ast (filename startsWith "IMG_") -> set_favorite -> add_to_album -> add_tag -> plugin -> notify_user
    let filter_config = serde_json::json!({
        "originalFileName": {
            "startsWith": "IMG_"
        }
    });

    let wf = engine
        .create(
            alice.id,
            CreateWorkflowInput {
                trigger: "AssetUpload".into(),
                name: Some("Auto-favorite IMG photos".into()),
                description: Some("Favorites IMG_* photos and notifies owner".into()),
                enabled: true,
                logging: true,
                steps: vec![
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_FILTER_SEARCH_AST.into()),
                        enabled: true,
                        config: Some(filter_config),
                        step_order: Some(0),
                    },
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_SET_FAVORITE.into()),
                        enabled: true,
                        config: Some(serde_json::json!({
                            "isFavorite": true,
                            "apiKey": "super-secret-value-123"
                        })),
                        step_order: Some(1),
                    },
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_ADD_TO_ALBUM.into()),
                        enabled: true,
                        config: Some(serde_json::json!({ "albumId": album.into_inner() })),
                        step_order: Some(2),
                    },
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_ADD_TAG.into()),
                        enabled: true,
                        config: Some(serde_json::json!({ "tagValue": "auto-img" })),
                        step_order: Some(3),
                    },
                    WorkflowStepInput {
                        plugin_method_id: Some(plugin.methods[0].id),
                        builtin_action: None,
                        enabled: true,
                        config: Some(serde_json::json!({ "note": "plugin-step" })),
                        step_order: Some(4),
                    },
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_NOTIFY_USER.into()),
                        enabled: true,
                        config: Some(serde_json::json!({
                            "title": "Workflow matched IMG photo",
                            "description": "Marked favorite and tagged",
                            "level": "success",
                            "type": "Custom"
                        })),
                        step_order: Some(5),
                    },
                ],
            },
        )
        .await
        .expect("create workflow");

    assert_eq!(wf.steps.len(), 6);
    assert!(!engine.list_triggers().is_empty());

    // Share export strips IDs and secrets
    let export = engine
        .get_share_export(alice.id, wf.id)
        .await
        .expect("share export");
    let export_json = serde_json::to_string(&export).unwrap();
    assert!(!export_json.contains("super-secret-value-123"));
    assert!(export_json.contains("[REDACTED]"));
    assert!(!export_json.contains(&album.into_inner().to_string()));
    assert!(!export_json.contains(&plugin.methods[0].id.to_string()));
    assert_eq!(export.steps[4].plugin_name.as_deref(), Some("wf-hook"));
    assert_eq!(export.steps[4].plugin_method_name.as_deref(), Some("run"));

    // 1) Trigger on MATCHING asset -> Completed across all 6 steps
    let runs_match = engine
        .dispatch_asset_trigger(alice.id, "AssetUpload", matching_asset)
        .await
        .expect("dispatch matching");
    assert_eq!(runs_match.len(), 1);
    assert_eq!(runs_match[0].final_result, WorkflowResult::Completed);
    assert_eq!(runs_match[0].steps.len(), 6);

    let fav_match: bool = sqlx::query_scalar("SELECT is_favorite FROM assets WHERE id = $1")
        .bind(matching_asset.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert!(fav_match);

    let in_album: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM album_assets WHERE album_id = $1 AND asset_id = $2)",
    )
    .bind(album.into_inner())
    .bind(matching_asset.into_inner())
    .fetch_one(db.pool())
    .await
    .unwrap();
    assert!(in_album);

    let tag_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tag_assets WHERE asset_id = $1")
        .bind(matching_asset.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(tag_count, 1);

    let notifs = notifications
        .list(alice.id, ListNotificationsFilter::default())
        .await
        .unwrap();
    assert_eq!(notifs.len(), 1);
    assert_eq!(notifs[0].title, "Workflow matched IMG photo");
    assert_eq!(notifs[0].level, NotificationLevel::Success);

    // 2) Trigger on NON-MATCHING asset -> Halted at step 0, no favorite, no extra notification
    let runs_nomatch = engine
        .dispatch_asset_trigger(alice.id, "AssetUpload", non_matching_asset)
        .await
        .expect("dispatch non-matching");
    assert_eq!(runs_nomatch[0].final_result, WorkflowResult::Halted);
    assert_eq!(runs_nomatch[0].steps.len(), 1);
    assert_eq!(runs_nomatch[0].steps[0].result, WorkflowResult::Halted);

    let fav_nomatch: bool = sqlx::query_scalar("SELECT is_favorite FROM assets WHERE id = $1")
        .bind(non_matching_asset.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert!(!fav_nomatch);

    // 3) Trigger on LOCKED asset -> Halted cleanly by non-elevated Principal::service_for_user + AccessEvaluator
    let runs_locked = engine
        .dispatch_asset_trigger(alice.id, "AssetUpload", locked_asset)
        .await
        .expect("dispatch locked");
    assert_eq!(runs_locked[0].final_result, WorkflowResult::Halted);
    let fav_locked: bool = sqlx::query_scalar("SELECT is_favorite FROM assets WHERE id = $1")
        .bind(locked_asset.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert!(!fav_locked);

    // Verify workflow_logs recorded completed & halted entries with shared run_id
    let logs = engine.get_logs(alice.id, wf.id, 100).await.unwrap();
    let match_logs: Vec<_> = logs
        .iter()
        .filter(|l| l.run_id == runs_match[0].run_id)
        .collect();
    assert_eq!(match_logs.len(), 6);
    assert!(match_logs.iter().all(|l| l.result == WorkflowResult::Completed));

    let nomatch_logs: Vec<_> = logs
        .iter()
        .filter(|l| l.run_id == runs_nomatch[0].run_id)
        .collect();
    assert_eq!(nomatch_logs.len(), 1);
    assert_eq!(nomatch_logs[0].result, WorkflowResult::Halted);

    let notifs_after = notifications
        .list(alice.id, ListNotificationsFilter::default())
        .await
        .unwrap();
    assert_eq!(notifs_after.len(), 1);

    // 4) Update workflow to test set_archived, enqueue_job, and SSRF-blocked webhook
    let updated_wf = engine
        .update(
            alice.id,
            wf.id,
            UpdateWorkflowInput {
                name: Some("Archive & Webhook".into()),
                steps: Some(vec![
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_SET_ARCHIVED.into()),
                        enabled: true,
                        config: Some(serde_json::json!({ "isArchived": true })),
                        step_order: Some(0),
                    },
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_ENQUEUE_JOB.into()),
                        enabled: true,
                        config: Some(serde_json::json!({ "job": "GenerateThumbnails", "force": false })),
                        step_order: Some(1),
                    },
                    WorkflowStepInput {
                        plugin_method_id: None,
                        builtin_action: Some(BUILTIN_ACTION_WEBHOOK.into()),
                        enabled: true,
                        config: Some(serde_json::json!({
                            "url": "http://169.254.169.254/latest/meta-data/",
                            "allowedHosts": ["169.254.169.254"]
                        })),
                        step_order: Some(2),
                    },
                ]),
                ..Default::default()
            },
        )
        .await
        .expect("update workflow");
    assert_eq!(updated_wf.name.as_deref(), Some("Archive & Webhook"));

    let run_err = engine
        .execute_workflow(wf.id, non_matching_asset)
        .await
        .expect("execute updated workflow");
    assert_eq!(run_err.final_result, WorkflowResult::Error);
    assert_eq!(run_err.steps.len(), 3);
    assert_eq!(run_err.steps[0].result, WorkflowResult::Completed);
    assert_eq!(run_err.steps[1].result, WorkflowResult::Completed);
    assert_eq!(run_err.steps[2].result, WorkflowResult::Error);

    let vis: String = sqlx::query_scalar("SELECT visibility FROM assets WHERE id = $1")
        .bind(non_matching_asset.into_inner())
        .fetch_one(db.pool())
        .await
        .unwrap();
    assert_eq!(vis, "archive");

    // Cleanup workflow
    engine.delete(alice.id, wf.id).await.expect("delete workflow");
    assert!(matches!(
        engine.get(alice.id, wf.id).await,
        Err(ApiError::NotFound(_))
    ));

    test_db.cleanup().await;
}

#[tokio::test]
async fn notifications_crud_group_digest_and_email_template_previews() {
    let test_db = TestDb::new().await;
    let db = test_db.db.clone();
    let svc = NotificationService::new(db.clone());

    let owner = create_user(&db, "owner@notif.test", "pw123456", false, None).await;
    let member = create_user(&db, "member@notif.test", "pw123456", false, None).await;
    let group_id = create_user_group(&db, owner.id, "Family").await;
    add_user_to_group(&db, group_id, member.id).await;

    // 1) Basic notification CRUD
    let n1 = svc
        .create(CreateNotificationInput {
            user_id: Some(owner.id),
            level: NotificationLevel::Info,
            notification_type: NotificationType::SystemMessage,
            title: "Hello".into(),
            description: Some("First message".into()),
            data: None,
        })
        .await
        .expect("create notification");

    let n2 = svc
        .create(CreateNotificationInput {
            user_id: Some(owner.id),
            level: NotificationLevel::Warning,
            notification_type: NotificationType::JobFailed,
            title: "Job warning".into(),
            description: None,
            data: None,
        })
        .await
        .expect("create notification 2");

    let listed = svc
        .list(owner.id, ListNotificationsFilter::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);

    let fetched = svc.get(owner.id, n1.id).await.unwrap();
    assert_eq!(fetched.title, "Hello");
    assert!(fetched.read_at.is_none());

    let updated = svc
        .update(
            owner.id,
            n1.id,
            UpdateNotificationInput {
                is_read: Some(true),
            },
        )
        .await
        .unwrap();
    assert!(updated.read_at.is_some());

    let unread_only = svc
        .list(
            owner.id,
            ListNotificationsFilter {
                unread_only: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(unread_only.len(), 1);
    assert_eq!(unread_only[0].id, n2.id);

    let bulk_read = svc.bulk_update(owner.id, &[n1.id, n2.id], true).await.unwrap();
    assert_eq!(bulk_read, 2);

    // 2) Digested group notifications coalesce within digest window
    let d1 = svc
        .create_for_group_digested(
            group_id,
            GroupNotificationInput {
                level: NotificationLevel::Info,
                notification_type: NotificationType::AlbumUpdate,
                digest_key: "album:123".into(),
                title: "Album updated".into(),
                description: Some("1 new photo added".into()),
                item_summary: Some("photo1.jpg".into()),
                data: None,
                exclude_user_id: Some(owner.id),
                digest_window_secs: 300,
            },
        )
        .await
        .unwrap();
    assert_eq!(d1.len(), 1);
    assert_eq!(d1[0].user_id, Some(member.id));
    assert_eq!(d1[0].data.as_ref().unwrap()["digestCount"], 1);

    let d2 = svc
        .create_for_group_digested(
            group_id,
            GroupNotificationInput {
                level: NotificationLevel::Info,
                notification_type: NotificationType::AlbumUpdate,
                digest_key: "album:123".into(),
                title: "Album updated".into(),
                description: None,
                item_summary: Some("photo2.jpg".into()),
                data: None,
                exclude_user_id: Some(owner.id),
                digest_window_secs: 300,
            },
        )
        .await
        .unwrap();
    assert_eq!(d2.len(), 1);
    assert_eq!(d2[0].id, d1[0].id);
    assert_eq!(d2[0].data.as_ref().unwrap()["digestCount"], 2);

    // Delete & bulk_delete + cleanup_old
    svc.delete(owner.id, n1.id).await.unwrap();
    assert!(matches!(svc.get(owner.id, n1.id).await, Err(ApiError::NotFound(_))));
    let bulk_del = svc.bulk_delete(owner.id, &[n2.id]).await.unwrap();
    assert_eq!(bulk_del, 1);

    // Cleanup notifications older than -1s (matches everything read/deleted)
    let cleaned = svc.cleanup_old(Duration::seconds(-1)).await.unwrap();
    assert_eq!(cleaned, 2);

    // 3) Email templates + HTML escaping + EmailDispatcher config check
    let invite = preview_email_template(&EmailTemplateKind::AlbumInvite {
        inviter_name: "Alice <script>".into(),
        album_name: "Oslo & Fjords".into(),
        album_url: "https://immich.example.com/albums/1".into(),
    });
    assert!(invite.subject.contains("Oslo & Fjords"));
    assert!(invite.html.contains("Alice &lt;script&gt;"));
    assert!(!invite.html.contains("<script>"));

    let update_tpl = render_email_template(&EmailTemplateKind::AlbumUpdate {
        updater_name: "Bob".into(),
        album_name: "Summer".into(),
        asset_count: 3,
        album_url: "https://immich.example.com/albums/2".into(),
    });
    assert!(update_tpl.subject.contains("3 items"));

    let signup_tpl = preview_email_template(&EmailTemplateKind::UserSignup {
        user_name: "Charlie".into(),
        email: "charlie@example.com".into(),
        server_url: "https://immich.example.com".into(),
        temp_password: Some("TempPass!".into()),
    });
    assert!(signup_tpl.html.contains("TempPass!"));
    assert!(signup_tpl.text.contains("charlie@example.com"));

    let custom_tpl = preview_email_template(&EmailTemplateKind::Custom {
        subject: "Maintenance Notice".into(),
        heading: "Scheduled Upgrade".into(),
        body_html: "<p>Restarting at 02:00 UTC.</p>".into(),
        body_text: Some("Restarting at 02:00 UTC.".into()),
    });
    assert_eq!(custom_tpl.subject, "Maintenance Notice");
    assert!(custom_tpl.html.contains("Scheduled Upgrade"));

    let sys_cfg = SystemConfigDto::default();
    let disabled_dispatcher = EmailDispatcher::new(sys_cfg.notifications.clone(), TimeoutPolicy::default());
    assert!(matches!(
        disabled_dispatcher.build_transport(),
        Err(ApiError::BadRequest(_))
    ));

    let mut enabled_cfg = sys_cfg.notifications;
    enabled_cfg.smtp_enabled = true;
    enabled_cfg.smtp_host = "smtp.example.com".into();
    enabled_cfg.smtp_port = 587;
    enabled_cfg.smtp_from = "Immich <noreply@example.com>".into();
    let enabled_dispatcher = EmailDispatcher::new(enabled_cfg, TimeoutPolicy::default());
    assert!(enabled_dispatcher.build_transport().is_ok());

    test_db.cleanup().await;
}

#[tokio::test]
async fn cron_scheduler_next_fire_and_job_queue_dispatch() {
    let test_db = TestDb::new().await;
    let db = test_db.db.clone();
    let jobs = JobQueue::new(db.clone());

    let anchor: DateTime<Utc> = "2026-12-02T01:30:00Z".parse().unwrap();

    // 5-field and 6-field cron parsing + next fire timestamp
    let next_6 = CronScheduler::next_run_after("0 0 2 * * *", anchor)
        .unwrap()
        .unwrap();
    assert_eq!(next_6, "2026-12-02T02:00:00Z".parse::<DateTime<Utc>>().unwrap());

    let next_5 = CronScheduler::next_run_after("0 2 * * *", anchor)
        .unwrap()
        .unwrap();
    assert_eq!(next_5, "2026-12-02T02:00:00Z".parse::<DateTime<Utc>>().unwrap());

    let upcoming = CronScheduler::upcoming_runs("0 0 */6 * * *", anchor, 3).unwrap();
    assert_eq!(upcoming.len(), 3);
    assert_eq!(upcoming[0], "2026-12-02T06:00:00Z".parse::<DateTime<Utc>>().unwrap());
    assert_eq!(upcoming[1], "2026-12-02T12:00:00Z".parse::<DateTime<Utc>>().unwrap());
    assert_eq!(upcoming[2], "2026-12-02T18:00:00Z".parse::<DateTime<Utc>>().unwrap());

    assert!(matches!(
        CronScheduler::parse_schedule("not a valid cron"),
        Err(ApiError::BadRequest(_))
    ));

    // Seed an active library for LibraryScan dispatch
    let owner = create_user(&db, "cron@test.local", "pw123456", true, None).await;
    sqlx::query("INSERT INTO libraries (id, owner_id, name) VALUES ($1, $2, 'Main')")
        .bind(Uuid::now_v7())
        .bind(owner.id.into_inner())
        .execute(db.pool())
        .await
        .unwrap();

    let clock = FakeClock::new(anchor);
    let mut scheduler =
        CronScheduler::from_system_config(&SystemConfigDto::default(), clock.now()).unwrap();

    // At anchor (01:30), nothing is due yet
    let due_none = scheduler.tick(clock.now(), &jobs, &db).await.unwrap();
    assert!(due_none.is_empty());

    // Advance 31 minutes to 02:01 -> BackupDatabase (02:00), GrantExpirySweep (every 15m), UploadSessionCleanup (02:00) become due
    clock.advance(Duration::minutes(31));
    let due = scheduler.tick(clock.now(), &jobs, &db).await.unwrap();
    let kinds: Vec<ScheduledTaskKind> = due.iter().map(|(k, _)| *k).collect();
    assert!(kinds.contains(&ScheduledTaskKind::BackupDatabase));
    assert!(kinds.contains(&ScheduledTaskKind::GrantExpirySweep));
    assert!(kinds.contains(&ScheduledTaskKind::UploadSessionCleanup));

    // Explicitly dispatch remaining tasks
    let nightly_ids = CronScheduler::dispatch_task(ScheduledTaskKind::NightlyJobs, &jobs, &db)
        .await
        .unwrap();
    assert_eq!(nightly_ids.len(), 7);

    let lib_ids = CronScheduler::dispatch_task(ScheduledTaskKind::LibraryScan, &jobs, &db)
        .await
        .unwrap();
    assert_eq!(lib_ids.len(), 1);

    let ver_ids = CronScheduler::dispatch_task(ScheduledTaskKind::VersionCheck, &jobs, &db)
        .await
        .unwrap();
    assert_eq!(ver_ids.len(), 1);

    let waiting_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM job_queue WHERE status = 'waiting'")
            .fetch_one(db.pool())
            .await
            .unwrap();
    assert!(waiting_count >= 12);

    test_db.cleanup().await;
}

#[tokio::test]
async fn ssrf_guard_send_request_rejects_before_connecting() {
    let guard = SsrfGuard::new(vec!["127.0.0.1".into()], TimeoutPolicy::default());
    let res = guard
        .send_request(Method::POST, "http://127.0.0.1:9999/hook", None, None)
        .await;
    assert!(matches!(res, Err(ApiError::Forbidden(_))));
}
