pub mod overlay;
pub mod workers;

use async_trait::async_trait;
use axum::routing::get;
use axum::{Json, Router};
use immich_ai::ImmichMlHttpClient;
use immich_api_core::{apply_standard_layers, AppState, RateLimiters};
use immich_assets::AssetService;
use immich_config::{AppConfig, ConfigHandle, SystemConfigDto};
use immich_core::{
    ApiResult, Clock, DomainEvent, EventBus, LegacyAuthBridge, RealtimeHub, StorageBackend,
    SystemClock,
};
use immich_db::{Db, JobQueue};
use immich_geo::ReverseGeocoderV2;
use immich_sharing::{SmartAlbumService, UnifiedAccessEvaluator};
use immich_storage::{LocalFsBackend, S3StorageBackend};
use immich_sync::{realtime_events, SocketIoRealtimeHub};
use overlay::LegacyMirror;
use socketioxide::layer::SocketIoLayer;
use std::sync::Arc;
use tower_http::cors::{Any, CorsLayer};
use utoipa::openapi::OpenApi;
use utoipa_axum::router::OpenApiRouter;
use utoipa_swagger_ui::SwaggerUi;

/// Production `EventBus` bridging domain mutations to:
/// 1. Incremental `SmartAlbumService::enqueue_affected_smart_albums` refresh
/// 2. Live Socket.IO 4 notifications via `RealtimeHub`
#[derive(Clone)]
pub struct ServerEventBus {
    db: Db,
    realtime: Arc<dyn RealtimeHub>,
}

impl ServerEventBus {
    pub fn new(db: Db, realtime: Arc<dyn RealtimeHub>) -> Self {
        Self { db, realtime }
    }
}

#[async_trait]
impl EventBus for ServerEventBus {
    async fn publish(&self, event: DomainEvent) -> ApiResult<()> {
        match event {
            DomainEvent::AssetUploaded { asset_id, owner_id } => {
                let smart = SmartAlbumService::new(self.db.clone());
                let fields = vec![
                    "id".to_string(),
                    "type".to_string(),
                    "createdAt".to_string(),
                    "takenAt".to_string(),
                    "originalFileName".to_string(),
                ];
                let _ = smart.enqueue_affected_smart_albums(owner_id, &fields).await;
                let _ = self
                    .realtime
                    .emit_to_user(
                        owner_id,
                        realtime_events::ON_UPLOAD_SUCCESS,
                        serde_json::json!({ "id": asset_id }),
                    )
                    .await;
            }
            DomainEvent::AssetChanged {
                asset_id,
                owner_id,
                changed_fields,
            } => {
                let smart = SmartAlbumService::new(self.db.clone());
                let _ = smart
                    .enqueue_affected_smart_albums(owner_id, &changed_fields)
                    .await;
                let _ = self
                    .realtime
                    .emit_to_user(
                        owner_id,
                        realtime_events::ON_ASSET_UPDATE,
                        serde_json::json!({ "id": asset_id, "fields": changed_fields }),
                    )
                    .await;
            }
            DomainEvent::AssetLocked {
                asset_ids,
                owner_id,
            } => {
                let _ = self
                    .realtime
                    .emit_to_user(
                        owner_id,
                        realtime_events::ON_ASSET_UPDATE,
                        serde_json::json!({ "ids": asset_ids, "visibility": "locked" }),
                    )
                    .await;
            }
            DomainEvent::AssetDeleted {
                asset_ids,
                owner_id,
            } => {
                let _ = self
                    .realtime
                    .emit_to_user(
                        owner_id,
                        realtime_events::ON_ASSET_DELETE,
                        serde_json::json!({ "ids": asset_ids }),
                    )
                    .await;
            }
            DomainEvent::ServerEvent {
                user_ids,
                event_name,
                payload,
            } => {
                for uid in user_ids {
                    let _ = self
                        .realtime
                        .emit_to_user(uid, &event_name, payload.clone())
                        .await;
                }
            }
            DomainEvent::GrantChanged { .. }
            | DomainEvent::GroupMembershipChanged { .. }
            | DomainEvent::SmartAlbumUpdated { .. } => {}
        }
        Ok(())
    }
}

/// Load persisted `system-config` from `system_metadata`, falling back to defaults.
pub async fn load_system_config(db: &Db) -> SystemConfigDto {
    let persisted: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT value FROM system_metadata WHERE key = 'system-config'")
            .fetch_optional(db.pool())
            .await
            .ok()
            .flatten();

    persisted
        .and_then(|v| serde_json::from_value::<SystemConfigDto>(v).ok())
        .unwrap_or_default()
}

/// Wire a complete production `AppState` + Socket.IO 4 Tower Layer + optional `LegacyMirror`
/// backed by PostgreSQL 17, LocalFS/S3 storage, unified ReBAC sharing, asset ingest, ML v2, and Geo v2.
pub async fn build_production_state(
    app_cfg: AppConfig,
    run_migrations: bool,
) -> anyhow::Result<(AppState, SocketIoLayer, Option<LegacyMirror>)> {
    let db = Db::connect(&app_cfg.database_url, app_cfg.timeouts.clone()).await?;
    if run_migrations {
        db.migrate().await?;
    }
    let (mut state, sio) = build_production_state_with_db(app_cfg.clone(), db.clone()).await?;
    let mirror = if app_cfg.overlay.legacy_database_url.is_some() {
        let m = LegacyMirror::connect(
            db,
            state.jobs.clone(),
            app_cfg.overlay.clone(),
            &app_cfg.timeouts,
        )
        .await?;
        let bridge: Arc<dyn LegacyAuthBridge> = Arc::new(m.clone());
        state.legacy_bridge = Some(bridge);
        Some(m)
    } else {
        None
    };
    Ok((state, sio, mirror))
}

/// Wire a complete production `AppState` + Socket.IO 4 layer onto an already-connected `Db`.
pub async fn build_production_state_with_db(
    app_cfg: AppConfig,
    db: Db,
) -> anyhow::Result<(AppState, SocketIoLayer)> {
    let sys_cfg = load_system_config(&db).await;
    let rate_limits = RateLimiters::new(&app_cfg.rate_limits);
    let config = ConfigHandle::new(app_cfg.clone(), sys_cfg.clone());
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let jobs = JobQueue::new(db.clone());

    let storage: Arc<dyn StorageBackend> = if let Some(ref s3) = app_cfg.s3 {
        Arc::new(S3StorageBackend::from_config(s3, app_cfg.timeouts.clone())?)
    } else {
        std::fs::create_dir_all(&app_cfg.media_location)?;
        Arc::new(LocalFsBackend::new(
            app_cfg.media_location.clone(),
            app_cfg.timeouts.clone(),
        )?)
    };

    let (socket_layer, realtime_hub) = SocketIoRealtimeHub::new(db.clone());
    let realtime: Arc<dyn RealtimeHub> = Arc::new(realtime_hub);
    let events: Arc<dyn EventBus> = Arc::new(ServerEventBus::new(db.clone(), realtime.clone()));
    let access = Arc::new(UnifiedAccessEvaluator::new(db.clone()));
    let ingest = Arc::new(AssetService::new(
        db.clone(),
        jobs.clone(),
        events.clone(),
        clock.clone(),
    ));
    let ml = Arc::new(ImmichMlHttpClient::from_app_config(
        &app_cfg,
        &sys_cfg.machine_learning,
        Some(db.clone()),
    )?);
    let geo = Arc::new(ReverseGeocoderV2::new(db.clone()));

    let state = AppState {
        db,
        config,
        jobs,
        clock,
        rate_limits,
        storage,
        access,
        ingest,
        ml,
        geo,
        realtime,
        events,
        legacy_bridge: None,
    };
    Ok((state, socket_layer))
}

/// Assemble the combined `OpenApiRouter<AppState>` across all 5 API crates.
pub fn combined_api_router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .merge(immich_api_auth::router())
        .merge(immich_api_assets::router())
        .merge(immich_api_sharing::router())
        .merge(immich_api_discovery::router())
        .merge(immich_api_ops::router())
}

/// Build the complete OpenAPI 3.1 specification (paths without `/api` prefix, matching upstream).
pub fn build_openapi() -> OpenApi {
    let (_, mut spec) = combined_api_router().split_for_parts();
    spec.info.title = "immich-rs".to_string();
    spec.info.version = "3.4.2-2027.1".to_string();
    spec.info.description = Some(
        "Ground-up 2027 Rust implementation of Immich server (v3.4.2 API parity + AI-first & sharing-first 2027 roadmap)."
            .to_string(),
    );
    spec
}

/// Build the complete production Axum `Router` mounted at `/api` with `/api/openapi.json`,
/// `/api/docs`, `/healthz`, standard security/CSP/timeout/correlation layers, CORS, and Socket.IO 4.
pub fn build_router(state: AppState, socket_io_layer: Option<SocketIoLayer>) -> (Router, OpenApi) {
    let (api_router, mut openapi) = combined_api_router().split_for_parts();
    openapi.info.title = "immich-rs".to_string();
    openapi.info.version = "3.4.2-2027.1".to_string();

    let api_with_docs = api_router
        .merge(SwaggerUi::new("/docs").url("/openapi.json", openapi.clone()));

    let timeouts = state.config.app.timeouts.clone();
    let is_overlay = state.config.app.overlay.legacy_database_url.is_some();
    let readonly_legacy = state.config.app.overlay.readonly_legacy_storage;
    let app: Router<AppState> = Router::new()
        .route(
            "/healthz",
            get(move || async move {
                Json(serde_json::json!({
                    "status": "ok",
                    "mode": if is_overlay { "overlay" } else { "standalone" },
                    "readonlyLegacyStorage": readonly_legacy,
                }))
            }),
        )
        .nest("/api", api_with_docs);

    let app = apply_standard_layers(app, &timeouts)
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        );

    let router = app.with_state(state);
    let router = if let Some(sio) = socket_io_layer {
        router.layer(sio)
    } else {
        router
    };

    (router, openapi)
}
