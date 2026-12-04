//! immich-api-ops: Workflows, Plugins, Queues, Jobs, Notifications, Server/Config/Metadata, Backups, Maintenance, Integrity, Sync v2, HLS routes.
pub mod dtos;
pub mod hls;
pub mod maintenance;
pub mod notifications;
pub mod plugins;
pub mod queues;
pub mod server_config;
pub mod sync;
pub mod workflows;

use immich_api_core::AppState;
use utoipa_axum::router::OpenApiRouter;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .merge(workflows::router())
        .merge(plugins::router())
        .merge(queues::router())
        .merge(notifications::router())
        .merge(server_config::router())
        .merge(maintenance::router())
        .merge(sync::router())
        .merge(hls::router())
        .layer(axum::extract::DefaultBodyLimit::max(512 * 1024 * 1024))
}
