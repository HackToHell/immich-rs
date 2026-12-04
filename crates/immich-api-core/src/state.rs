use crate::rate_limit::RateLimiters;
use immich_config::ConfigHandle;
use immich_core::{
    AccessEvaluator, AssetIngest, Clock, EventBus, GeoResolver, LegacyAuthBridge, MlClient,
    RealtimeHub, StorageBackend,
};
use immich_db::{Db, JobQueue};
use std::sync::Arc;

/// Frozen application state shared across all 5 API crates (`immich-api-auth`, `immich-api-assets`,
/// `immich-api-sharing`, `immich-api-discovery`, `immich-api-ops`) and `immich-server`.
#[derive(Clone)]
pub struct AppState {
    pub db: Db,
    pub config: ConfigHandle,
    pub jobs: JobQueue,
    pub clock: Arc<dyn Clock>,
    pub rate_limits: RateLimiters,
    pub storage: Arc<dyn StorageBackend>,
    pub access: Arc<dyn AccessEvaluator>,
    pub ingest: Arc<dyn AssetIngest>,
    pub ml: Arc<dyn MlClient>,
    pub geo: Arc<dyn GeoResolver>,
    pub realtime: Arc<dyn RealtimeHub>,
    pub events: Arc<dyn EventBus>,
    pub legacy_bridge: Option<Arc<dyn LegacyAuthBridge>>,
}

impl AppState {
    pub fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.clock.now()
    }
}
