//! immich-api-discovery: Search v2, Smart Hybrid Search, Map & Geo v2, Memories & Smart Memories, Duplicates, Libraries, AI Models routes.

pub mod ai;
pub mod common;
pub mod duplicates;
pub mod geo;
pub mod libraries;
pub mod memories;
pub mod search;

use immich_api_core::AppState;
use utoipa_axum::router::OpenApiRouter;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .merge(search::router())
        .merge(geo::router())
        .merge(memories::router())
        .merge(duplicates::router())
        .merge(libraries::router())
        .merge(ai::router())
}
