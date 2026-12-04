//! immich-api-sharing: Albums, Smart Albums, Activities, Shared Links, Partners, Cluster Groups, People, Faces, Tags routes.

pub mod activities;
pub mod albums;
pub mod cluster_groups;
pub mod dto;
pub mod faces;
pub mod partners;
pub mod people;
pub mod shared_links;
pub mod smart_albums;
pub mod tags;

use immich_api_core::AppState;
use utoipa_axum::router::OpenApiRouter;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .merge(albums::router())
        .merge(smart_albums::router())
        .merge(activities::router())
        .merge(shared_links::router())
        .merge(partners::router())
        .merge(cluster_groups::router())
        .merge(people::router())
        .merge(faces::router())
        .merge(tags::router())
}
