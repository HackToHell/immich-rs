//! immich-api-auth: Auth, OAuth/OIDC, Passkeys, Sessions, API Keys, Users, Users (Admin), User Groups, Sharing Grants routes.

pub mod admin_users;
pub mod api_keys;
pub mod auth;
pub mod dtos;
pub mod passkeys;
pub mod sessions;
pub mod sharing_auth;
pub mod users;

use immich_api_core::AppState;
use utoipa_axum::router::OpenApiRouter;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .merge(auth::router())
        .merge(passkeys::router())
        .merge(sessions::router())
        .merge(api_keys::router())
        .merge(users::router())
        .merge(admin_users::router())
        .merge(sharing_auth::router())
}
