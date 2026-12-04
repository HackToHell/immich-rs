//! immich-api-assets: Assets, Asset Files, Asset Media, RUFH/TUS Uploads, Edits, Stacks, Trash, Download, Timeline, Views routes.
pub mod access;
pub mod asset_files;
pub mod assets;
pub mod download;
pub mod dtos;
pub mod stacks;
pub mod timeline_views;
pub mod trash;
pub mod uploads;

use immich_api_core::AppState;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        // Assets (22 non-HLS routes; HLS routes belong to immich-api-ops / H13)
        .routes(routes!(
            assets::upload_asset,
            assets::update_assets,
            assets::delete_assets
        ))
        .routes(routes!(assets::check_bulk_upload))
        .routes(routes!(assets::run_asset_jobs))
        .routes(routes!(assets::get_asset_statistics))
        .routes(routes!(assets::copy_asset))
        .routes(routes!(
            assets::update_bulk_asset_metadata,
            assets::delete_bulk_asset_metadata
        ))
        .routes(routes!(assets::get_asset_info, assets::update_asset))
        .routes(routes!(assets::download_asset))
        .routes(routes!(assets::view_asset))
        .routes(routes!(assets::play_asset_video))
        .routes(routes!(
            assets::get_asset_edits,
            assets::edit_asset,
            assets::remove_asset_edits
        ))
        .routes(routes!(
            assets::get_asset_metadata,
            assets::update_asset_metadata
        ))
        .routes(routes!(
            assets::get_asset_metadata_by_key,
            assets::delete_asset_metadata
        ))
        .routes(routes!(assets::get_asset_ocr))
        // Asset Files (4 routes)
        .routes(routes!(asset_files::search_asset_files))
        .routes(routes!(
            asset_files::get_asset_file,
            asset_files::delete_asset_file
        ))
        .routes(routes!(asset_files::download_asset_file))
        // Stacks + 2027 Auto-Stacking (11 routes)
        .routes(routes!(
            stacks::search_stacks,
            stacks::create_stack,
            stacks::delete_stacks
        ))
        .routes(routes!(
            stacks::get_stack,
            stacks::update_stack,
            stacks::delete_stack
        ))
        .routes(routes!(stacks::remove_asset_from_stack))
        .routes(routes!(
            stacks::list_auto_stack_rules,
            stacks::upsert_auto_stack_rule
        ))
        .routes(routes!(stacks::delete_auto_stack_rule))
        .routes(routes!(stacks::run_auto_stack))
        // Trash (3 routes)
        .routes(routes!(trash::empty_trash))
        .routes(routes!(trash::restore_trash))
        .routes(routes!(trash::restore_assets))
        // Download (2 routes)
        .routes(routes!(download::get_download_info))
        .routes(routes!(download::download_archive))
        // Timeline (2 routes)
        .routes(routes!(timeline_views::get_time_buckets))
        .routes(routes!(timeline_views::get_time_bucket))
        // Views - Folder (2 routes)
        .routes(routes!(timeline_views::get_unique_original_paths))
        .routes(routes!(timeline_views::get_assets_by_original_path))
        // 2027 Resumable Chunked Uploads - RUFH + TUS 1.0 (5 routes)
        .routes(routes!(uploads::initiate_upload))
        .routes(routes!(
            uploads::head_upload,
            uploads::append_upload_chunk,
            uploads::abort_upload
        ))
        .routes(routes!(uploads::complete_upload))
        .layer(axum::extract::DefaultBodyLimit::max(512 * 1024 * 1024))
}
