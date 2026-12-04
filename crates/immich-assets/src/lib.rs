//! immich-assets: Asset ingest, dedup, quota, trash, delete, copy, library scanner/watcher, timeline, auto-stack.

pub mod asset_service;
pub mod library_service;
pub mod stack_service;
pub mod timeline_service;
pub mod trash_service;

pub use asset_service::{
    decode_sha1_checksum, AssetFileDto, AssetMetadataDto, AssetMetadataUpsertItem, AssetService,
    AssetStatisticsDto, AssetStatisticsFilter, BulkUpdateAssetsDto, BulkUploadAction,
    BulkUploadCheckItem, BulkUploadCheckResult, BulkUploadReason, CopyAssetDto, UpdateAssetDto,
};
pub use library_service::{
    compile_glob_set, CreateLibraryDto, LibraryResponseDto, LibraryScanResult, LibraryService,
    LibraryStatsDto, LibraryWatcher, UpdateLibraryDto, ValidateLibraryDto,
    ValidateLibraryResponseDto, ValidatePathResult,
};
pub use stack_service::{
    AutoStackEngine, AutoStackRuleDto, AutoStackRunResult, PrimarySelectionStrategy,
    StackResponseDto, StackService, UpsertAutoStackRuleDto,
};
pub use timeline_service::{
    FolderViewService, TimeBucketColumnarDto, TimeBucketDto, TimeBucketQuery, TimeBucketsQuery,
    TimelineService,
};
pub use trash_service::{EmptyTrashResult, PurgeTrashResult, TrashService};
