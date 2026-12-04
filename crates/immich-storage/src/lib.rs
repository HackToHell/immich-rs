//! immich-storage: LocalFS + S3 ObjectStore backends, RUFH/TUS chunked uploads,
//! crash-safe storage template migration, integrity scanning, and ZIP archive building.

pub mod archive;
pub mod hashing;
pub mod integrity;
pub mod local;
pub mod migrator;
pub mod s3;
pub mod upload;

pub use archive::{
    ArchiveBuilder, ArchiveChunkPlan, ArchiveEntry, ArchiveInfo, DEFAULT_MAX_ARCHIVE_BYTES,
};
pub use hashing::{
    compute_backend_sha256, format_repr_digest_sha256, parse_repr_digest_sha256, sha1_bytes,
    sha256_array, sha256_bytes,
};
pub use integrity::{IntegrityReportDto, IntegrityScanner, IntegritySummary};
pub use local::LocalFsBackend;
pub use migrator::{MigrationBatchStats, MigrationOutcome, StorageTemplateMigrator};
pub use s3::{normalize_prefix, S3StorageBackend};
pub use upload::{
    CompleteUploadResult, InitiateUploadRequest, ResumableUploadService, UploadCleanupStats,
    UploadProtocol, UploadSessionInfo, UploadSessionStatus,
};
