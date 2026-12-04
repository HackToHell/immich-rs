use crate::generated_enums::{JobName, QueueName};
use crate::ids::{AssetId, ClusterGroupId, EmbeddingSpaceId, LibraryId, SmartAlbumId, UserGroupId, UserId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const JOB_PAYLOAD_VERSION: i16 = 1;

/// Typed, versioned background job payloads enqueued transactionally via `JobQueue::enqueue(&mut Tx, Job)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Job {
    GenerateThumbnails { asset_id: AssetId, force: bool },
    ExtractMetadata { asset_id: AssetId, force: bool },
    EncodeVideo { asset_id: AssetId, force: bool },
    DetectFaces { asset_id: AssetId, force: bool },
    RecognizeFaces { cluster_group_id: ClusterGroupId, deferred: bool },
    SmartSearchEmbed { asset_id: AssetId, space_id: Option<EmbeddingSpaceId>, force: bool },
    OcrExtract { asset_id: AssetId, force: bool },
    VlmCaption { asset_id: AssetId, force: bool },
    DetectDuplicates { owner_id: UserId },
    AutoStackRun { owner_id: UserId },
    SmartAlbumEvaluate { smart_album_id: SmartAlbumId },
    SmartMemoryGenerate { owner_id: UserId },
    WorkflowAssetTrigger { asset_id: AssetId, owner_id: UserId, trigger: String },
    StorageTemplateMigrationSingle { asset_id: AssetId },
    LibraryScan { library_id: LibraryId, force: bool },
    AssetDelete { asset_id: AssetId, from_external: bool },
    DatabaseBackup,
    IntegrityCheck { report_type: String },
    GrantExpirySweep,
    UploadSessionCleanup,
    SendNotificationEmail { user_id: UserId, subject: String, body_html: String },
    Custom { queue: QueueName, job_name: JobName, dedup_key: Option<String>, payload: serde_json::Value },
}

impl Job {
    pub fn queue(&self) -> QueueName {
        match self {
            Self::GenerateThumbnails { .. } => QueueName::ThumbnailGeneration,
            Self::ExtractMetadata { .. } => QueueName::MetadataExtraction,
            Self::EncodeVideo { .. } => QueueName::VideoConversion,
            Self::DetectFaces { .. } => QueueName::FaceDetection,
            Self::RecognizeFaces { .. } => QueueName::FacialRecognition,
            Self::SmartSearchEmbed { .. } | Self::VlmCaption { .. } => QueueName::SmartSearch,
            Self::OcrExtract { .. } => QueueName::Ocr,
            Self::DetectDuplicates { .. } => QueueName::DuplicateDetection,
            Self::StorageTemplateMigrationSingle { .. } => QueueName::StorageTemplateMigration,
            Self::LibraryScan { .. } => QueueName::Library,
            Self::WorkflowAssetTrigger { .. } => QueueName::Workflow,
            Self::DatabaseBackup => QueueName::BackupDatabase,
            Self::IntegrityCheck { .. } => QueueName::IntegrityCheck,
            Self::SendNotificationEmail { .. } => QueueName::Notifications,
            Self::AutoStackRun { .. }
            | Self::SmartAlbumEvaluate { .. }
            | Self::SmartMemoryGenerate { .. }
            | Self::AssetDelete { .. }
            | Self::GrantExpirySweep
            | Self::UploadSessionCleanup => QueueName::BackgroundTask,
            Self::Custom { queue, .. } => *queue,
        }
    }

    pub fn job_name(&self) -> JobName {
        match self {
            Self::GenerateThumbnails { .. } => JobName::AssetGenerateThumbnails,
            Self::ExtractMetadata { .. } => JobName::AssetExtractMetadata,
            Self::EncodeVideo { .. } => JobName::AssetEncodeVideo,
            Self::DetectFaces { .. } => JobName::AssetDetectFaces,
            Self::RecognizeFaces { .. } => JobName::FacialRecognition,
            Self::SmartSearchEmbed { .. } => JobName::SmartSearch,
            Self::OcrExtract { .. } => JobName::Ocr,
            Self::VlmCaption { .. } => JobName::VlmCaption,
            Self::DetectDuplicates { .. } => JobName::AssetDetectDuplicates,
            Self::AutoStackRun { .. } => JobName::AutoStackRun,
            Self::SmartAlbumEvaluate { .. } => JobName::SmartAlbumEvaluate,
            Self::SmartMemoryGenerate { .. } => JobName::SmartMemoryGenerate,
            Self::WorkflowAssetTrigger { .. } => JobName::WorkflowAssetTrigger,
            Self::StorageTemplateMigrationSingle { .. } => JobName::StorageTemplateMigrationSingle,
            Self::LibraryScan { .. } => JobName::LibrarySyncFiles,
            Self::AssetDelete { .. } => JobName::AssetDelete,
            Self::DatabaseBackup => JobName::DatabaseBackup,
            Self::IntegrityCheck { .. } => JobName::IntegrityMissingFiles,
            Self::GrantExpirySweep => JobName::GrantExpirySweep,
            Self::UploadSessionCleanup => JobName::UploadSessionCleanup,
            Self::SendNotificationEmail { .. } => JobName::SendMail,
            Self::Custom { job_name, .. } => *job_name,
        }
    }

    pub fn dedup_key(&self) -> Option<String> {
        match self {
            Self::GenerateThumbnails { asset_id, .. } => Some(format!("thumb:{asset_id}")),
            Self::ExtractMetadata { asset_id, .. } => Some(format!("meta:{asset_id}")),
            Self::EncodeVideo { asset_id, .. } => Some(format!("video:{asset_id}")),
            Self::DetectFaces { asset_id, .. } => Some(format!("face-det:{asset_id}")),
            Self::RecognizeFaces { cluster_group_id, .. } => Some(format!("face-rec:{cluster_group_id}")),
            Self::SmartSearchEmbed { asset_id, space_id, .. } => {
                Some(format!("embed:{asset_id}:{}", space_id.map_or_else(|| "active".into(), |s| s.to_string())))
            }
            Self::OcrExtract { asset_id, .. } => Some(format!("ocr:{asset_id}")),
            Self::VlmCaption { asset_id, .. } => Some(format!("vlm:{asset_id}")),
            Self::DetectDuplicates { owner_id } => Some(format!("dup:{owner_id}")),
            Self::AutoStackRun { owner_id } => Some(format!("autostack:{owner_id}")),
            Self::SmartAlbumEvaluate { smart_album_id } => Some(format!("smart-album:{smart_album_id}")),
            Self::SmartMemoryGenerate { owner_id } => Some(format!("smart-mem:{owner_id}")),
            Self::LibraryScan { library_id, .. } => Some(format!("lib-scan:{library_id}")),
            Self::StorageTemplateMigrationSingle { asset_id } => Some(format!("tmpl:{asset_id}")),
            Self::DatabaseBackup => Some("db-backup".into()),
            Self::GrantExpirySweep => Some("grant-expiry-sweep".into()),
            Self::UploadSessionCleanup => Some("upload-session-cleanup".into()),
            Self::Custom { dedup_key, .. } => dedup_key.clone(),
            _ => None,
        }
    }
}

/// Cross-domain events emitted inside transactions or over the real-time hub.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum DomainEvent {
    AssetUploaded { asset_id: AssetId, owner_id: UserId },
    AssetChanged { asset_id: AssetId, owner_id: UserId, changed_fields: Vec<String> },
    AssetLocked { asset_ids: Vec<AssetId>, owner_id: UserId },
    AssetDeleted { asset_ids: Vec<AssetId>, owner_id: UserId },
    GrantChanged { resource_id: Uuid, resource_kind: String, grantee_user_id: Option<UserId>, grantee_group_id: Option<UserGroupId> },
    GroupMembershipChanged { group_id: UserGroupId, user_id: UserId, added: bool },
    SmartAlbumUpdated { smart_album_id: SmartAlbumId, owner_id: UserId },
    ServerEvent { user_ids: Vec<UserId>, event_name: String, payload: serde_json::Value },
}
