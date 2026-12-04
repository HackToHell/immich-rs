use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Exact 172 upstream Immich v3.4.2 permissions + v2027 extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum Permission {
    #[serde(rename = "all")]
    All,
    #[serde(rename = "activity.create")]
    ActivityCreate,
    #[serde(rename = "activity.read")]
    ActivityRead,
    #[serde(rename = "activity.update")]
    ActivityUpdate,
    #[serde(rename = "activity.delete")]
    ActivityDelete,
    #[serde(rename = "activity.statistics")]
    ActivityStatistics,
    #[serde(rename = "apiKey.create")]
    ApiKeyCreate,
    #[serde(rename = "apiKey.read")]
    ApiKeyRead,
    #[serde(rename = "apiKey.update")]
    ApiKeyUpdate,
    #[serde(rename = "apiKey.delete")]
    ApiKeyDelete,
    #[serde(rename = "apiKey.rotate")]
    ApiKeyRotate,
    #[serde(rename = "asset.read")]
    AssetRead,
    #[serde(rename = "asset.update")]
    AssetUpdate,
    #[serde(rename = "asset.delete")]
    AssetDelete,
    #[serde(rename = "asset.statistics")]
    AssetStatistics,
    #[serde(rename = "asset.share")]
    AssetShare,
    #[serde(rename = "asset.view")]
    AssetView,
    #[serde(rename = "asset.download")]
    AssetDownload,
    #[serde(rename = "asset.upload")]
    AssetUpload,
    #[serde(rename = "asset.copy")]
    AssetCopy,
    #[serde(rename = "asset.derive")]
    AssetDerive,
    #[serde(rename = "assetFile.read")]
    AssetFileRead,
    #[serde(rename = "assetFile.delete")]
    AssetFileDelete,
    #[serde(rename = "assetFile.download")]
    AssetFileDownload,
    #[serde(rename = "asset.edit.get")]
    AssetEditGet,
    #[serde(rename = "asset.edit.create")]
    AssetEditCreate,
    #[serde(rename = "asset.edit.delete")]
    AssetEditDelete,
    #[serde(rename = "album.create")]
    AlbumCreate,
    #[serde(rename = "album.read")]
    AlbumRead,
    #[serde(rename = "album.update")]
    AlbumUpdate,
    #[serde(rename = "album.delete")]
    AlbumDelete,
    #[serde(rename = "album.statistics")]
    AlbumStatistics,
    #[serde(rename = "album.share")]
    AlbumShare,
    #[serde(rename = "album.download")]
    AlbumDownload,
    #[serde(rename = "albumAsset.create")]
    AlbumAssetCreate,
    #[serde(rename = "albumAsset.delete")]
    AlbumAssetDelete,
    #[serde(rename = "albumUser.create")]
    AlbumUserCreate,
    #[serde(rename = "albumUser.update")]
    AlbumUserUpdate,
    #[serde(rename = "albumUser.delete")]
    AlbumUserDelete,
    #[serde(rename = "auth.changePassword")]
    AuthChangePassword,
    #[serde(rename = "authDevice.delete")]
    AuthDeviceDelete,
    #[serde(rename = "archive.read")]
    ArchiveRead,
    #[serde(rename = "backup.list")]
    BackupList,
    #[serde(rename = "backup.download")]
    BackupDownload,
    #[serde(rename = "backup.upload")]
    BackupUpload,
    #[serde(rename = "backup.delete")]
    BackupDelete,
    #[serde(rename = "clusterGroup.read")]
    ClusterGroupRead,
    #[serde(rename = "clusterGroup.leave")]
    ClusterGroupLeave,
    #[serde(rename = "clusterGroup.admin")]
    ClusterGroupAdmin,
    #[serde(rename = "clusterGroupRequest.create")]
    ClusterGroupRequestCreate,
    #[serde(rename = "clusterGroupRequest.read")]
    ClusterGroupRequestRead,
    #[serde(rename = "clusterGroupRequest.delete")]
    ClusterGroupRequestDelete,
    #[serde(rename = "adminConfig.read")]
    AdminConfigRead,
    #[serde(rename = "adminConfig.update")]
    AdminConfigUpdate,
    #[serde(rename = "userConfig.read")]
    UserConfigRead,
    #[serde(rename = "duplicate.read")]
    DuplicateRead,
    #[serde(rename = "duplicate.delete")]
    DuplicateDelete,
    #[serde(rename = "face.create")]
    FaceCreate,
    #[serde(rename = "face.read")]
    FaceRead,
    #[serde(rename = "face.update")]
    FaceUpdate,
    #[serde(rename = "face.delete")]
    FaceDelete,
    #[serde(rename = "folder.read")]
    FolderRead,
    #[serde(rename = "job.create")]
    JobCreate,
    #[serde(rename = "job.read")]
    JobRead,
    #[serde(rename = "library.create")]
    LibraryCreate,
    #[serde(rename = "library.read")]
    LibraryRead,
    #[serde(rename = "library.update")]
    LibraryUpdate,
    #[serde(rename = "library.delete")]
    LibraryDelete,
    #[serde(rename = "library.statistics")]
    LibraryStatistics,
    #[serde(rename = "timeline.read")]
    TimelineRead,
    #[serde(rename = "timeline.download")]
    TimelineDownload,
    #[serde(rename = "maintenance")]
    Maintenance,
    #[serde(rename = "map.read")]
    MapRead,
    #[serde(rename = "map.search")]
    MapSearch,
    #[serde(rename = "memory.create")]
    MemoryCreate,
    #[serde(rename = "memory.read")]
    MemoryRead,
    #[serde(rename = "memory.update")]
    MemoryUpdate,
    #[serde(rename = "memory.delete")]
    MemoryDelete,
    #[serde(rename = "memory.statistics")]
    MemoryStatistics,
    #[serde(rename = "memoryAsset.create")]
    MemoryAssetCreate,
    #[serde(rename = "memoryAsset.delete")]
    MemoryAssetDelete,
    #[serde(rename = "notification.create")]
    NotificationCreate,
    #[serde(rename = "notification.read")]
    NotificationRead,
    #[serde(rename = "notification.update")]
    NotificationUpdate,
    #[serde(rename = "notification.delete")]
    NotificationDelete,
    #[serde(rename = "partner.create")]
    PartnerCreate,
    #[serde(rename = "partner.read")]
    PartnerRead,
    #[serde(rename = "partner.update")]
    PartnerUpdate,
    #[serde(rename = "partner.delete")]
    PartnerDelete,
    #[serde(rename = "passkey.read")]
    PasskeyRead,
    #[serde(rename = "passkey.update")]
    PasskeyUpdate,
    #[serde(rename = "passkey.delete")]
    PasskeyDelete,
    #[serde(rename = "person.create")]
    PersonCreate,
    #[serde(rename = "person.read")]
    PersonRead,
    #[serde(rename = "person.update")]
    PersonUpdate,
    #[serde(rename = "person.delete")]
    PersonDelete,
    #[serde(rename = "person.statistics")]
    PersonStatistics,
    #[serde(rename = "person.merge")]
    PersonMerge,
    #[serde(rename = "person.reassign")]
    PersonReassign,
    #[serde(rename = "pinCode.create")]
    PinCodeCreate,
    #[serde(rename = "pinCode.update")]
    PinCodeUpdate,
    #[serde(rename = "pinCode.delete")]
    PinCodeDelete,
    #[serde(rename = "plugin.create")]
    PluginCreate,
    #[serde(rename = "plugin.read")]
    PluginRead,
    #[serde(rename = "plugin.update")]
    PluginUpdate,
    #[serde(rename = "plugin.delete")]
    PluginDelete,
    #[serde(rename = "server.about")]
    ServerAbout,
    #[serde(rename = "server.apkLinks")]
    ServerApkLinks,
    #[serde(rename = "server.storage")]
    ServerStorage,
    #[serde(rename = "server.statistics")]
    ServerStatistics,
    #[serde(rename = "server.versionCheck")]
    ServerVersionCheck,
    #[serde(rename = "serverLicense.read")]
    ServerLicenseRead,
    #[serde(rename = "serverLicense.update")]
    ServerLicenseUpdate,
    #[serde(rename = "serverLicense.delete")]
    ServerLicenseDelete,
    #[serde(rename = "session.create")]
    SessionCreate,
    #[serde(rename = "session.read")]
    SessionRead,
    #[serde(rename = "session.update")]
    SessionUpdate,
    #[serde(rename = "session.delete")]
    SessionDelete,
    #[serde(rename = "session.lock")]
    SessionLock,
    #[serde(rename = "sharedLink.create")]
    SharedLinkCreate,
    #[serde(rename = "sharedLink.read")]
    SharedLinkRead,
    #[serde(rename = "sharedLink.update")]
    SharedLinkUpdate,
    #[serde(rename = "sharedLink.delete")]
    SharedLinkDelete,
    #[serde(rename = "stack.create")]
    StackCreate,
    #[serde(rename = "stack.read")]
    StackRead,
    #[serde(rename = "stack.update")]
    StackUpdate,
    #[serde(rename = "stack.delete")]
    StackDelete,
    #[serde(rename = "sync.stream")]
    SyncStream,
    #[serde(rename = "syncCheckpoint.read")]
    SyncCheckpointRead,
    #[serde(rename = "syncCheckpoint.update")]
    SyncCheckpointUpdate,
    #[serde(rename = "syncCheckpoint.delete")]
    SyncCheckpointDelete,
    #[serde(rename = "systemConfig.read")]
    SystemConfigRead,
    #[serde(rename = "systemConfig.update")]
    SystemConfigUpdate,
    #[serde(rename = "systemMetadata.read")]
    SystemMetadataRead,
    #[serde(rename = "systemMetadata.update")]
    SystemMetadataUpdate,
    #[serde(rename = "tag.create")]
    TagCreate,
    #[serde(rename = "tag.read")]
    TagRead,
    #[serde(rename = "tag.update")]
    TagUpdate,
    #[serde(rename = "tag.delete")]
    TagDelete,
    #[serde(rename = "tag.asset")]
    TagAsset,
    #[serde(rename = "user.read")]
    UserRead,
    #[serde(rename = "user.update")]
    UserUpdate,
    #[serde(rename = "userLicense.create")]
    UserLicenseCreate,
    #[serde(rename = "userLicense.read")]
    UserLicenseRead,
    #[serde(rename = "userLicense.update")]
    UserLicenseUpdate,
    #[serde(rename = "userLicense.delete")]
    UserLicenseDelete,
    #[serde(rename = "userOnboarding.read")]
    UserOnboardingRead,
    #[serde(rename = "userOnboarding.update")]
    UserOnboardingUpdate,
    #[serde(rename = "userOnboarding.delete")]
    UserOnboardingDelete,
    #[serde(rename = "userPreference.read")]
    UserPreferenceRead,
    #[serde(rename = "userPreference.update")]
    UserPreferenceUpdate,
    #[serde(rename = "userProfileImage.create")]
    UserProfileImageCreate,
    #[serde(rename = "userProfileImage.read")]
    UserProfileImageRead,
    #[serde(rename = "userProfileImage.update")]
    UserProfileImageUpdate,
    #[serde(rename = "userProfileImage.delete")]
    UserProfileImageDelete,
    #[serde(rename = "queue.read")]
    QueueRead,
    #[serde(rename = "queue.update")]
    QueueUpdate,
    #[serde(rename = "queueJob.create")]
    QueueJobCreate,
    #[serde(rename = "queueJob.read")]
    QueueJobRead,
    #[serde(rename = "queueJob.update")]
    QueueJobUpdate,
    #[serde(rename = "queueJob.delete")]
    QueueJobDelete,
    #[serde(rename = "workflow.create")]
    WorkflowCreate,
    #[serde(rename = "workflow.read")]
    WorkflowRead,
    #[serde(rename = "workflow.update")]
    WorkflowUpdate,
    #[serde(rename = "workflow.delete")]
    WorkflowDelete,
    #[serde(rename = "workflow.logs")]
    WorkflowLogs,
    #[serde(rename = "adminUser.create")]
    AdminUserCreate,
    #[serde(rename = "adminUser.read")]
    AdminUserRead,
    #[serde(rename = "adminUser.update")]
    AdminUserUpdate,
    #[serde(rename = "adminUser.delete")]
    AdminUserDelete,
    #[serde(rename = "adminSession.read")]
    AdminSessionRead,
    #[serde(rename = "adminAuth.unlinkAll")]
    AdminAuthUnlinkAll,
    #[serde(rename = "userGroup.create")]
    UserGroupCreate,
    #[serde(rename = "userGroup.read")]
    UserGroupRead,
    #[serde(rename = "userGroup.update")]
    UserGroupUpdate,
    #[serde(rename = "userGroup.delete")]
    UserGroupDelete,
    #[serde(rename = "smartAlbum.create")]
    SmartAlbumCreate,
    #[serde(rename = "smartAlbum.read")]
    SmartAlbumRead,
    #[serde(rename = "smartAlbum.update")]
    SmartAlbumUpdate,
    #[serde(rename = "smartAlbum.delete")]
    SmartAlbumDelete,
    #[serde(rename = "grant.create")]
    GrantCreate,
    #[serde(rename = "grant.read")]
    GrantRead,
    #[serde(rename = "grant.update")]
    GrantUpdate,
    #[serde(rename = "grant.delete")]
    GrantDelete,
    #[serde(rename = "aiModel.read")]
    AiModelRead,
    #[serde(rename = "aiModel.admin")]
    AiModelAdmin,
}
impl Permission {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::All => "all",
            Self::ActivityCreate => "activity.create",
            Self::ActivityRead => "activity.read",
            Self::ActivityUpdate => "activity.update",
            Self::ActivityDelete => "activity.delete",
            Self::ActivityStatistics => "activity.statistics",
            Self::ApiKeyCreate => "apiKey.create",
            Self::ApiKeyRead => "apiKey.read",
            Self::ApiKeyUpdate => "apiKey.update",
            Self::ApiKeyDelete => "apiKey.delete",
            Self::ApiKeyRotate => "apiKey.rotate",
            Self::AssetRead => "asset.read",
            Self::AssetUpdate => "asset.update",
            Self::AssetDelete => "asset.delete",
            Self::AssetStatistics => "asset.statistics",
            Self::AssetShare => "asset.share",
            Self::AssetView => "asset.view",
            Self::AssetDownload => "asset.download",
            Self::AssetUpload => "asset.upload",
            Self::AssetCopy => "asset.copy",
            Self::AssetDerive => "asset.derive",
            Self::AssetFileRead => "assetFile.read",
            Self::AssetFileDelete => "assetFile.delete",
            Self::AssetFileDownload => "assetFile.download",
            Self::AssetEditGet => "asset.edit.get",
            Self::AssetEditCreate => "asset.edit.create",
            Self::AssetEditDelete => "asset.edit.delete",
            Self::AlbumCreate => "album.create",
            Self::AlbumRead => "album.read",
            Self::AlbumUpdate => "album.update",
            Self::AlbumDelete => "album.delete",
            Self::AlbumStatistics => "album.statistics",
            Self::AlbumShare => "album.share",
            Self::AlbumDownload => "album.download",
            Self::AlbumAssetCreate => "albumAsset.create",
            Self::AlbumAssetDelete => "albumAsset.delete",
            Self::AlbumUserCreate => "albumUser.create",
            Self::AlbumUserUpdate => "albumUser.update",
            Self::AlbumUserDelete => "albumUser.delete",
            Self::AuthChangePassword => "auth.changePassword",
            Self::AuthDeviceDelete => "authDevice.delete",
            Self::ArchiveRead => "archive.read",
            Self::BackupList => "backup.list",
            Self::BackupDownload => "backup.download",
            Self::BackupUpload => "backup.upload",
            Self::BackupDelete => "backup.delete",
            Self::ClusterGroupRead => "clusterGroup.read",
            Self::ClusterGroupLeave => "clusterGroup.leave",
            Self::ClusterGroupAdmin => "clusterGroup.admin",
            Self::ClusterGroupRequestCreate => "clusterGroupRequest.create",
            Self::ClusterGroupRequestRead => "clusterGroupRequest.read",
            Self::ClusterGroupRequestDelete => "clusterGroupRequest.delete",
            Self::AdminConfigRead => "adminConfig.read",
            Self::AdminConfigUpdate => "adminConfig.update",
            Self::UserConfigRead => "userConfig.read",
            Self::DuplicateRead => "duplicate.read",
            Self::DuplicateDelete => "duplicate.delete",
            Self::FaceCreate => "face.create",
            Self::FaceRead => "face.read",
            Self::FaceUpdate => "face.update",
            Self::FaceDelete => "face.delete",
            Self::FolderRead => "folder.read",
            Self::JobCreate => "job.create",
            Self::JobRead => "job.read",
            Self::LibraryCreate => "library.create",
            Self::LibraryRead => "library.read",
            Self::LibraryUpdate => "library.update",
            Self::LibraryDelete => "library.delete",
            Self::LibraryStatistics => "library.statistics",
            Self::TimelineRead => "timeline.read",
            Self::TimelineDownload => "timeline.download",
            Self::Maintenance => "maintenance",
            Self::MapRead => "map.read",
            Self::MapSearch => "map.search",
            Self::MemoryCreate => "memory.create",
            Self::MemoryRead => "memory.read",
            Self::MemoryUpdate => "memory.update",
            Self::MemoryDelete => "memory.delete",
            Self::MemoryStatistics => "memory.statistics",
            Self::MemoryAssetCreate => "memoryAsset.create",
            Self::MemoryAssetDelete => "memoryAsset.delete",
            Self::NotificationCreate => "notification.create",
            Self::NotificationRead => "notification.read",
            Self::NotificationUpdate => "notification.update",
            Self::NotificationDelete => "notification.delete",
            Self::PartnerCreate => "partner.create",
            Self::PartnerRead => "partner.read",
            Self::PartnerUpdate => "partner.update",
            Self::PartnerDelete => "partner.delete",
            Self::PasskeyRead => "passkey.read",
            Self::PasskeyUpdate => "passkey.update",
            Self::PasskeyDelete => "passkey.delete",
            Self::PersonCreate => "person.create",
            Self::PersonRead => "person.read",
            Self::PersonUpdate => "person.update",
            Self::PersonDelete => "person.delete",
            Self::PersonStatistics => "person.statistics",
            Self::PersonMerge => "person.merge",
            Self::PersonReassign => "person.reassign",
            Self::PinCodeCreate => "pinCode.create",
            Self::PinCodeUpdate => "pinCode.update",
            Self::PinCodeDelete => "pinCode.delete",
            Self::PluginCreate => "plugin.create",
            Self::PluginRead => "plugin.read",
            Self::PluginUpdate => "plugin.update",
            Self::PluginDelete => "plugin.delete",
            Self::ServerAbout => "server.about",
            Self::ServerApkLinks => "server.apkLinks",
            Self::ServerStorage => "server.storage",
            Self::ServerStatistics => "server.statistics",
            Self::ServerVersionCheck => "server.versionCheck",
            Self::ServerLicenseRead => "serverLicense.read",
            Self::ServerLicenseUpdate => "serverLicense.update",
            Self::ServerLicenseDelete => "serverLicense.delete",
            Self::SessionCreate => "session.create",
            Self::SessionRead => "session.read",
            Self::SessionUpdate => "session.update",
            Self::SessionDelete => "session.delete",
            Self::SessionLock => "session.lock",
            Self::SharedLinkCreate => "sharedLink.create",
            Self::SharedLinkRead => "sharedLink.read",
            Self::SharedLinkUpdate => "sharedLink.update",
            Self::SharedLinkDelete => "sharedLink.delete",
            Self::StackCreate => "stack.create",
            Self::StackRead => "stack.read",
            Self::StackUpdate => "stack.update",
            Self::StackDelete => "stack.delete",
            Self::SyncStream => "sync.stream",
            Self::SyncCheckpointRead => "syncCheckpoint.read",
            Self::SyncCheckpointUpdate => "syncCheckpoint.update",
            Self::SyncCheckpointDelete => "syncCheckpoint.delete",
            Self::SystemConfigRead => "systemConfig.read",
            Self::SystemConfigUpdate => "systemConfig.update",
            Self::SystemMetadataRead => "systemMetadata.read",
            Self::SystemMetadataUpdate => "systemMetadata.update",
            Self::TagCreate => "tag.create",
            Self::TagRead => "tag.read",
            Self::TagUpdate => "tag.update",
            Self::TagDelete => "tag.delete",
            Self::TagAsset => "tag.asset",
            Self::UserRead => "user.read",
            Self::UserUpdate => "user.update",
            Self::UserLicenseCreate => "userLicense.create",
            Self::UserLicenseRead => "userLicense.read",
            Self::UserLicenseUpdate => "userLicense.update",
            Self::UserLicenseDelete => "userLicense.delete",
            Self::UserOnboardingRead => "userOnboarding.read",
            Self::UserOnboardingUpdate => "userOnboarding.update",
            Self::UserOnboardingDelete => "userOnboarding.delete",
            Self::UserPreferenceRead => "userPreference.read",
            Self::UserPreferenceUpdate => "userPreference.update",
            Self::UserProfileImageCreate => "userProfileImage.create",
            Self::UserProfileImageRead => "userProfileImage.read",
            Self::UserProfileImageUpdate => "userProfileImage.update",
            Self::UserProfileImageDelete => "userProfileImage.delete",
            Self::QueueRead => "queue.read",
            Self::QueueUpdate => "queue.update",
            Self::QueueJobCreate => "queueJob.create",
            Self::QueueJobRead => "queueJob.read",
            Self::QueueJobUpdate => "queueJob.update",
            Self::QueueJobDelete => "queueJob.delete",
            Self::WorkflowCreate => "workflow.create",
            Self::WorkflowRead => "workflow.read",
            Self::WorkflowUpdate => "workflow.update",
            Self::WorkflowDelete => "workflow.delete",
            Self::WorkflowLogs => "workflow.logs",
            Self::AdminUserCreate => "adminUser.create",
            Self::AdminUserRead => "adminUser.read",
            Self::AdminUserUpdate => "adminUser.update",
            Self::AdminUserDelete => "adminUser.delete",
            Self::AdminSessionRead => "adminSession.read",
            Self::AdminAuthUnlinkAll => "adminAuth.unlinkAll",
            Self::UserGroupCreate => "userGroup.create",
            Self::UserGroupRead => "userGroup.read",
            Self::UserGroupUpdate => "userGroup.update",
            Self::UserGroupDelete => "userGroup.delete",
            Self::SmartAlbumCreate => "smartAlbum.create",
            Self::SmartAlbumRead => "smartAlbum.read",
            Self::SmartAlbumUpdate => "smartAlbum.update",
            Self::SmartAlbumDelete => "smartAlbum.delete",
            Self::GrantCreate => "grant.create",
            Self::GrantRead => "grant.read",
            Self::GrantUpdate => "grant.update",
            Self::GrantDelete => "grant.delete",
            Self::AiModelRead => "aiModel.read",
            Self::AiModelAdmin => "aiModel.admin",
        }
    }
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "all" => Some(Self::All),
            "activity.create" => Some(Self::ActivityCreate),
            "activity.read" => Some(Self::ActivityRead),
            "activity.update" => Some(Self::ActivityUpdate),
            "activity.delete" => Some(Self::ActivityDelete),
            "activity.statistics" => Some(Self::ActivityStatistics),
            "apiKey.create" => Some(Self::ApiKeyCreate),
            "apiKey.read" => Some(Self::ApiKeyRead),
            "apiKey.update" => Some(Self::ApiKeyUpdate),
            "apiKey.delete" => Some(Self::ApiKeyDelete),
            "apiKey.rotate" => Some(Self::ApiKeyRotate),
            "asset.read" => Some(Self::AssetRead),
            "asset.update" => Some(Self::AssetUpdate),
            "asset.delete" => Some(Self::AssetDelete),
            "asset.statistics" => Some(Self::AssetStatistics),
            "asset.share" => Some(Self::AssetShare),
            "asset.view" => Some(Self::AssetView),
            "asset.download" => Some(Self::AssetDownload),
            "asset.upload" => Some(Self::AssetUpload),
            "asset.copy" => Some(Self::AssetCopy),
            "asset.derive" => Some(Self::AssetDerive),
            "assetFile.read" => Some(Self::AssetFileRead),
            "assetFile.delete" => Some(Self::AssetFileDelete),
            "assetFile.download" => Some(Self::AssetFileDownload),
            "asset.edit.get" => Some(Self::AssetEditGet),
            "asset.edit.create" => Some(Self::AssetEditCreate),
            "asset.edit.delete" => Some(Self::AssetEditDelete),
            "album.create" => Some(Self::AlbumCreate),
            "album.read" => Some(Self::AlbumRead),
            "album.update" => Some(Self::AlbumUpdate),
            "album.delete" => Some(Self::AlbumDelete),
            "album.statistics" => Some(Self::AlbumStatistics),
            "album.share" => Some(Self::AlbumShare),
            "album.download" => Some(Self::AlbumDownload),
            "albumAsset.create" => Some(Self::AlbumAssetCreate),
            "albumAsset.delete" => Some(Self::AlbumAssetDelete),
            "albumUser.create" => Some(Self::AlbumUserCreate),
            "albumUser.update" => Some(Self::AlbumUserUpdate),
            "albumUser.delete" => Some(Self::AlbumUserDelete),
            "auth.changePassword" => Some(Self::AuthChangePassword),
            "authDevice.delete" => Some(Self::AuthDeviceDelete),
            "archive.read" => Some(Self::ArchiveRead),
            "backup.list" => Some(Self::BackupList),
            "backup.download" => Some(Self::BackupDownload),
            "backup.upload" => Some(Self::BackupUpload),
            "backup.delete" => Some(Self::BackupDelete),
            "clusterGroup.read" => Some(Self::ClusterGroupRead),
            "clusterGroup.leave" => Some(Self::ClusterGroupLeave),
            "clusterGroup.admin" => Some(Self::ClusterGroupAdmin),
            "clusterGroupRequest.create" => Some(Self::ClusterGroupRequestCreate),
            "clusterGroupRequest.read" => Some(Self::ClusterGroupRequestRead),
            "clusterGroupRequest.delete" => Some(Self::ClusterGroupRequestDelete),
            "adminConfig.read" => Some(Self::AdminConfigRead),
            "adminConfig.update" => Some(Self::AdminConfigUpdate),
            "userConfig.read" => Some(Self::UserConfigRead),
            "duplicate.read" => Some(Self::DuplicateRead),
            "duplicate.delete" => Some(Self::DuplicateDelete),
            "face.create" => Some(Self::FaceCreate),
            "face.read" => Some(Self::FaceRead),
            "face.update" => Some(Self::FaceUpdate),
            "face.delete" => Some(Self::FaceDelete),
            "folder.read" => Some(Self::FolderRead),
            "job.create" => Some(Self::JobCreate),
            "job.read" => Some(Self::JobRead),
            "library.create" => Some(Self::LibraryCreate),
            "library.read" => Some(Self::LibraryRead),
            "library.update" => Some(Self::LibraryUpdate),
            "library.delete" => Some(Self::LibraryDelete),
            "library.statistics" => Some(Self::LibraryStatistics),
            "timeline.read" => Some(Self::TimelineRead),
            "timeline.download" => Some(Self::TimelineDownload),
            "maintenance" => Some(Self::Maintenance),
            "map.read" => Some(Self::MapRead),
            "map.search" => Some(Self::MapSearch),
            "memory.create" => Some(Self::MemoryCreate),
            "memory.read" => Some(Self::MemoryRead),
            "memory.update" => Some(Self::MemoryUpdate),
            "memory.delete" => Some(Self::MemoryDelete),
            "memory.statistics" => Some(Self::MemoryStatistics),
            "memoryAsset.create" => Some(Self::MemoryAssetCreate),
            "memoryAsset.delete" => Some(Self::MemoryAssetDelete),
            "notification.create" => Some(Self::NotificationCreate),
            "notification.read" => Some(Self::NotificationRead),
            "notification.update" => Some(Self::NotificationUpdate),
            "notification.delete" => Some(Self::NotificationDelete),
            "partner.create" => Some(Self::PartnerCreate),
            "partner.read" => Some(Self::PartnerRead),
            "partner.update" => Some(Self::PartnerUpdate),
            "partner.delete" => Some(Self::PartnerDelete),
            "passkey.read" => Some(Self::PasskeyRead),
            "passkey.update" => Some(Self::PasskeyUpdate),
            "passkey.delete" => Some(Self::PasskeyDelete),
            "person.create" => Some(Self::PersonCreate),
            "person.read" => Some(Self::PersonRead),
            "person.update" => Some(Self::PersonUpdate),
            "person.delete" => Some(Self::PersonDelete),
            "person.statistics" => Some(Self::PersonStatistics),
            "person.merge" => Some(Self::PersonMerge),
            "person.reassign" => Some(Self::PersonReassign),
            "pinCode.create" => Some(Self::PinCodeCreate),
            "pinCode.update" => Some(Self::PinCodeUpdate),
            "pinCode.delete" => Some(Self::PinCodeDelete),
            "plugin.create" => Some(Self::PluginCreate),
            "plugin.read" => Some(Self::PluginRead),
            "plugin.update" => Some(Self::PluginUpdate),
            "plugin.delete" => Some(Self::PluginDelete),
            "server.about" => Some(Self::ServerAbout),
            "server.apkLinks" => Some(Self::ServerApkLinks),
            "server.storage" => Some(Self::ServerStorage),
            "server.statistics" => Some(Self::ServerStatistics),
            "server.versionCheck" => Some(Self::ServerVersionCheck),
            "serverLicense.read" => Some(Self::ServerLicenseRead),
            "serverLicense.update" => Some(Self::ServerLicenseUpdate),
            "serverLicense.delete" => Some(Self::ServerLicenseDelete),
            "session.create" => Some(Self::SessionCreate),
            "session.read" => Some(Self::SessionRead),
            "session.update" => Some(Self::SessionUpdate),
            "session.delete" => Some(Self::SessionDelete),
            "session.lock" => Some(Self::SessionLock),
            "sharedLink.create" => Some(Self::SharedLinkCreate),
            "sharedLink.read" => Some(Self::SharedLinkRead),
            "sharedLink.update" => Some(Self::SharedLinkUpdate),
            "sharedLink.delete" => Some(Self::SharedLinkDelete),
            "stack.create" => Some(Self::StackCreate),
            "stack.read" => Some(Self::StackRead),
            "stack.update" => Some(Self::StackUpdate),
            "stack.delete" => Some(Self::StackDelete),
            "sync.stream" => Some(Self::SyncStream),
            "syncCheckpoint.read" => Some(Self::SyncCheckpointRead),
            "syncCheckpoint.update" => Some(Self::SyncCheckpointUpdate),
            "syncCheckpoint.delete" => Some(Self::SyncCheckpointDelete),
            "systemConfig.read" => Some(Self::SystemConfigRead),
            "systemConfig.update" => Some(Self::SystemConfigUpdate),
            "systemMetadata.read" => Some(Self::SystemMetadataRead),
            "systemMetadata.update" => Some(Self::SystemMetadataUpdate),
            "tag.create" => Some(Self::TagCreate),
            "tag.read" => Some(Self::TagRead),
            "tag.update" => Some(Self::TagUpdate),
            "tag.delete" => Some(Self::TagDelete),
            "tag.asset" => Some(Self::TagAsset),
            "user.read" => Some(Self::UserRead),
            "user.update" => Some(Self::UserUpdate),
            "userLicense.create" => Some(Self::UserLicenseCreate),
            "userLicense.read" => Some(Self::UserLicenseRead),
            "userLicense.update" => Some(Self::UserLicenseUpdate),
            "userLicense.delete" => Some(Self::UserLicenseDelete),
            "userOnboarding.read" => Some(Self::UserOnboardingRead),
            "userOnboarding.update" => Some(Self::UserOnboardingUpdate),
            "userOnboarding.delete" => Some(Self::UserOnboardingDelete),
            "userPreference.read" => Some(Self::UserPreferenceRead),
            "userPreference.update" => Some(Self::UserPreferenceUpdate),
            "userProfileImage.create" => Some(Self::UserProfileImageCreate),
            "userProfileImage.read" => Some(Self::UserProfileImageRead),
            "userProfileImage.update" => Some(Self::UserProfileImageUpdate),
            "userProfileImage.delete" => Some(Self::UserProfileImageDelete),
            "queue.read" => Some(Self::QueueRead),
            "queue.update" => Some(Self::QueueUpdate),
            "queueJob.create" => Some(Self::QueueJobCreate),
            "queueJob.read" => Some(Self::QueueJobRead),
            "queueJob.update" => Some(Self::QueueJobUpdate),
            "queueJob.delete" => Some(Self::QueueJobDelete),
            "workflow.create" => Some(Self::WorkflowCreate),
            "workflow.read" => Some(Self::WorkflowRead),
            "workflow.update" => Some(Self::WorkflowUpdate),
            "workflow.delete" => Some(Self::WorkflowDelete),
            "workflow.logs" => Some(Self::WorkflowLogs),
            "adminUser.create" => Some(Self::AdminUserCreate),
            "adminUser.read" => Some(Self::AdminUserRead),
            "adminUser.update" => Some(Self::AdminUserUpdate),
            "adminUser.delete" => Some(Self::AdminUserDelete),
            "adminSession.read" => Some(Self::AdminSessionRead),
            "adminAuth.unlinkAll" => Some(Self::AdminAuthUnlinkAll),
            "userGroup.create" => Some(Self::UserGroupCreate),
            "userGroup.read" => Some(Self::UserGroupRead),
            "userGroup.update" => Some(Self::UserGroupUpdate),
            "userGroup.delete" => Some(Self::UserGroupDelete),
            "smartAlbum.create" => Some(Self::SmartAlbumCreate),
            "smartAlbum.read" => Some(Self::SmartAlbumRead),
            "smartAlbum.update" => Some(Self::SmartAlbumUpdate),
            "smartAlbum.delete" => Some(Self::SmartAlbumDelete),
            "grant.create" => Some(Self::GrantCreate),
            "grant.read" => Some(Self::GrantRead),
            "grant.update" => Some(Self::GrantUpdate),
            "grant.delete" => Some(Self::GrantDelete),
            "aiModel.read" => Some(Self::AiModelRead),
            "aiModel.admin" => Some(Self::AiModelAdmin),
            _ => None,
        }
    }
    pub fn all() -> &'static [Self] {
        &[
            Self::All,
            Self::ActivityCreate,
            Self::ActivityRead,
            Self::ActivityUpdate,
            Self::ActivityDelete,
            Self::ActivityStatistics,
            Self::ApiKeyCreate,
            Self::ApiKeyRead,
            Self::ApiKeyUpdate,
            Self::ApiKeyDelete,
            Self::ApiKeyRotate,
            Self::AssetRead,
            Self::AssetUpdate,
            Self::AssetDelete,
            Self::AssetStatistics,
            Self::AssetShare,
            Self::AssetView,
            Self::AssetDownload,
            Self::AssetUpload,
            Self::AssetCopy,
            Self::AssetDerive,
            Self::AssetFileRead,
            Self::AssetFileDelete,
            Self::AssetFileDownload,
            Self::AssetEditGet,
            Self::AssetEditCreate,
            Self::AssetEditDelete,
            Self::AlbumCreate,
            Self::AlbumRead,
            Self::AlbumUpdate,
            Self::AlbumDelete,
            Self::AlbumStatistics,
            Self::AlbumShare,
            Self::AlbumDownload,
            Self::AlbumAssetCreate,
            Self::AlbumAssetDelete,
            Self::AlbumUserCreate,
            Self::AlbumUserUpdate,
            Self::AlbumUserDelete,
            Self::AuthChangePassword,
            Self::AuthDeviceDelete,
            Self::ArchiveRead,
            Self::BackupList,
            Self::BackupDownload,
            Self::BackupUpload,
            Self::BackupDelete,
            Self::ClusterGroupRead,
            Self::ClusterGroupLeave,
            Self::ClusterGroupAdmin,
            Self::ClusterGroupRequestCreate,
            Self::ClusterGroupRequestRead,
            Self::ClusterGroupRequestDelete,
            Self::AdminConfigRead,
            Self::AdminConfigUpdate,
            Self::UserConfigRead,
            Self::DuplicateRead,
            Self::DuplicateDelete,
            Self::FaceCreate,
            Self::FaceRead,
            Self::FaceUpdate,
            Self::FaceDelete,
            Self::FolderRead,
            Self::JobCreate,
            Self::JobRead,
            Self::LibraryCreate,
            Self::LibraryRead,
            Self::LibraryUpdate,
            Self::LibraryDelete,
            Self::LibraryStatistics,
            Self::TimelineRead,
            Self::TimelineDownload,
            Self::Maintenance,
            Self::MapRead,
            Self::MapSearch,
            Self::MemoryCreate,
            Self::MemoryRead,
            Self::MemoryUpdate,
            Self::MemoryDelete,
            Self::MemoryStatistics,
            Self::MemoryAssetCreate,
            Self::MemoryAssetDelete,
            Self::NotificationCreate,
            Self::NotificationRead,
            Self::NotificationUpdate,
            Self::NotificationDelete,
            Self::PartnerCreate,
            Self::PartnerRead,
            Self::PartnerUpdate,
            Self::PartnerDelete,
            Self::PasskeyRead,
            Self::PasskeyUpdate,
            Self::PasskeyDelete,
            Self::PersonCreate,
            Self::PersonRead,
            Self::PersonUpdate,
            Self::PersonDelete,
            Self::PersonStatistics,
            Self::PersonMerge,
            Self::PersonReassign,
            Self::PinCodeCreate,
            Self::PinCodeUpdate,
            Self::PinCodeDelete,
            Self::PluginCreate,
            Self::PluginRead,
            Self::PluginUpdate,
            Self::PluginDelete,
            Self::ServerAbout,
            Self::ServerApkLinks,
            Self::ServerStorage,
            Self::ServerStatistics,
            Self::ServerVersionCheck,
            Self::ServerLicenseRead,
            Self::ServerLicenseUpdate,
            Self::ServerLicenseDelete,
            Self::SessionCreate,
            Self::SessionRead,
            Self::SessionUpdate,
            Self::SessionDelete,
            Self::SessionLock,
            Self::SharedLinkCreate,
            Self::SharedLinkRead,
            Self::SharedLinkUpdate,
            Self::SharedLinkDelete,
            Self::StackCreate,
            Self::StackRead,
            Self::StackUpdate,
            Self::StackDelete,
            Self::SyncStream,
            Self::SyncCheckpointRead,
            Self::SyncCheckpointUpdate,
            Self::SyncCheckpointDelete,
            Self::SystemConfigRead,
            Self::SystemConfigUpdate,
            Self::SystemMetadataRead,
            Self::SystemMetadataUpdate,
            Self::TagCreate,
            Self::TagRead,
            Self::TagUpdate,
            Self::TagDelete,
            Self::TagAsset,
            Self::UserRead,
            Self::UserUpdate,
            Self::UserLicenseCreate,
            Self::UserLicenseRead,
            Self::UserLicenseUpdate,
            Self::UserLicenseDelete,
            Self::UserOnboardingRead,
            Self::UserOnboardingUpdate,
            Self::UserOnboardingDelete,
            Self::UserPreferenceRead,
            Self::UserPreferenceUpdate,
            Self::UserProfileImageCreate,
            Self::UserProfileImageRead,
            Self::UserProfileImageUpdate,
            Self::UserProfileImageDelete,
            Self::QueueRead,
            Self::QueueUpdate,
            Self::QueueJobCreate,
            Self::QueueJobRead,
            Self::QueueJobUpdate,
            Self::QueueJobDelete,
            Self::WorkflowCreate,
            Self::WorkflowRead,
            Self::WorkflowUpdate,
            Self::WorkflowDelete,
            Self::WorkflowLogs,
            Self::AdminUserCreate,
            Self::AdminUserRead,
            Self::AdminUserUpdate,
            Self::AdminUserDelete,
            Self::AdminSessionRead,
            Self::AdminAuthUnlinkAll,
            Self::UserGroupCreate,
            Self::UserGroupRead,
            Self::UserGroupUpdate,
            Self::UserGroupDelete,
            Self::SmartAlbumCreate,
            Self::SmartAlbumRead,
            Self::SmartAlbumUpdate,
            Self::SmartAlbumDelete,
            Self::GrantCreate,
            Self::GrantRead,
            Self::GrantUpdate,
            Self::GrantDelete,
            Self::AiModelRead,
            Self::AiModelAdmin,
        ]
    }
}
impl std::fmt::Display for Permission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}
impl std::str::FromStr for Permission {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> { Self::from_str_opt(s).ok_or_else(|| format!("invalid Permission: {s}")) }
}

/// Exact 19 upstream Immich v3.4.2 job queues.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum QueueName {
    #[serde(rename = "thumbnailGeneration")]
    ThumbnailGeneration,
    #[serde(rename = "metadataExtraction")]
    MetadataExtraction,
    #[serde(rename = "videoConversion")]
    VideoConversion,
    #[serde(rename = "faceDetection")]
    FaceDetection,
    #[serde(rename = "facialRecognition")]
    FacialRecognition,
    #[serde(rename = "smartSearch")]
    SmartSearch,
    #[serde(rename = "duplicateDetection")]
    DuplicateDetection,
    #[serde(rename = "backgroundTask")]
    BackgroundTask,
    #[serde(rename = "storageTemplateMigration")]
    StorageTemplateMigration,
    #[serde(rename = "migration")]
    Migration,
    #[serde(rename = "search")]
    Search,
    #[serde(rename = "sidecar")]
    Sidecar,
    #[serde(rename = "library")]
    Library,
    #[serde(rename = "notifications")]
    Notifications,
    #[serde(rename = "backupDatabase")]
    BackupDatabase,
    #[serde(rename = "ocr")]
    Ocr,
    #[serde(rename = "workflow")]
    Workflow,
    #[serde(rename = "integrityCheck")]
    IntegrityCheck,
    #[serde(rename = "editor")]
    Editor,
}
impl QueueName {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ThumbnailGeneration => "thumbnailGeneration",
            Self::MetadataExtraction => "metadataExtraction",
            Self::VideoConversion => "videoConversion",
            Self::FaceDetection => "faceDetection",
            Self::FacialRecognition => "facialRecognition",
            Self::SmartSearch => "smartSearch",
            Self::DuplicateDetection => "duplicateDetection",
            Self::BackgroundTask => "backgroundTask",
            Self::StorageTemplateMigration => "storageTemplateMigration",
            Self::Migration => "migration",
            Self::Search => "search",
            Self::Sidecar => "sidecar",
            Self::Library => "library",
            Self::Notifications => "notifications",
            Self::BackupDatabase => "backupDatabase",
            Self::Ocr => "ocr",
            Self::Workflow => "workflow",
            Self::IntegrityCheck => "integrityCheck",
            Self::Editor => "editor",
        }
    }
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "thumbnailGeneration" => Some(Self::ThumbnailGeneration),
            "metadataExtraction" => Some(Self::MetadataExtraction),
            "videoConversion" => Some(Self::VideoConversion),
            "faceDetection" => Some(Self::FaceDetection),
            "facialRecognition" => Some(Self::FacialRecognition),
            "smartSearch" => Some(Self::SmartSearch),
            "duplicateDetection" => Some(Self::DuplicateDetection),
            "backgroundTask" => Some(Self::BackgroundTask),
            "storageTemplateMigration" => Some(Self::StorageTemplateMigration),
            "migration" => Some(Self::Migration),
            "search" => Some(Self::Search),
            "sidecar" => Some(Self::Sidecar),
            "library" => Some(Self::Library),
            "notifications" => Some(Self::Notifications),
            "backupDatabase" => Some(Self::BackupDatabase),
            "ocr" => Some(Self::Ocr),
            "workflow" => Some(Self::Workflow),
            "integrityCheck" => Some(Self::IntegrityCheck),
            "editor" => Some(Self::Editor),
            _ => None,
        }
    }
    pub fn all() -> &'static [Self] {
        &[
            Self::ThumbnailGeneration,
            Self::MetadataExtraction,
            Self::VideoConversion,
            Self::FaceDetection,
            Self::FacialRecognition,
            Self::SmartSearch,
            Self::DuplicateDetection,
            Self::BackgroundTask,
            Self::StorageTemplateMigration,
            Self::Migration,
            Self::Search,
            Self::Sidecar,
            Self::Library,
            Self::Notifications,
            Self::BackupDatabase,
            Self::Ocr,
            Self::Workflow,
            Self::IntegrityCheck,
            Self::Editor,
        ]
    }
}
impl std::fmt::Display for QueueName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}
impl std::str::FromStr for QueueName {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> { Self::from_str_opt(s).ok_or_else(|| format!("invalid QueueName: {s}")) }
}

/// Exact 67 upstream Immich v3.4.2 job names + v2027 extensions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum JobName {
    #[serde(rename = "AssetDelete")]
    AssetDelete,
    #[serde(rename = "AssetDeleteCheck")]
    AssetDeleteCheck,
    #[serde(rename = "AssetDetectFacesQueueAll")]
    AssetDetectFacesQueueAll,
    #[serde(rename = "AssetDetectFaces")]
    AssetDetectFaces,
    #[serde(rename = "AssetDetectDuplicatesQueueAll")]
    AssetDetectDuplicatesQueueAll,
    #[serde(rename = "AssetDetectDuplicates")]
    AssetDetectDuplicates,
    #[serde(rename = "AssetEditThumbnailGeneration")]
    AssetEditThumbnailGeneration,
    #[serde(rename = "AssetEncodeVideoQueueAll")]
    AssetEncodeVideoQueueAll,
    #[serde(rename = "AssetEncodeVideo")]
    AssetEncodeVideo,
    #[serde(rename = "AssetEmptyTrash")]
    AssetEmptyTrash,
    #[serde(rename = "AssetExtractMetadataQueueAll")]
    AssetExtractMetadataQueueAll,
    #[serde(rename = "AssetExtractMetadata")]
    AssetExtractMetadata,
    #[serde(rename = "AssetFileMigration")]
    AssetFileMigration,
    #[serde(rename = "AssetGenerateThumbnailsQueueAll")]
    AssetGenerateThumbnailsQueueAll,
    #[serde(rename = "AssetGenerateThumbnails")]
    AssetGenerateThumbnails,
    #[serde(rename = "AuditTableCleanup")]
    AuditTableCleanup,
    #[serde(rename = "AuthChallengeCleanup")]
    AuthChallengeCleanup,
    #[serde(rename = "DatabaseBackup")]
    DatabaseBackup,
    #[serde(rename = "FacialRecognitionQueueAll")]
    FacialRecognitionQueueAll,
    #[serde(rename = "FacialRecognition")]
    FacialRecognition,
    #[serde(rename = "FileDelete")]
    FileDelete,
    #[serde(rename = "FileMigrationQueueAll")]
    FileMigrationQueueAll,
    #[serde(rename = "LibraryDeleteCheck")]
    LibraryDeleteCheck,
    #[serde(rename = "LibraryDelete")]
    LibraryDelete,
    #[serde(rename = "LibraryRemoveAsset")]
    LibraryRemoveAsset,
    #[serde(rename = "LibraryScanAssetsQueueAll")]
    LibraryScanAssetsQueueAll,
    #[serde(rename = "LibrarySyncAssets")]
    LibrarySyncAssets,
    #[serde(rename = "LibrarySyncFilesQueueAll")]
    LibrarySyncFilesQueueAll,
    #[serde(rename = "LibrarySyncFiles")]
    LibrarySyncFiles,
    #[serde(rename = "LibraryScanQueueAll")]
    LibraryScanQueueAll,
    #[serde(rename = "HlsSessionCleanup")]
    HlsSessionCleanup,
    #[serde(rename = "MemoryCleanup")]
    MemoryCleanup,
    #[serde(rename = "MemoryGenerate")]
    MemoryGenerate,
    #[serde(rename = "NotificationsCleanup")]
    NotificationsCleanup,
    #[serde(rename = "NotifyUserSignup")]
    NotifyUserSignup,
    #[serde(rename = "NotifyAlbumInvite")]
    NotifyAlbumInvite,
    #[serde(rename = "NotifyAlbumUpdate")]
    NotifyAlbumUpdate,
    #[serde(rename = "UserDelete")]
    UserDelete,
    #[serde(rename = "UserDeleteCheck")]
    UserDeleteCheck,
    #[serde(rename = "UserSyncUsage")]
    UserSyncUsage,
    #[serde(rename = "PersonCleanup")]
    PersonCleanup,
    #[serde(rename = "PersonFileMigration")]
    PersonFileMigration,
    #[serde(rename = "PersonGenerateThumbnail")]
    PersonGenerateThumbnail,
    #[serde(rename = "SessionCleanup")]
    SessionCleanup,
    #[serde(rename = "SendMail")]
    SendMail,
    #[serde(rename = "SidecarQueueAll")]
    SidecarQueueAll,
    #[serde(rename = "SidecarCheck")]
    SidecarCheck,
    #[serde(rename = "SidecarWrite")]
    SidecarWrite,
    #[serde(rename = "SmartSearchQueueAll")]
    SmartSearchQueueAll,
    #[serde(rename = "SmartSearch")]
    SmartSearch,
    #[serde(rename = "StorageTemplateMigration")]
    StorageTemplateMigration,
    #[serde(rename = "StorageTemplateMigrationSingle")]
    StorageTemplateMigrationSingle,
    #[serde(rename = "TagCleanup")]
    TagCleanup,
    #[serde(rename = "VersionCheck")]
    VersionCheck,
    #[serde(rename = "OcrQueueAll")]
    OcrQueueAll,
    #[serde(rename = "Ocr")]
    Ocr,
    #[serde(rename = "WorkflowAssetTrigger")]
    WorkflowAssetTrigger,
    #[serde(rename = "IntegrityUntrackedFilesQueueAll")]
    IntegrityUntrackedFilesQueueAll,
    #[serde(rename = "IntegrityUntrackedFiles")]
    IntegrityUntrackedFiles,
    #[serde(rename = "IntegrityUntrackedRefresh")]
    IntegrityUntrackedRefresh,
    #[serde(rename = "IntegrityMissingFilesQueueAll")]
    IntegrityMissingFilesQueueAll,
    #[serde(rename = "IntegrityMissingFiles")]
    IntegrityMissingFiles,
    #[serde(rename = "IntegrityMissingFilesRefresh")]
    IntegrityMissingFilesRefresh,
    #[serde(rename = "IntegrityChecksumFiles")]
    IntegrityChecksumFiles,
    #[serde(rename = "IntegrityChecksumFilesRefresh")]
    IntegrityChecksumFilesRefresh,
    #[serde(rename = "IntegrityDeleteReportType")]
    IntegrityDeleteReportType,
    #[serde(rename = "IntegrityDeleteReports")]
    IntegrityDeleteReports,
    #[serde(rename = "SmartAlbumEvaluate")]
    SmartAlbumEvaluate,
    #[serde(rename = "AutoStackRun")]
    AutoStackRun,
    #[serde(rename = "SmartMemoryGenerate")]
    SmartMemoryGenerate,
    #[serde(rename = "VlmCaption")]
    VlmCaption,
    #[serde(rename = "GrantExpirySweep")]
    GrantExpirySweep,
    #[serde(rename = "UploadSessionCleanup")]
    UploadSessionCleanup,
    #[serde(rename = "EmbeddingSpaceBackfill")]
    EmbeddingSpaceBackfill,
}
impl JobName {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AssetDelete => "AssetDelete",
            Self::AssetDeleteCheck => "AssetDeleteCheck",
            Self::AssetDetectFacesQueueAll => "AssetDetectFacesQueueAll",
            Self::AssetDetectFaces => "AssetDetectFaces",
            Self::AssetDetectDuplicatesQueueAll => "AssetDetectDuplicatesQueueAll",
            Self::AssetDetectDuplicates => "AssetDetectDuplicates",
            Self::AssetEditThumbnailGeneration => "AssetEditThumbnailGeneration",
            Self::AssetEncodeVideoQueueAll => "AssetEncodeVideoQueueAll",
            Self::AssetEncodeVideo => "AssetEncodeVideo",
            Self::AssetEmptyTrash => "AssetEmptyTrash",
            Self::AssetExtractMetadataQueueAll => "AssetExtractMetadataQueueAll",
            Self::AssetExtractMetadata => "AssetExtractMetadata",
            Self::AssetFileMigration => "AssetFileMigration",
            Self::AssetGenerateThumbnailsQueueAll => "AssetGenerateThumbnailsQueueAll",
            Self::AssetGenerateThumbnails => "AssetGenerateThumbnails",
            Self::AuditTableCleanup => "AuditTableCleanup",
            Self::AuthChallengeCleanup => "AuthChallengeCleanup",
            Self::DatabaseBackup => "DatabaseBackup",
            Self::FacialRecognitionQueueAll => "FacialRecognitionQueueAll",
            Self::FacialRecognition => "FacialRecognition",
            Self::FileDelete => "FileDelete",
            Self::FileMigrationQueueAll => "FileMigrationQueueAll",
            Self::LibraryDeleteCheck => "LibraryDeleteCheck",
            Self::LibraryDelete => "LibraryDelete",
            Self::LibraryRemoveAsset => "LibraryRemoveAsset",
            Self::LibraryScanAssetsQueueAll => "LibraryScanAssetsQueueAll",
            Self::LibrarySyncAssets => "LibrarySyncAssets",
            Self::LibrarySyncFilesQueueAll => "LibrarySyncFilesQueueAll",
            Self::LibrarySyncFiles => "LibrarySyncFiles",
            Self::LibraryScanQueueAll => "LibraryScanQueueAll",
            Self::HlsSessionCleanup => "HlsSessionCleanup",
            Self::MemoryCleanup => "MemoryCleanup",
            Self::MemoryGenerate => "MemoryGenerate",
            Self::NotificationsCleanup => "NotificationsCleanup",
            Self::NotifyUserSignup => "NotifyUserSignup",
            Self::NotifyAlbumInvite => "NotifyAlbumInvite",
            Self::NotifyAlbumUpdate => "NotifyAlbumUpdate",
            Self::UserDelete => "UserDelete",
            Self::UserDeleteCheck => "UserDeleteCheck",
            Self::UserSyncUsage => "UserSyncUsage",
            Self::PersonCleanup => "PersonCleanup",
            Self::PersonFileMigration => "PersonFileMigration",
            Self::PersonGenerateThumbnail => "PersonGenerateThumbnail",
            Self::SessionCleanup => "SessionCleanup",
            Self::SendMail => "SendMail",
            Self::SidecarQueueAll => "SidecarQueueAll",
            Self::SidecarCheck => "SidecarCheck",
            Self::SidecarWrite => "SidecarWrite",
            Self::SmartSearchQueueAll => "SmartSearchQueueAll",
            Self::SmartSearch => "SmartSearch",
            Self::StorageTemplateMigration => "StorageTemplateMigration",
            Self::StorageTemplateMigrationSingle => "StorageTemplateMigrationSingle",
            Self::TagCleanup => "TagCleanup",
            Self::VersionCheck => "VersionCheck",
            Self::OcrQueueAll => "OcrQueueAll",
            Self::Ocr => "Ocr",
            Self::WorkflowAssetTrigger => "WorkflowAssetTrigger",
            Self::IntegrityUntrackedFilesQueueAll => "IntegrityUntrackedFilesQueueAll",
            Self::IntegrityUntrackedFiles => "IntegrityUntrackedFiles",
            Self::IntegrityUntrackedRefresh => "IntegrityUntrackedRefresh",
            Self::IntegrityMissingFilesQueueAll => "IntegrityMissingFilesQueueAll",
            Self::IntegrityMissingFiles => "IntegrityMissingFiles",
            Self::IntegrityMissingFilesRefresh => "IntegrityMissingFilesRefresh",
            Self::IntegrityChecksumFiles => "IntegrityChecksumFiles",
            Self::IntegrityChecksumFilesRefresh => "IntegrityChecksumFilesRefresh",
            Self::IntegrityDeleteReportType => "IntegrityDeleteReportType",
            Self::IntegrityDeleteReports => "IntegrityDeleteReports",
            Self::SmartAlbumEvaluate => "SmartAlbumEvaluate",
            Self::AutoStackRun => "AutoStackRun",
            Self::SmartMemoryGenerate => "SmartMemoryGenerate",
            Self::VlmCaption => "VlmCaption",
            Self::GrantExpirySweep => "GrantExpirySweep",
            Self::UploadSessionCleanup => "UploadSessionCleanup",
            Self::EmbeddingSpaceBackfill => "EmbeddingSpaceBackfill",
        }
    }
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "AssetDelete" => Some(Self::AssetDelete),
            "AssetDeleteCheck" => Some(Self::AssetDeleteCheck),
            "AssetDetectFacesQueueAll" => Some(Self::AssetDetectFacesQueueAll),
            "AssetDetectFaces" => Some(Self::AssetDetectFaces),
            "AssetDetectDuplicatesQueueAll" => Some(Self::AssetDetectDuplicatesQueueAll),
            "AssetDetectDuplicates" => Some(Self::AssetDetectDuplicates),
            "AssetEditThumbnailGeneration" => Some(Self::AssetEditThumbnailGeneration),
            "AssetEncodeVideoQueueAll" => Some(Self::AssetEncodeVideoQueueAll),
            "AssetEncodeVideo" => Some(Self::AssetEncodeVideo),
            "AssetEmptyTrash" => Some(Self::AssetEmptyTrash),
            "AssetExtractMetadataQueueAll" => Some(Self::AssetExtractMetadataQueueAll),
            "AssetExtractMetadata" => Some(Self::AssetExtractMetadata),
            "AssetFileMigration" => Some(Self::AssetFileMigration),
            "AssetGenerateThumbnailsQueueAll" => Some(Self::AssetGenerateThumbnailsQueueAll),
            "AssetGenerateThumbnails" => Some(Self::AssetGenerateThumbnails),
            "AuditTableCleanup" => Some(Self::AuditTableCleanup),
            "AuthChallengeCleanup" => Some(Self::AuthChallengeCleanup),
            "DatabaseBackup" => Some(Self::DatabaseBackup),
            "FacialRecognitionQueueAll" => Some(Self::FacialRecognitionQueueAll),
            "FacialRecognition" => Some(Self::FacialRecognition),
            "FileDelete" => Some(Self::FileDelete),
            "FileMigrationQueueAll" => Some(Self::FileMigrationQueueAll),
            "LibraryDeleteCheck" => Some(Self::LibraryDeleteCheck),
            "LibraryDelete" => Some(Self::LibraryDelete),
            "LibraryRemoveAsset" => Some(Self::LibraryRemoveAsset),
            "LibraryScanAssetsQueueAll" => Some(Self::LibraryScanAssetsQueueAll),
            "LibrarySyncAssets" => Some(Self::LibrarySyncAssets),
            "LibrarySyncFilesQueueAll" => Some(Self::LibrarySyncFilesQueueAll),
            "LibrarySyncFiles" => Some(Self::LibrarySyncFiles),
            "LibraryScanQueueAll" => Some(Self::LibraryScanQueueAll),
            "HlsSessionCleanup" => Some(Self::HlsSessionCleanup),
            "MemoryCleanup" => Some(Self::MemoryCleanup),
            "MemoryGenerate" => Some(Self::MemoryGenerate),
            "NotificationsCleanup" => Some(Self::NotificationsCleanup),
            "NotifyUserSignup" => Some(Self::NotifyUserSignup),
            "NotifyAlbumInvite" => Some(Self::NotifyAlbumInvite),
            "NotifyAlbumUpdate" => Some(Self::NotifyAlbumUpdate),
            "UserDelete" => Some(Self::UserDelete),
            "UserDeleteCheck" => Some(Self::UserDeleteCheck),
            "UserSyncUsage" => Some(Self::UserSyncUsage),
            "PersonCleanup" => Some(Self::PersonCleanup),
            "PersonFileMigration" => Some(Self::PersonFileMigration),
            "PersonGenerateThumbnail" => Some(Self::PersonGenerateThumbnail),
            "SessionCleanup" => Some(Self::SessionCleanup),
            "SendMail" => Some(Self::SendMail),
            "SidecarQueueAll" => Some(Self::SidecarQueueAll),
            "SidecarCheck" => Some(Self::SidecarCheck),
            "SidecarWrite" => Some(Self::SidecarWrite),
            "SmartSearchQueueAll" => Some(Self::SmartSearchQueueAll),
            "SmartSearch" => Some(Self::SmartSearch),
            "StorageTemplateMigration" => Some(Self::StorageTemplateMigration),
            "StorageTemplateMigrationSingle" => Some(Self::StorageTemplateMigrationSingle),
            "TagCleanup" => Some(Self::TagCleanup),
            "VersionCheck" => Some(Self::VersionCheck),
            "OcrQueueAll" => Some(Self::OcrQueueAll),
            "Ocr" => Some(Self::Ocr),
            "WorkflowAssetTrigger" => Some(Self::WorkflowAssetTrigger),
            "IntegrityUntrackedFilesQueueAll" => Some(Self::IntegrityUntrackedFilesQueueAll),
            "IntegrityUntrackedFiles" => Some(Self::IntegrityUntrackedFiles),
            "IntegrityUntrackedRefresh" => Some(Self::IntegrityUntrackedRefresh),
            "IntegrityMissingFilesQueueAll" => Some(Self::IntegrityMissingFilesQueueAll),
            "IntegrityMissingFiles" => Some(Self::IntegrityMissingFiles),
            "IntegrityMissingFilesRefresh" => Some(Self::IntegrityMissingFilesRefresh),
            "IntegrityChecksumFiles" => Some(Self::IntegrityChecksumFiles),
            "IntegrityChecksumFilesRefresh" => Some(Self::IntegrityChecksumFilesRefresh),
            "IntegrityDeleteReportType" => Some(Self::IntegrityDeleteReportType),
            "IntegrityDeleteReports" => Some(Self::IntegrityDeleteReports),
            "SmartAlbumEvaluate" => Some(Self::SmartAlbumEvaluate),
            "AutoStackRun" => Some(Self::AutoStackRun),
            "SmartMemoryGenerate" => Some(Self::SmartMemoryGenerate),
            "VlmCaption" => Some(Self::VlmCaption),
            "GrantExpirySweep" => Some(Self::GrantExpirySweep),
            "UploadSessionCleanup" => Some(Self::UploadSessionCleanup),
            "EmbeddingSpaceBackfill" => Some(Self::EmbeddingSpaceBackfill),
            _ => None,
        }
    }
    pub fn all() -> &'static [Self] {
        &[
            Self::AssetDelete,
            Self::AssetDeleteCheck,
            Self::AssetDetectFacesQueueAll,
            Self::AssetDetectFaces,
            Self::AssetDetectDuplicatesQueueAll,
            Self::AssetDetectDuplicates,
            Self::AssetEditThumbnailGeneration,
            Self::AssetEncodeVideoQueueAll,
            Self::AssetEncodeVideo,
            Self::AssetEmptyTrash,
            Self::AssetExtractMetadataQueueAll,
            Self::AssetExtractMetadata,
            Self::AssetFileMigration,
            Self::AssetGenerateThumbnailsQueueAll,
            Self::AssetGenerateThumbnails,
            Self::AuditTableCleanup,
            Self::AuthChallengeCleanup,
            Self::DatabaseBackup,
            Self::FacialRecognitionQueueAll,
            Self::FacialRecognition,
            Self::FileDelete,
            Self::FileMigrationQueueAll,
            Self::LibraryDeleteCheck,
            Self::LibraryDelete,
            Self::LibraryRemoveAsset,
            Self::LibraryScanAssetsQueueAll,
            Self::LibrarySyncAssets,
            Self::LibrarySyncFilesQueueAll,
            Self::LibrarySyncFiles,
            Self::LibraryScanQueueAll,
            Self::HlsSessionCleanup,
            Self::MemoryCleanup,
            Self::MemoryGenerate,
            Self::NotificationsCleanup,
            Self::NotifyUserSignup,
            Self::NotifyAlbumInvite,
            Self::NotifyAlbumUpdate,
            Self::UserDelete,
            Self::UserDeleteCheck,
            Self::UserSyncUsage,
            Self::PersonCleanup,
            Self::PersonFileMigration,
            Self::PersonGenerateThumbnail,
            Self::SessionCleanup,
            Self::SendMail,
            Self::SidecarQueueAll,
            Self::SidecarCheck,
            Self::SidecarWrite,
            Self::SmartSearchQueueAll,
            Self::SmartSearch,
            Self::StorageTemplateMigration,
            Self::StorageTemplateMigrationSingle,
            Self::TagCleanup,
            Self::VersionCheck,
            Self::OcrQueueAll,
            Self::Ocr,
            Self::WorkflowAssetTrigger,
            Self::IntegrityUntrackedFilesQueueAll,
            Self::IntegrityUntrackedFiles,
            Self::IntegrityUntrackedRefresh,
            Self::IntegrityMissingFilesQueueAll,
            Self::IntegrityMissingFiles,
            Self::IntegrityMissingFilesRefresh,
            Self::IntegrityChecksumFiles,
            Self::IntegrityChecksumFilesRefresh,
            Self::IntegrityDeleteReportType,
            Self::IntegrityDeleteReports,
            Self::SmartAlbumEvaluate,
            Self::AutoStackRun,
            Self::SmartMemoryGenerate,
            Self::VlmCaption,
            Self::GrantExpirySweep,
            Self::UploadSessionCleanup,
            Self::EmbeddingSpaceBackfill,
        ]
    }
}
impl std::fmt::Display for JobName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}
impl std::str::FromStr for JobName {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> { Self::from_str_opt(s).ok_or_else(|| format!("invalid JobName: {s}")) }
}

/// Exact 63 upstream Immich v3.4.2 Sync v2 entity types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum SyncEntityType {
    #[serde(rename = "AuthUserV1")]
    AuthUserV1,
    #[serde(rename = "AuthUserV2")]
    AuthUserV2,
    #[serde(rename = "UserV1")]
    UserV1,
    #[serde(rename = "UserDeleteV1")]
    UserDeleteV1,
    #[serde(rename = "AssetV1")]
    AssetV1,
    #[serde(rename = "AssetV2")]
    AssetV2,
    #[serde(rename = "AssetDeleteV1")]
    AssetDeleteV1,
    #[serde(rename = "AssetExifV1")]
    AssetExifV1,
    #[serde(rename = "AssetEditV1")]
    AssetEditV1,
    #[serde(rename = "AssetEditDeleteV1")]
    AssetEditDeleteV1,
    #[serde(rename = "AssetMetadataV1")]
    AssetMetadataV1,
    #[serde(rename = "AssetMetadataDeleteV1")]
    AssetMetadataDeleteV1,
    #[serde(rename = "AssetOcrV1")]
    AssetOcrV1,
    #[serde(rename = "AssetOcrDeleteV1")]
    AssetOcrDeleteV1,
    #[serde(rename = "PartnerV1")]
    PartnerV1,
    #[serde(rename = "PartnerDeleteV1")]
    PartnerDeleteV1,
    #[serde(rename = "PartnerAssetV1")]
    PartnerAssetV1,
    #[serde(rename = "PartnerAssetV2")]
    PartnerAssetV2,
    #[serde(rename = "PartnerAssetBackfillV1")]
    PartnerAssetBackfillV1,
    #[serde(rename = "PartnerAssetBackfillV2")]
    PartnerAssetBackfillV2,
    #[serde(rename = "PartnerAssetDeleteV1")]
    PartnerAssetDeleteV1,
    #[serde(rename = "PartnerAssetExifV1")]
    PartnerAssetExifV1,
    #[serde(rename = "PartnerAssetExifBackfillV1")]
    PartnerAssetExifBackfillV1,
    #[serde(rename = "PartnerStackBackfillV1")]
    PartnerStackBackfillV1,
    #[serde(rename = "PartnerStackDeleteV1")]
    PartnerStackDeleteV1,
    #[serde(rename = "PartnerStackV1")]
    PartnerStackV1,
    #[serde(rename = "AlbumV1")]
    AlbumV1,
    #[serde(rename = "AlbumV2")]
    AlbumV2,
    #[serde(rename = "AlbumDeleteV1")]
    AlbumDeleteV1,
    #[serde(rename = "AlbumUserV1")]
    AlbumUserV1,
    #[serde(rename = "AlbumUserBackfillV1")]
    AlbumUserBackfillV1,
    #[serde(rename = "AlbumUserDeleteV1")]
    AlbumUserDeleteV1,
    #[serde(rename = "AlbumAssetCreateV1")]
    AlbumAssetCreateV1,
    #[serde(rename = "AlbumAssetCreateV2")]
    AlbumAssetCreateV2,
    #[serde(rename = "AlbumAssetUpdateV1")]
    AlbumAssetUpdateV1,
    #[serde(rename = "AlbumAssetUpdateV2")]
    AlbumAssetUpdateV2,
    #[serde(rename = "AlbumAssetBackfillV1")]
    AlbumAssetBackfillV1,
    #[serde(rename = "AlbumAssetBackfillV2")]
    AlbumAssetBackfillV2,
    #[serde(rename = "AlbumAssetExifCreateV1")]
    AlbumAssetExifCreateV1,
    #[serde(rename = "AlbumAssetExifUpdateV1")]
    AlbumAssetExifUpdateV1,
    #[serde(rename = "AlbumAssetExifBackfillV1")]
    AlbumAssetExifBackfillV1,
    #[serde(rename = "AlbumToAssetV1")]
    AlbumToAssetV1,
    #[serde(rename = "AlbumToAssetDeleteV1")]
    AlbumToAssetDeleteV1,
    #[serde(rename = "AlbumToAssetBackfillV1")]
    AlbumToAssetBackfillV1,
    #[serde(rename = "MemoryV1")]
    MemoryV1,
    #[serde(rename = "MemoryV2")]
    MemoryV2,
    #[serde(rename = "MemoryDeleteV1")]
    MemoryDeleteV1,
    #[serde(rename = "MemoryToAssetV1")]
    MemoryToAssetV1,
    #[serde(rename = "MemoryToAssetV2")]
    MemoryToAssetV2,
    #[serde(rename = "MemoryToAssetDeleteV1")]
    MemoryToAssetDeleteV1,
    #[serde(rename = "StackV1")]
    StackV1,
    #[serde(rename = "StackDeleteV1")]
    StackDeleteV1,
    #[serde(rename = "PersonV1")]
    PersonV1,
    #[serde(rename = "PersonDeleteV1")]
    PersonDeleteV1,
    #[serde(rename = "AssetFaceV1")]
    AssetFaceV1,
    #[serde(rename = "AssetFaceV2")]
    AssetFaceV2,
    #[serde(rename = "AssetFaceV3")]
    AssetFaceV3,
    #[serde(rename = "AssetFaceDeleteV1")]
    AssetFaceDeleteV1,
    #[serde(rename = "UserMetadataV1")]
    UserMetadataV1,
    #[serde(rename = "UserMetadataDeleteV1")]
    UserMetadataDeleteV1,
    #[serde(rename = "SyncAckV1")]
    SyncAckV1,
    #[serde(rename = "SyncResetV1")]
    SyncResetV1,
    #[serde(rename = "SyncCompleteV1")]
    SyncCompleteV1,
}
impl SyncEntityType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AuthUserV1 => "AuthUserV1",
            Self::AuthUserV2 => "AuthUserV2",
            Self::UserV1 => "UserV1",
            Self::UserDeleteV1 => "UserDeleteV1",
            Self::AssetV1 => "AssetV1",
            Self::AssetV2 => "AssetV2",
            Self::AssetDeleteV1 => "AssetDeleteV1",
            Self::AssetExifV1 => "AssetExifV1",
            Self::AssetEditV1 => "AssetEditV1",
            Self::AssetEditDeleteV1 => "AssetEditDeleteV1",
            Self::AssetMetadataV1 => "AssetMetadataV1",
            Self::AssetMetadataDeleteV1 => "AssetMetadataDeleteV1",
            Self::AssetOcrV1 => "AssetOcrV1",
            Self::AssetOcrDeleteV1 => "AssetOcrDeleteV1",
            Self::PartnerV1 => "PartnerV1",
            Self::PartnerDeleteV1 => "PartnerDeleteV1",
            Self::PartnerAssetV1 => "PartnerAssetV1",
            Self::PartnerAssetV2 => "PartnerAssetV2",
            Self::PartnerAssetBackfillV1 => "PartnerAssetBackfillV1",
            Self::PartnerAssetBackfillV2 => "PartnerAssetBackfillV2",
            Self::PartnerAssetDeleteV1 => "PartnerAssetDeleteV1",
            Self::PartnerAssetExifV1 => "PartnerAssetExifV1",
            Self::PartnerAssetExifBackfillV1 => "PartnerAssetExifBackfillV1",
            Self::PartnerStackBackfillV1 => "PartnerStackBackfillV1",
            Self::PartnerStackDeleteV1 => "PartnerStackDeleteV1",
            Self::PartnerStackV1 => "PartnerStackV1",
            Self::AlbumV1 => "AlbumV1",
            Self::AlbumV2 => "AlbumV2",
            Self::AlbumDeleteV1 => "AlbumDeleteV1",
            Self::AlbumUserV1 => "AlbumUserV1",
            Self::AlbumUserBackfillV1 => "AlbumUserBackfillV1",
            Self::AlbumUserDeleteV1 => "AlbumUserDeleteV1",
            Self::AlbumAssetCreateV1 => "AlbumAssetCreateV1",
            Self::AlbumAssetCreateV2 => "AlbumAssetCreateV2",
            Self::AlbumAssetUpdateV1 => "AlbumAssetUpdateV1",
            Self::AlbumAssetUpdateV2 => "AlbumAssetUpdateV2",
            Self::AlbumAssetBackfillV1 => "AlbumAssetBackfillV1",
            Self::AlbumAssetBackfillV2 => "AlbumAssetBackfillV2",
            Self::AlbumAssetExifCreateV1 => "AlbumAssetExifCreateV1",
            Self::AlbumAssetExifUpdateV1 => "AlbumAssetExifUpdateV1",
            Self::AlbumAssetExifBackfillV1 => "AlbumAssetExifBackfillV1",
            Self::AlbumToAssetV1 => "AlbumToAssetV1",
            Self::AlbumToAssetDeleteV1 => "AlbumToAssetDeleteV1",
            Self::AlbumToAssetBackfillV1 => "AlbumToAssetBackfillV1",
            Self::MemoryV1 => "MemoryV1",
            Self::MemoryV2 => "MemoryV2",
            Self::MemoryDeleteV1 => "MemoryDeleteV1",
            Self::MemoryToAssetV1 => "MemoryToAssetV1",
            Self::MemoryToAssetV2 => "MemoryToAssetV2",
            Self::MemoryToAssetDeleteV1 => "MemoryToAssetDeleteV1",
            Self::StackV1 => "StackV1",
            Self::StackDeleteV1 => "StackDeleteV1",
            Self::PersonV1 => "PersonV1",
            Self::PersonDeleteV1 => "PersonDeleteV1",
            Self::AssetFaceV1 => "AssetFaceV1",
            Self::AssetFaceV2 => "AssetFaceV2",
            Self::AssetFaceV3 => "AssetFaceV3",
            Self::AssetFaceDeleteV1 => "AssetFaceDeleteV1",
            Self::UserMetadataV1 => "UserMetadataV1",
            Self::UserMetadataDeleteV1 => "UserMetadataDeleteV1",
            Self::SyncAckV1 => "SyncAckV1",
            Self::SyncResetV1 => "SyncResetV1",
            Self::SyncCompleteV1 => "SyncCompleteV1",
        }
    }
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "AuthUserV1" => Some(Self::AuthUserV1),
            "AuthUserV2" => Some(Self::AuthUserV2),
            "UserV1" => Some(Self::UserV1),
            "UserDeleteV1" => Some(Self::UserDeleteV1),
            "AssetV1" => Some(Self::AssetV1),
            "AssetV2" => Some(Self::AssetV2),
            "AssetDeleteV1" => Some(Self::AssetDeleteV1),
            "AssetExifV1" => Some(Self::AssetExifV1),
            "AssetEditV1" => Some(Self::AssetEditV1),
            "AssetEditDeleteV1" => Some(Self::AssetEditDeleteV1),
            "AssetMetadataV1" => Some(Self::AssetMetadataV1),
            "AssetMetadataDeleteV1" => Some(Self::AssetMetadataDeleteV1),
            "AssetOcrV1" => Some(Self::AssetOcrV1),
            "AssetOcrDeleteV1" => Some(Self::AssetOcrDeleteV1),
            "PartnerV1" => Some(Self::PartnerV1),
            "PartnerDeleteV1" => Some(Self::PartnerDeleteV1),
            "PartnerAssetV1" => Some(Self::PartnerAssetV1),
            "PartnerAssetV2" => Some(Self::PartnerAssetV2),
            "PartnerAssetBackfillV1" => Some(Self::PartnerAssetBackfillV1),
            "PartnerAssetBackfillV2" => Some(Self::PartnerAssetBackfillV2),
            "PartnerAssetDeleteV1" => Some(Self::PartnerAssetDeleteV1),
            "PartnerAssetExifV1" => Some(Self::PartnerAssetExifV1),
            "PartnerAssetExifBackfillV1" => Some(Self::PartnerAssetExifBackfillV1),
            "PartnerStackBackfillV1" => Some(Self::PartnerStackBackfillV1),
            "PartnerStackDeleteV1" => Some(Self::PartnerStackDeleteV1),
            "PartnerStackV1" => Some(Self::PartnerStackV1),
            "AlbumV1" => Some(Self::AlbumV1),
            "AlbumV2" => Some(Self::AlbumV2),
            "AlbumDeleteV1" => Some(Self::AlbumDeleteV1),
            "AlbumUserV1" => Some(Self::AlbumUserV1),
            "AlbumUserBackfillV1" => Some(Self::AlbumUserBackfillV1),
            "AlbumUserDeleteV1" => Some(Self::AlbumUserDeleteV1),
            "AlbumAssetCreateV1" => Some(Self::AlbumAssetCreateV1),
            "AlbumAssetCreateV2" => Some(Self::AlbumAssetCreateV2),
            "AlbumAssetUpdateV1" => Some(Self::AlbumAssetUpdateV1),
            "AlbumAssetUpdateV2" => Some(Self::AlbumAssetUpdateV2),
            "AlbumAssetBackfillV1" => Some(Self::AlbumAssetBackfillV1),
            "AlbumAssetBackfillV2" => Some(Self::AlbumAssetBackfillV2),
            "AlbumAssetExifCreateV1" => Some(Self::AlbumAssetExifCreateV1),
            "AlbumAssetExifUpdateV1" => Some(Self::AlbumAssetExifUpdateV1),
            "AlbumAssetExifBackfillV1" => Some(Self::AlbumAssetExifBackfillV1),
            "AlbumToAssetV1" => Some(Self::AlbumToAssetV1),
            "AlbumToAssetDeleteV1" => Some(Self::AlbumToAssetDeleteV1),
            "AlbumToAssetBackfillV1" => Some(Self::AlbumToAssetBackfillV1),
            "MemoryV1" => Some(Self::MemoryV1),
            "MemoryV2" => Some(Self::MemoryV2),
            "MemoryDeleteV1" => Some(Self::MemoryDeleteV1),
            "MemoryToAssetV1" => Some(Self::MemoryToAssetV1),
            "MemoryToAssetV2" => Some(Self::MemoryToAssetV2),
            "MemoryToAssetDeleteV1" => Some(Self::MemoryToAssetDeleteV1),
            "StackV1" => Some(Self::StackV1),
            "StackDeleteV1" => Some(Self::StackDeleteV1),
            "PersonV1" => Some(Self::PersonV1),
            "PersonDeleteV1" => Some(Self::PersonDeleteV1),
            "AssetFaceV1" => Some(Self::AssetFaceV1),
            "AssetFaceV2" => Some(Self::AssetFaceV2),
            "AssetFaceV3" => Some(Self::AssetFaceV3),
            "AssetFaceDeleteV1" => Some(Self::AssetFaceDeleteV1),
            "UserMetadataV1" => Some(Self::UserMetadataV1),
            "UserMetadataDeleteV1" => Some(Self::UserMetadataDeleteV1),
            "SyncAckV1" => Some(Self::SyncAckV1),
            "SyncResetV1" => Some(Self::SyncResetV1),
            "SyncCompleteV1" => Some(Self::SyncCompleteV1),
            _ => None,
        }
    }
    pub fn all() -> &'static [Self] {
        &[
            Self::AuthUserV1,
            Self::AuthUserV2,
            Self::UserV1,
            Self::UserDeleteV1,
            Self::AssetV1,
            Self::AssetV2,
            Self::AssetDeleteV1,
            Self::AssetExifV1,
            Self::AssetEditV1,
            Self::AssetEditDeleteV1,
            Self::AssetMetadataV1,
            Self::AssetMetadataDeleteV1,
            Self::AssetOcrV1,
            Self::AssetOcrDeleteV1,
            Self::PartnerV1,
            Self::PartnerDeleteV1,
            Self::PartnerAssetV1,
            Self::PartnerAssetV2,
            Self::PartnerAssetBackfillV1,
            Self::PartnerAssetBackfillV2,
            Self::PartnerAssetDeleteV1,
            Self::PartnerAssetExifV1,
            Self::PartnerAssetExifBackfillV1,
            Self::PartnerStackBackfillV1,
            Self::PartnerStackDeleteV1,
            Self::PartnerStackV1,
            Self::AlbumV1,
            Self::AlbumV2,
            Self::AlbumDeleteV1,
            Self::AlbumUserV1,
            Self::AlbumUserBackfillV1,
            Self::AlbumUserDeleteV1,
            Self::AlbumAssetCreateV1,
            Self::AlbumAssetCreateV2,
            Self::AlbumAssetUpdateV1,
            Self::AlbumAssetUpdateV2,
            Self::AlbumAssetBackfillV1,
            Self::AlbumAssetBackfillV2,
            Self::AlbumAssetExifCreateV1,
            Self::AlbumAssetExifUpdateV1,
            Self::AlbumAssetExifBackfillV1,
            Self::AlbumToAssetV1,
            Self::AlbumToAssetDeleteV1,
            Self::AlbumToAssetBackfillV1,
            Self::MemoryV1,
            Self::MemoryV2,
            Self::MemoryDeleteV1,
            Self::MemoryToAssetV1,
            Self::MemoryToAssetV2,
            Self::MemoryToAssetDeleteV1,
            Self::StackV1,
            Self::StackDeleteV1,
            Self::PersonV1,
            Self::PersonDeleteV1,
            Self::AssetFaceV1,
            Self::AssetFaceV2,
            Self::AssetFaceV3,
            Self::AssetFaceDeleteV1,
            Self::UserMetadataV1,
            Self::UserMetadataDeleteV1,
            Self::SyncAckV1,
            Self::SyncResetV1,
            Self::SyncCompleteV1,
        ]
    }
}
impl std::fmt::Display for SyncEntityType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}
impl std::str::FromStr for SyncEntityType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> { Self::from_str_opt(s).ok_or_else(|| format!("invalid SyncEntityType: {s}")) }
}

/// Exact 31 upstream Immich v3.4.2 Sync v2 request types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum SyncRequestType {
    #[serde(rename = "AlbumsV1")]
    AlbumsV1,
    #[serde(rename = "AlbumsV2")]
    AlbumsV2,
    #[serde(rename = "AlbumUsersV1")]
    AlbumUsersV1,
    #[serde(rename = "AlbumToAssetsV1")]
    AlbumToAssetsV1,
    #[serde(rename = "AlbumAssetsV1")]
    AlbumAssetsV1,
    #[serde(rename = "AlbumAssetsV2")]
    AlbumAssetsV2,
    #[serde(rename = "AlbumAssetExifsV1")]
    AlbumAssetExifsV1,
    #[serde(rename = "AssetsV1")]
    AssetsV1,
    #[serde(rename = "AssetsV2")]
    AssetsV2,
    #[serde(rename = "AssetExifsV1")]
    AssetExifsV1,
    #[serde(rename = "AssetEditsV1")]
    AssetEditsV1,
    #[serde(rename = "AssetMetadataV1")]
    AssetMetadataV1,
    #[serde(rename = "AssetOcrV1")]
    AssetOcrV1,
    #[serde(rename = "AuthUsersV1")]
    AuthUsersV1,
    #[serde(rename = "AuthUsersV2")]
    AuthUsersV2,
    #[serde(rename = "MemoriesV1")]
    MemoriesV1,
    #[serde(rename = "MemoriesV2")]
    MemoriesV2,
    #[serde(rename = "MemoryToAssetsV1")]
    MemoryToAssetsV1,
    #[serde(rename = "MemoryToAssetsV2")]
    MemoryToAssetsV2,
    #[serde(rename = "PartnersV1")]
    PartnersV1,
    #[serde(rename = "PartnerAssetsV1")]
    PartnerAssetsV1,
    #[serde(rename = "PartnerAssetsV2")]
    PartnerAssetsV2,
    #[serde(rename = "PartnerAssetExifsV1")]
    PartnerAssetExifsV1,
    #[serde(rename = "PartnerStacksV1")]
    PartnerStacksV1,
    #[serde(rename = "StacksV1")]
    StacksV1,
    #[serde(rename = "UsersV1")]
    UsersV1,
    #[serde(rename = "PeopleV1")]
    PeopleV1,
    #[serde(rename = "AssetFacesV1")]
    AssetFacesV1,
    #[serde(rename = "AssetFacesV2")]
    AssetFacesV2,
    #[serde(rename = "AssetFacesV3")]
    AssetFacesV3,
    #[serde(rename = "UserMetadataV1")]
    UserMetadataV1,
}
impl SyncRequestType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AlbumsV1 => "AlbumsV1",
            Self::AlbumsV2 => "AlbumsV2",
            Self::AlbumUsersV1 => "AlbumUsersV1",
            Self::AlbumToAssetsV1 => "AlbumToAssetsV1",
            Self::AlbumAssetsV1 => "AlbumAssetsV1",
            Self::AlbumAssetsV2 => "AlbumAssetsV2",
            Self::AlbumAssetExifsV1 => "AlbumAssetExifsV1",
            Self::AssetsV1 => "AssetsV1",
            Self::AssetsV2 => "AssetsV2",
            Self::AssetExifsV1 => "AssetExifsV1",
            Self::AssetEditsV1 => "AssetEditsV1",
            Self::AssetMetadataV1 => "AssetMetadataV1",
            Self::AssetOcrV1 => "AssetOcrV1",
            Self::AuthUsersV1 => "AuthUsersV1",
            Self::AuthUsersV2 => "AuthUsersV2",
            Self::MemoriesV1 => "MemoriesV1",
            Self::MemoriesV2 => "MemoriesV2",
            Self::MemoryToAssetsV1 => "MemoryToAssetsV1",
            Self::MemoryToAssetsV2 => "MemoryToAssetsV2",
            Self::PartnersV1 => "PartnersV1",
            Self::PartnerAssetsV1 => "PartnerAssetsV1",
            Self::PartnerAssetsV2 => "PartnerAssetsV2",
            Self::PartnerAssetExifsV1 => "PartnerAssetExifsV1",
            Self::PartnerStacksV1 => "PartnerStacksV1",
            Self::StacksV1 => "StacksV1",
            Self::UsersV1 => "UsersV1",
            Self::PeopleV1 => "PeopleV1",
            Self::AssetFacesV1 => "AssetFacesV1",
            Self::AssetFacesV2 => "AssetFacesV2",
            Self::AssetFacesV3 => "AssetFacesV3",
            Self::UserMetadataV1 => "UserMetadataV1",
        }
    }
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "AlbumsV1" => Some(Self::AlbumsV1),
            "AlbumsV2" => Some(Self::AlbumsV2),
            "AlbumUsersV1" => Some(Self::AlbumUsersV1),
            "AlbumToAssetsV1" => Some(Self::AlbumToAssetsV1),
            "AlbumAssetsV1" => Some(Self::AlbumAssetsV1),
            "AlbumAssetsV2" => Some(Self::AlbumAssetsV2),
            "AlbumAssetExifsV1" => Some(Self::AlbumAssetExifsV1),
            "AssetsV1" => Some(Self::AssetsV1),
            "AssetsV2" => Some(Self::AssetsV2),
            "AssetExifsV1" => Some(Self::AssetExifsV1),
            "AssetEditsV1" => Some(Self::AssetEditsV1),
            "AssetMetadataV1" => Some(Self::AssetMetadataV1),
            "AssetOcrV1" => Some(Self::AssetOcrV1),
            "AuthUsersV1" => Some(Self::AuthUsersV1),
            "AuthUsersV2" => Some(Self::AuthUsersV2),
            "MemoriesV1" => Some(Self::MemoriesV1),
            "MemoriesV2" => Some(Self::MemoriesV2),
            "MemoryToAssetsV1" => Some(Self::MemoryToAssetsV1),
            "MemoryToAssetsV2" => Some(Self::MemoryToAssetsV2),
            "PartnersV1" => Some(Self::PartnersV1),
            "PartnerAssetsV1" => Some(Self::PartnerAssetsV1),
            "PartnerAssetsV2" => Some(Self::PartnerAssetsV2),
            "PartnerAssetExifsV1" => Some(Self::PartnerAssetExifsV1),
            "PartnerStacksV1" => Some(Self::PartnerStacksV1),
            "StacksV1" => Some(Self::StacksV1),
            "UsersV1" => Some(Self::UsersV1),
            "PeopleV1" => Some(Self::PeopleV1),
            "AssetFacesV1" => Some(Self::AssetFacesV1),
            "AssetFacesV2" => Some(Self::AssetFacesV2),
            "AssetFacesV3" => Some(Self::AssetFacesV3),
            "UserMetadataV1" => Some(Self::UserMetadataV1),
            _ => None,
        }
    }
    pub fn all() -> &'static [Self] {
        &[
            Self::AlbumsV1,
            Self::AlbumsV2,
            Self::AlbumUsersV1,
            Self::AlbumToAssetsV1,
            Self::AlbumAssetsV1,
            Self::AlbumAssetsV2,
            Self::AlbumAssetExifsV1,
            Self::AssetsV1,
            Self::AssetsV2,
            Self::AssetExifsV1,
            Self::AssetEditsV1,
            Self::AssetMetadataV1,
            Self::AssetOcrV1,
            Self::AuthUsersV1,
            Self::AuthUsersV2,
            Self::MemoriesV1,
            Self::MemoriesV2,
            Self::MemoryToAssetsV1,
            Self::MemoryToAssetsV2,
            Self::PartnersV1,
            Self::PartnerAssetsV1,
            Self::PartnerAssetsV2,
            Self::PartnerAssetExifsV1,
            Self::PartnerStacksV1,
            Self::StacksV1,
            Self::UsersV1,
            Self::PeopleV1,
            Self::AssetFacesV1,
            Self::AssetFacesV2,
            Self::AssetFacesV3,
            Self::UserMetadataV1,
        ]
    }
}
impl std::fmt::Display for SyncRequestType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str(self.as_str()) }
}
impl std::str::FromStr for SyncRequestType {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> { Self::from_str_opt(s).ok_or_else(|| format!("invalid SyncRequestType: {s}")) }
}
