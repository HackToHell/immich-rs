use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "UPPERCASE")]
pub enum AssetType {
    Image,
    Video,
    Audio,
    Other,
}

impl AssetType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Image => "IMAGE",
            Self::Video => "VIDEO",
            Self::Audio => "AUDIO",
            Self::Other => "OTHER",
        }
    }
    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "IMAGE" => Some(Self::Image),
            "VIDEO" => Some(Self::Video),
            "AUDIO" => Some(Self::Audio),
            "OTHER" => Some(Self::Other),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum AssetStatus {
    Partial,
    Active,
    Trashed,
    Deleted,
}

impl AssetStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Partial => "partial",
            Self::Active => "active",
            Self::Trashed => "trashed",
            Self::Deleted => "deleted",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum AssetVisibility {
    Archive,
    Timeline,
    Hidden,
    Locked,
}

impl AssetVisibility {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Archive => "archive",
            Self::Timeline => "timeline",
            Self::Hidden => "hidden",
            Self::Locked => "locked",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AssetFileType {
    Fullsize,
    Preview,
    Thumbnail,
    Sidecar,
    EncodedVideo,
}

impl AssetFileType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Fullsize => "fullsize",
            Self::Preview => "preview",
            Self::Thumbnail => "thumbnail",
            Self::Sidecar => "sidecar",
            Self::EncodedVideo => "encoded_video",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum AlbumUserRole {
    Owner,
    Editor,
    Viewer,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum GrantRole {
    Editor,
    Contributor,
    Viewer,
}

impl GrantRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Editor => "editor",
            Self::Contributor => "contributor",
            Self::Viewer => "viewer",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum UserGroupRole {
    Member,
    Admin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum AssetOrder {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum SearchOrderField {
    #[serde(rename = "fileCreatedAt")]
    FileCreatedAt,
    #[serde(rename = "localDateTime")]
    LocalDateTime,
    #[serde(rename = "fileSizeInBytes")]
    FileSizeInBytes,
    #[serde(rename = "rating")]
    Rating,
}

/// Legacy v3.4.2 MemoryType (ONLY values accepted by existing clients).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LegacyMemoryType {
    OnThisDay,
    Birthday,
}

/// Full 2027 MemoryType (v2027 endpoints only; legacy routes filter to LegacyMemoryType).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum MemoryType {
    OnThisDay,
    Birthday,
    Trip,
    Event,
    PeopleTogether,
    SeasonRecap,
    YearInReview,
    Custom,
}

impl MemoryType {
    pub fn is_legacy(&self) -> bool {
        matches!(self, Self::OnThisDay | Self::Birthday)
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OnThisDay => "on_this_day",
            Self::Birthday => "birthday",
            Self::Trip => "trip",
            Self::Event => "event",
            Self::PeopleTogether => "people_together",
            Self::SeasonRecap => "season_recap",
            Self::YearInReview => "year_in_review",
            Self::Custom => "custom",
        }
    }
}

/// Legacy v3.4.2 SharedLinkType.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "UPPERCASE")]
pub enum LegacySharedLinkType {
    Album,
    Individual,
}

/// Full 2027 SharedLinkType.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedLinkType {
    Album,
    Individual,
    SmartAlbum,
    Memory,
}

impl SharedLinkType {
    pub fn is_legacy(&self) -> bool {
        matches!(self, Self::Album | Self::Individual)
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Album => "ALBUM",
            Self::Individual => "INDIVIDUAL",
            Self::SmartAlbum => "SMART_ALBUM",
            Self::Memory => "MEMORY",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum SharingDirection {
    #[serde(rename = "shared-by")]
    SharedBy,
    #[serde(rename = "shared-with")]
    SharedWith,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum SourceType {
    #[serde(rename = "machine-learning")]
    MachineLearning,
    #[serde(rename = "exif")]
    Exif,
    #[serde(rename = "manual")]
    Manual,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum UserStatus {
    Active,
    Removing,
    Deleted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum UserAvatarColor {
    Primary,
    Pink,
    Red,
    Yellow,
    Blue,
    Green,
    Purple,
    Orange,
    Gray,
    Amber,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum PersonUpdateStrategy {
    SelfOnly,
    Everyone,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum IntegrityReportType {
    UntrackedFile,
    MissingFile,
    ChecksumMismatch,
}

impl IntegrityReportType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::UntrackedFile => "untracked_file",
            Self::MissingFile => "missing_file",
            Self::ChecksumMismatch => "checksum_mismatch",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum NotificationLevel {
    Success,
    Error,
    Warning,
    Info,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
pub enum NotificationType {
    JobFailed,
    BackupFailed,
    SystemMessage,
    AlbumInvite,
    AlbumUpdate,
    ClusterGroupRequest,
    Custom,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum VideoCodec {
    H264,
    Hevc,
    Vp9,
    Av1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AudioCodec {
    Mp3,
    Aac,
    Opus,
    PcmS16le,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum TranscodePolicy {
    All,
    Optimal,
    Bitrate,
    Required,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum TranscodeHwAccel {
    Nvenc,
    Qsv,
    Vaapi,
    Rkmpp,
    Videotoolbox,
    Disabled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum EditAction {
    Crop,
    Rotate,
    Mirror,
    Adjust,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum WorkflowResult {
    Completed,
    Halted,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResourceKind {
    Album,
    SmartAlbum,
    Memory,
    Library,
    PersonGroup,
    Asset,
    PartnerCollection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationMode {
    Live,
    Materialized,
}
