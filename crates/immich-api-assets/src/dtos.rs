use chrono::{DateTime, Utc};
use immich_assets::{
    AssetFileDto, AssetMetadataDto, AssetMetadataUpsertItem, AssetStatisticsDto,
    AssetStatisticsFilter, AutoStackRuleDto, AutoStackRunResult, BulkUpdateAssetsDto,
    BulkUploadAction, BulkUploadCheckItem, BulkUploadCheckResult, BulkUploadReason, CopyAssetDto,
    PrimarySelectionStrategy, StackResponseDto, TimeBucketColumnarDto, TimeBucketDto,
    TimeBucketQuery, TimeBucketsQuery, UpdateAssetDto, UpsertAutoStackRuleDto,
};
use immich_core::dtos::AssetResponseDto;
use immich_core::{
    AlbumId, AssetFileType, AssetId, AssetOrder, AssetType, AssetVisibility, PersonGroupId,
    SharedLinkId, StackId, TagId, UploadSessionId, UserId,
};
use immich_media::edit::{EditOperation, MirrorAxis};
use immich_storage::{
    ArchiveChunkPlan, ArchiveInfo, CompleteUploadResult, UploadProtocol, UploadSessionInfo,
    UploadSessionStatus,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

// ---------- Assets ----------

/// Multipart upload schema for OpenAPI documentation (`POST /assets`).
#[derive(Debug, ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct AssetMediaUploadSchema {
    #[schema(value_type = String, format = Binary)]
    pub asset_data: Vec<u8>,
    pub device_asset_id: Option<String>,
    pub device_id: Option<String>,
    pub file_created_at: Option<DateTime<Utc>>,
    pub file_modified_at: Option<DateTime<Utc>>,
    pub is_favorite: Option<bool>,
    pub duration: Option<String>,
    pub live_photo_video_id: Option<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkUploadCheckItemDto {
    pub id: String,
    pub checksum: String,
}

impl From<BulkUploadCheckItemDto> for BulkUploadCheckItem {
    fn from(v: BulkUploadCheckItemDto) -> Self {
        Self {
            id: v.id,
            checksum: v.checksum,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetBulkUploadCheckDto {
    pub assets: Vec<BulkUploadCheckItemDto>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum BulkUploadActionDto {
    Accept,
    Reject,
}

impl From<BulkUploadAction> for BulkUploadActionDto {
    fn from(v: BulkUploadAction) -> Self {
        match v {
            BulkUploadAction::Accept => Self::Accept,
            BulkUploadAction::Reject => Self::Reject,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BulkUploadReasonDto {
    Duplicate,
    UnsupportedFormat,
}

impl From<BulkUploadReason> for BulkUploadReasonDto {
    fn from(v: BulkUploadReason) -> Self {
        match v {
            BulkUploadReason::Duplicate => Self::Duplicate,
            BulkUploadReason::UnsupportedFormat => Self::UnsupportedFormat,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkUploadCheckResultDto {
    pub id: String,
    pub action: BulkUploadActionDto,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<BulkUploadReasonDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_id: Option<AssetId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_trashed: Option<bool>,
}

impl From<BulkUploadCheckResult> for BulkUploadCheckResultDto {
    fn from(v: BulkUploadCheckResult) -> Self {
        Self {
            id: v.id,
            action: v.action.into(),
            reason: v.reason.map(Into::into),
            asset_id: v.asset_id,
            is_trashed: v.is_trashed,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetBulkUploadCheckResponseDto {
    pub results: Vec<BulkUploadCheckResultDto>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "kebab-case")]
pub enum AssetJobNameDto {
    RegenerateThumbnail,
    RefreshMetadata,
    RefreshFaces,
    TranscodeVideo,
    Ocr,
    SmartSearch,
    VlmCaption,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetJobsDto {
    pub asset_ids: Vec<AssetId>,
    pub name: AssetJobNameDto,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct AssetStatisticsQuery {
    pub is_favorite: Option<bool>,
    pub is_trashed: Option<bool>,
    pub visibility: Option<AssetVisibility>,
}

impl From<AssetStatisticsQuery> for AssetStatisticsFilter {
    fn from(v: AssetStatisticsQuery) -> Self {
        Self {
            is_favorite: v.is_favorite,
            is_trashed: v.is_trashed,
            visibility: v.visibility,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetStatisticsResponseDto {
    pub images: i64,
    pub videos: i64,
    pub total: i64,
}

impl From<AssetStatisticsDto> for AssetStatisticsResponseDto {
    fn from(v: AssetStatisticsDto) -> Self {
        Self {
            images: v.images,
            videos: v.videos,
            total: v.total,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAssetRequestDto {
    pub is_favorite: Option<bool>,
    pub visibility: Option<AssetVisibility>,
    pub description: Option<String>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub rating: Option<i16>,
    pub is_offline: Option<bool>,
    #[serde(default)]
    pub live_photo_video_id: Option<Option<AssetId>>,
}

impl From<UpdateAssetRequestDto> for UpdateAssetDto {
    fn from(v: UpdateAssetRequestDto) -> Self {
        Self {
            is_favorite: v.is_favorite,
            visibility: v.visibility,
            description: v.description,
            date_time_original: v.date_time_original,
            latitude: v.latitude,
            longitude: v.longitude,
            rating: v.rating,
            is_offline: v.is_offline,
            live_photo_video_id: v.live_photo_video_id,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkUpdateAssetsRequestDto {
    pub ids: Vec<AssetId>,
    pub is_favorite: Option<bool>,
    pub visibility: Option<AssetVisibility>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub rating: Option<i16>,
    pub time_zone: Option<String>,
}

impl From<BulkUpdateAssetsRequestDto> for BulkUpdateAssetsDto {
    fn from(v: BulkUpdateAssetsRequestDto) -> Self {
        Self {
            ids: v.ids,
            is_favorite: v.is_favorite,
            visibility: v.visibility,
            date_time_original: v.date_time_original,
            latitude: v.latitude,
            longitude: v.longitude,
            rating: v.rating,
            time_zone: v.time_zone,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetBulkDeleteDto {
    pub ids: Vec<AssetId>,
    pub force: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CopyAssetRequestDto {
    pub source_id: AssetId,
    pub target_id: AssetId,
    #[serde(default = "default_true")]
    pub albums: bool,
    #[serde(default = "default_true")]
    pub favorite: bool,
    #[serde(default = "default_true")]
    pub shared_links: bool,
    #[serde(default = "default_true")]
    pub stack: bool,
    #[serde(default = "default_true")]
    pub metadata: bool,
}

impl From<CopyAssetRequestDto> for CopyAssetDto {
    fn from(v: CopyAssetRequestDto) -> Self {
        Self {
            source_id: v.source_id,
            target_id: v.target_id,
            albums: v.albums,
            favorite: v.favorite,
            shared_links: v.shared_links,
            stack: v.stack,
            metadata: v.metadata,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ThumbnailSizeQuery {
    #[default]
    Thumbnail,
    Preview,
    Fullsize,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct ViewAssetQuery {
    pub size: Option<ThumbnailSizeQuery>,
    pub edited: Option<bool>,
}

// ---------- Asset Edits ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum MirrorAxisDto {
    Horizontal,
    Vertical,
}

impl From<MirrorAxisDto> for MirrorAxis {
    fn from(v: MirrorAxisDto) -> Self {
        match v {
            MirrorAxisDto::Horizontal => Self::Horizontal,
            MirrorAxisDto::Vertical => Self::Vertical,
        }
    }
}

impl From<MirrorAxis> for MirrorAxisDto {
    fn from(v: MirrorAxis) -> Self {
        match v {
            MirrorAxis::Horizontal => Self::Horizontal,
            MirrorAxis::Vertical => Self::Vertical,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "action", content = "parameters", rename_all = "lowercase")]
pub enum EditOperationDto {
    Crop {
        x: u32,
        y: u32,
        width: u32,
        height: u32,
    },
    Rotate {
        angle: f64,
    },
    Mirror {
        axis: MirrorAxisDto,
    },
    Adjust {
        brightness: f32,
        contrast: f32,
        saturation: f32,
    },
}

impl From<EditOperationDto> for EditOperation {
    fn from(v: EditOperationDto) -> Self {
        match v {
            EditOperationDto::Crop {
                x,
                y,
                width,
                height,
            } => Self::Crop {
                x,
                y,
                width,
                height,
            },
            EditOperationDto::Rotate { angle } => Self::Rotate { angle },
            EditOperationDto::Mirror { axis } => Self::Mirror { axis: axis.into() },
            EditOperationDto::Adjust {
                brightness,
                contrast,
                saturation,
            } => Self::Adjust {
                brightness,
                contrast,
                saturation,
            },
        }
    }
}

impl From<EditOperation> for EditOperationDto {
    fn from(v: EditOperation) -> Self {
        match v {
            EditOperation::Crop {
                x,
                y,
                width,
                height,
            } => Self::Crop {
                x,
                y,
                width,
                height,
            },
            EditOperation::Rotate { angle } => Self::Rotate { angle },
            EditOperation::Mirror { axis } => Self::Mirror { axis: axis.into() },
            EditOperation::Adjust {
                brightness,
                contrast,
                saturation,
            } => Self::Adjust {
                brightness,
                contrast,
                saturation,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetEditsDto {
    pub edits: Vec<EditOperationDto>,
}

// ---------- Asset Metadata & OCR ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataResponseDto {
    pub key: String,
    pub value: Value,
    pub updated_at: DateTime<Utc>,
}

impl From<AssetMetadataDto> for AssetMetadataResponseDto {
    fn from(v: AssetMetadataDto) -> Self {
        Self {
            key: v.key,
            value: v.value,
            updated_at: v.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataUpsertItemDto {
    pub key: String,
    pub value: Value,
}

impl From<AssetMetadataUpsertItemDto> for AssetMetadataUpsertItem {
    fn from(v: AssetMetadataUpsertItemDto) -> Self {
        Self {
            key: v.key,
            value: v.value,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataUpsertDto {
    pub items: Vec<AssetMetadataUpsertItemDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataBulkUpsertItemDto {
    pub asset_id: AssetId,
    pub key: String,
    pub value: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataBulkUpsertDto {
    pub items: Vec<AssetMetadataBulkUpsertItemDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataBulkResponseDto {
    pub asset_id: AssetId,
    pub key: String,
    pub value: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataBulkDeleteItemDto {
    pub asset_id: AssetId,
    pub key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataBulkDeleteDto {
    pub items: Vec<AssetMetadataBulkDeleteItemDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetOcrResponseDto {
    pub id: Uuid,
    pub asset_id: AssetId,
    pub x1: f32,
    pub y1: f32,
    pub x2: f32,
    pub y2: f32,
    pub x3: f32,
    pub y3: f32,
    pub x4: f32,
    pub y4: f32,
    pub box_score: f32,
    pub text_score: f32,
    pub text: String,
    pub language: Option<String>,
}

// ---------- Asset Files ----------

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct SearchAssetFilesQuery {
    pub asset_id: Option<AssetId>,
    #[serde(rename = "type")]
    pub file_type: Option<AssetFileType>,
    pub is_edited: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetFileResponseDto {
    pub id: Uuid,
    pub asset_id: AssetId,
    #[serde(rename = "type")]
    pub file_type: AssetFileType,
    pub path: String,
    pub is_edited: bool,
    pub is_progressive: bool,
    pub is_transparent: bool,
    pub file_size_in_bytes: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<AssetFileDto> for AssetFileResponseDto {
    fn from(v: AssetFileDto) -> Self {
        Self {
            id: v.id,
            asset_id: v.asset_id,
            file_type: v.file_type,
            path: v.path,
            is_edited: v.is_edited,
            is_progressive: v.is_progressive,
            is_transparent: v.is_transparent,
            file_size_in_bytes: v.file_size_in_bytes,
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

// ---------- Stacks & Auto-Stack ----------

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct SearchStacksQuery {
    pub primary_asset_id: Option<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StackCreateDto {
    pub asset_ids: Vec<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StackUpdateDto {
    pub primary_asset_id: AssetId,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkStackIdsDto {
    pub ids: Vec<StackId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StackResponseBodyDto {
    pub id: StackId,
    pub primary_asset_id: AssetId,
    pub auto_stacked: bool,
    pub stack_reason: Option<String>,
    pub assets: Vec<AssetResponseDto>,
}

impl From<StackResponseDto> for StackResponseBodyDto {
    fn from(v: StackResponseDto) -> Self {
        Self {
            id: v.id,
            primary_asset_id: v.primary_asset_id,
            auto_stacked: v.auto_stacked,
            stack_reason: v.stack_reason,
            assets: v.assets,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PrimarySelectionStrategyDto {
    BestQuality,
    EditedFirst,
    RawFirst,
    Earliest,
}

impl From<PrimarySelectionStrategyDto> for PrimarySelectionStrategy {
    fn from(v: PrimarySelectionStrategyDto) -> Self {
        match v {
            PrimarySelectionStrategyDto::BestQuality => Self::BestQuality,
            PrimarySelectionStrategyDto::EditedFirst => Self::EditedFirst,
            PrimarySelectionStrategyDto::RawFirst => Self::RawFirst,
            PrimarySelectionStrategyDto::Earliest => Self::Earliest,
        }
    }
}

impl From<PrimarySelectionStrategy> for PrimarySelectionStrategyDto {
    fn from(v: PrimarySelectionStrategy) -> Self {
        match v {
            PrimarySelectionStrategy::BestQuality => Self::BestQuality,
            PrimarySelectionStrategy::EditedFirst => Self::EditedFirst,
            PrimarySelectionStrategy::RawFirst => Self::RawFirst,
            PrimarySelectionStrategy::Earliest => Self::Earliest,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AutoStackRuleResponseDto {
    pub id: Uuid,
    pub owner_id: UserId,
    pub name: String,
    pub enabled: bool,
    pub burst_window_ms: i32,
    pub max_total_span_ms: i32,
    pub max_phash_distance: i16,
    pub min_clip_similarity: f32,
    pub stack_mobile_edits: bool,
    pub stack_raw_jpeg: bool,
    pub primary_selection: PrimarySelectionStrategyDto,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<AutoStackRuleDto> for AutoStackRuleResponseDto {
    fn from(v: AutoStackRuleDto) -> Self {
        Self {
            id: v.id,
            owner_id: v.owner_id,
            name: v.name,
            enabled: v.enabled,
            burst_window_ms: v.burst_window_ms,
            max_total_span_ms: v.max_total_span_ms,
            max_phash_distance: v.max_phash_distance,
            min_clip_similarity: v.min_clip_similarity,
            stack_mobile_edits: v.stack_mobile_edits,
            stack_raw_jpeg: v.stack_raw_jpeg,
            primary_selection: v.primary_selection.into(),
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpsertAutoStackRuleRequestDto {
    pub id: Option<Uuid>,
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_burst_window")]
    pub burst_window_ms: i32,
    #[serde(default = "default_max_span")]
    pub max_total_span_ms: i32,
    #[serde(default = "default_max_phash")]
    pub max_phash_distance: i16,
    #[serde(default = "default_min_clip")]
    pub min_clip_similarity: f32,
    #[serde(default = "default_true")]
    pub stack_mobile_edits: bool,
    #[serde(default = "default_true")]
    pub stack_raw_jpeg: bool,
    #[serde(default = "default_primary_selection")]
    pub primary_selection: PrimarySelectionStrategyDto,
}

impl From<UpsertAutoStackRuleRequestDto> for UpsertAutoStackRuleDto {
    fn from(v: UpsertAutoStackRuleRequestDto) -> Self {
        Self {
            id: v.id,
            name: v.name,
            enabled: v.enabled,
            burst_window_ms: v.burst_window_ms,
            max_total_span_ms: v.max_total_span_ms,
            max_phash_distance: v.max_phash_distance,
            min_clip_similarity: v.min_clip_similarity,
            stack_mobile_edits: v.stack_mobile_edits,
            stack_raw_jpeg: v.stack_raw_jpeg,
            primary_selection: v.primary_selection.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AutoStackRunResponseDto {
    pub stacks_created: usize,
    pub assets_stacked: usize,
    pub stack_ids: Vec<StackId>,
}

impl From<AutoStackRunResult> for AutoStackRunResponseDto {
    fn from(v: AutoStackRunResult) -> Self {
        Self {
            stacks_created: v.stacks_created,
            assets_stacked: v.assets_stacked,
            stack_ids: v.stack_ids,
        }
    }
}

// ---------- Trash ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkAssetIdsDto {
    pub ids: Vec<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TrashResponseDto {
    pub count: u64,
}

// ---------- Download ----------

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DownloadInfoDto {
    pub asset_ids: Option<Vec<AssetId>>,
    pub album_id: Option<AlbumId>,
    pub archive_size: Option<u64>,
    pub user_id: Option<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DownloadArchiveDto {
    pub asset_ids: Vec<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveChunkPlanDto {
    pub filename: String,
    pub total_size: u64,
    pub asset_ids: Vec<AssetId>,
}

impl From<ArchiveChunkPlan> for ArchiveChunkPlanDto {
    fn from(v: ArchiveChunkPlan) -> Self {
        Self {
            filename: v.filename,
            total_size: v.total_size,
            asset_ids: v.asset_ids,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DownloadInfoResponseDto {
    pub total_size: u64,
    pub archives: Vec<ArchiveChunkPlanDto>,
}

impl From<ArchiveInfo> for DownloadInfoResponseDto {
    fn from(v: ArchiveInfo) -> Self {
        Self {
            total_size: v.total_size,
            archives: v.archives.into_iter().map(Into::into).collect(),
        }
    }
}

// ---------- Timeline & Folder Views ----------

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketsQueryParams {
    pub album_id: Option<AlbumId>,
    pub person_id: Option<PersonGroupId>,
    pub tag_id: Option<TagId>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub is_trashed: Option<bool>,
    pub with_partners: Option<bool>,
    pub with_stacked: Option<bool>,
    pub order: Option<AssetOrder>,
    pub size: Option<String>,
}

impl From<TimeBucketsQueryParams> for TimeBucketsQuery {
    fn from(v: TimeBucketsQueryParams) -> Self {
        Self {
            album_id: v.album_id,
            person_id: v.person_id,
            tag_id: v.tag_id,
            visibility: v.visibility,
            is_favorite: v.is_favorite,
            is_trashed: v.is_trashed,
            with_partners: v.with_partners,
            with_stacked: v.with_stacked,
            order: v.order,
        }
    }
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketQueryParams {
    pub time_bucket: String,
    pub album_id: Option<AlbumId>,
    pub person_id: Option<PersonGroupId>,
    pub tag_id: Option<TagId>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub is_trashed: Option<bool>,
    pub with_partners: Option<bool>,
    pub with_stacked: Option<bool>,
    pub order: Option<AssetOrder>,
    pub size: Option<String>,
}

impl From<TimeBucketQueryParams> for TimeBucketQuery {
    fn from(v: TimeBucketQueryParams) -> Self {
        Self {
            time_bucket: v.time_bucket,
            filters: TimeBucketsQuery {
                album_id: v.album_id,
                person_id: v.person_id,
                tag_id: v.tag_id,
                visibility: v.visibility,
                is_favorite: v.is_favorite,
                is_trashed: v.is_trashed,
                with_partners: v.with_partners,
                with_stacked: v.with_stacked,
                order: v.order,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketResponseDto {
    pub time_bucket: String,
    pub count: i64,
}

impl From<TimeBucketDto> for TimeBucketResponseDto {
    fn from(v: TimeBucketDto) -> Self {
        Self {
            time_bucket: v.time_bucket,
            count: v.count,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketColumnarResponseDto {
    pub id: Vec<AssetId>,
    pub city: Vec<Option<String>>,
    pub country: Vec<Option<String>>,
    pub duration: Vec<Option<String>>,
    pub file_created_at: Vec<DateTime<Utc>>,
    pub is_favorite: Vec<bool>,
    pub is_image: Vec<bool>,
    pub is_trashed: Vec<bool>,
    pub live_photo_video_id: Vec<Option<AssetId>>,
    pub local_offset_hours: Vec<i32>,
    pub owner_id: Vec<UserId>,
    pub projection_type: Vec<Option<String>>,
    pub ratio: Vec<f64>,
    pub stack: Vec<Option<Vec<AssetId>>>,
    pub thumbhash: Vec<Option<String>>,
    pub visibility: Vec<AssetVisibility>,
}

impl From<TimeBucketColumnarDto> for TimeBucketColumnarResponseDto {
    fn from(v: TimeBucketColumnarDto) -> Self {
        Self {
            id: v.id,
            city: v.city,
            country: v.country,
            duration: v.duration,
            file_created_at: v.file_created_at,
            is_favorite: v.is_favorite,
            is_image: v.is_image,
            is_trashed: v.is_trashed,
            live_photo_video_id: v.live_photo_video_id,
            local_offset_hours: v.local_offset_hours,
            owner_id: v.owner_id,
            projection_type: v.projection_type,
            ratio: v.ratio,
            stack: v.stack,
            thumbhash: v.thumbhash,
            visibility: v.visibility,
        }
    }
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct FolderViewQuery {
    pub path: String,
}

// ---------- Resumable Chunked Uploads (IETF RUFH + TUS 1.0) ----------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum UploadProtocolDto {
    Rufh,
    Tus,
}

impl From<UploadProtocolDto> for UploadProtocol {
    fn from(v: UploadProtocolDto) -> Self {
        match v {
            UploadProtocolDto::Rufh => Self::Rufh,
            UploadProtocolDto::Tus => Self::Tus,
        }
    }
}

impl From<UploadProtocol> for UploadProtocolDto {
    fn from(v: UploadProtocol) -> Self {
        match v {
            UploadProtocol::Rufh => Self::Rufh,
            UploadProtocol::Tus => Self::Tus,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum UploadSessionStatusDto {
    Open,
    Completing,
    Completed,
    Aborted,
    Expired,
}

impl From<UploadSessionStatus> for UploadSessionStatusDto {
    fn from(v: UploadSessionStatus) -> Self {
        match v {
            UploadSessionStatus::Open => Self::Open,
            UploadSessionStatus::Completing => Self::Completing,
            UploadSessionStatus::Completed => Self::Completed,
            UploadSessionStatus::Aborted => Self::Aborted,
            UploadSessionStatus::Expired => Self::Expired,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct InitiateUploadBodyDto {
    pub original_file_name: String,
    pub mime_type: Option<String>,
    pub upload_length: Option<i64>,
    pub protocol: Option<UploadProtocolDto>,
    pub expected_repr_digest: Option<String>,
    pub asset_type: Option<AssetType>,
    pub device_asset_id: Option<String>,
    pub device_id: Option<String>,
    pub file_created_at: Option<DateTime<Utc>>,
    pub file_modified_at: Option<DateTime<Utc>>,
    pub is_favorite: Option<bool>,
    pub duration_ms: Option<i32>,
    pub metadata_json: Option<Value>,
    pub ttl_seconds: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UploadSessionResponseDto {
    pub session_id: UploadSessionId,
    pub asset_id: AssetId,
    pub user_id: UserId,
    pub shared_link_id: Option<SharedLinkId>,
    pub protocol: UploadProtocolDto,
    pub original_file_name: String,
    pub mime_type: Option<String>,
    pub upload_length: i64,
    pub upload_offset: i64,
    pub reserved_quota_bytes: i64,
    pub storage_key: String,
    pub status: UploadSessionStatusDto,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<UploadSessionInfo> for UploadSessionResponseDto {
    fn from(v: UploadSessionInfo) -> Self {
        Self {
            session_id: v.session_id,
            asset_id: v.asset_id,
            user_id: v.user_id,
            shared_link_id: v.shared_link_id,
            protocol: v.protocol.into(),
            original_file_name: v.original_file_name,
            mime_type: v.mime_type,
            upload_length: v.upload_length,
            upload_offset: v.upload_offset,
            reserved_quota_bytes: v.reserved_quota_bytes,
            storage_key: v.storage_key,
            status: v.status.into(),
            expires_at: v.expires_at,
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CompleteUploadResponseDto {
    pub session_id: UploadSessionId,
    pub asset_id: AssetId,
    pub duplicate: bool,
    pub status: String,
    pub file_size_in_bytes: i64,
    pub checksum_sha1_hex: String,
    pub checksum_sha256_hex: String,
    pub repr_digest: String,
}

impl From<CompleteUploadResult> for CompleteUploadResponseDto {
    fn from(v: CompleteUploadResult) -> Self {
        Self {
            session_id: v.session_id,
            asset_id: v.asset_id,
            duplicate: v.duplicate,
            status: v.status,
            file_size_in_bytes: v.file_size_in_bytes,
            checksum_sha1_hex: v.checksum_sha1_hex,
            checksum_sha256_hex: v.checksum_sha256_hex,
            repr_digest: v.repr_digest,
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_burst_window() -> i32 {
    3000
}
fn default_max_span() -> i32 {
    15000
}
fn default_max_phash() -> i16 {
    10
}
fn default_min_clip() -> f32 {
    0.92
}
fn default_primary_selection() -> PrimarySelectionStrategyDto {
    PrimarySelectionStrategyDto::BestQuality
}
