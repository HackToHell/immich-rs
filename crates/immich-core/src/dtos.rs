use crate::domain_enums::{
    AlbumUserRole, AssetOrder, AssetStatus, AssetType, AssetVisibility, EvaluationMode, GrantRole, MemoryType,
    SharedLinkType, UserAvatarColor, UserGroupRole, UserStatus,
};
use crate::ids::{
    AlbumId, AssetId, ClusterGroupId, EmbeddingSpaceId, GrantId, LibraryId, MemoryId, PersonGroupId,
    SharedLinkId, SmartAlbumId, StackId, TagId, UserGroupId, UserId,
};
use crate::search::{SearchFilter, SearchOrder};
use chrono::{DateTime, NaiveDate, Utc};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserResponseDto {
    pub id: UserId,
    pub email: String,
    pub name: String,
    pub profile_image_path: String,
    pub avatar_color: Option<UserAvatarColor>,
    pub profile_changed_at: DateTime<Utc>,
    pub is_admin: bool,
    pub should_change_password: bool,
    pub status: UserStatus,
    pub storage_label: Option<String>,
    pub quota_size_in_bytes: Option<i64>,
    pub quota_usage_in_bytes: i64,
    pub cluster_group_id: ClusterGroupId,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub deleted_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetExifDto {
    pub make: Option<String>,
    pub model: Option<String>,
    pub lens_model: Option<String>,
    pub exif_image_width: Option<i32>,
    pub exif_image_height: Option<i32>,
    pub file_size_in_byte: Option<i64>,
    pub orientation: Option<String>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub modify_date: Option<DateTime<Utc>>,
    pub f_number: Option<f64>,
    pub focal_length: Option<f64>,
    pub iso: Option<i32>,
    pub exposure_time: Option<String>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
    pub description: String,
    pub rating: Option<i16>,
    pub time_zone: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AssetResponseDto {
    pub id: AssetId,
    pub owner_id: UserId,
    pub library_id: Option<LibraryId>,
    pub stack_id: Option<StackId>,
    pub duplicate_id: Option<Uuid>,
    pub live_photo_video_id: Option<AssetId>,
    #[serde(rename = "type")]
    pub asset_type: AssetType,
    pub status: AssetStatus,
    pub visibility: AssetVisibility,
    pub original_path: String,
    pub original_file_name: String,
    pub device_asset_id: String,
    pub device_id: String,
    pub checksum: String,
    pub is_favorite: bool,
    pub is_offline: bool,
    pub is_trashed: bool,
    pub is_edited: bool,
    pub thumbhash: Option<String>,
    pub duration: String,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub file_created_at: DateTime<Utc>,
    pub file_modified_at: DateTime<Utc>,
    pub local_date_time: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exif_info: Option<AssetExifDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlbumUserResponseDto {
    pub user: UserResponseDto,
    pub role: AlbumUserRole,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlbumResponseDto {
    pub id: AlbumId,
    pub owner_id: UserId,
    pub album_name: String,
    pub description: String,
    pub album_thumbnail_asset_id: Option<AssetId>,
    pub is_activity_enabled: bool,
    pub order: AssetOrder,
    pub asset_count: i64,
    pub shared: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SmartAlbumResponseDto {
    pub id: SmartAlbumId,
    pub owner_id: UserId,
    pub name: String,
    pub description: String,
    pub filter_schema_version: i16,
    pub filter_ast: SearchFilter,
    pub semantic_query: Option<String>,
    pub semantic_space_id: Option<EmbeddingSpaceId>,
    pub semantic_threshold: Option<f32>,
    pub order: SearchOrder,
    pub max_assets: Option<i32>,
    pub evaluation_mode: EvaluationMode,
    pub include_partner_assets: bool,
    pub album_thumbnail_asset_id: Option<AssetId>,
    pub asset_count: i64,
    pub last_evaluated_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupMemberDto {
    pub user_id: UserId,
    pub role: UserGroupRole,
    pub joined_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupResponseDto {
    pub id: UserGroupId,
    pub name: String,
    pub description: String,
    pub avatar_color: Option<UserAvatarColor>,
    pub owner_id: UserId,
    pub member_count: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GrantResponseDto {
    pub id: GrantId,
    pub resource_type: String,
    pub resource_id: Uuid,
    pub grantee_user_id: Option<UserId>,
    pub grantee_group_id: Option<UserGroupId>,
    pub role: GrantRole,
    pub can_download: bool,
    pub can_upload: bool,
    pub can_comment: bool,
    pub can_see_exif: bool,
    pub can_see_people: bool,
    pub granted_by_id: UserId,
    pub expires_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PersonResponseDto {
    pub id: PersonGroupId,
    pub name: String,
    pub birth_date: Option<NaiveDate>,
    pub thumbnail_path: String,
    pub is_hidden: bool,
    pub is_favorite: bool,
    pub color: Option<String>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemoryResponseDto {
    pub id: MemoryId,
    pub owner_id: UserId,
    #[serde(rename = "type")]
    pub memory_type: MemoryType,
    pub data: serde_json::Value,
    pub is_saved: bool,
    pub memory_at: DateTime<Utc>,
    pub seen_at: Option<DateTime<Utc>>,
    pub show_at: Option<DateTime<Utc>>,
    pub hide_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub assets: Vec<AssetResponseDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SharedLinkResponseDto {
    pub id: SharedLinkId,
    pub user_id: UserId,
    pub key: String,
    pub slug: Option<String>,
    #[serde(rename = "type")]
    pub link_type: SharedLinkType,
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub description: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub allow_upload: bool,
    pub allow_download: bool,
    pub show_exif: bool,
    pub show_people: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TagResponseDto {
    pub id: TagId,
    pub name: String,
    pub value: String,
    pub color: Option<String>,
    pub parent_id: Option<TagId>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchAssetSectionDto {
    pub total: i64,
    pub count: usize,
    pub items: Vec<AssetResponseDto>,
    pub next_page: Option<String>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchResponseDto {
    pub assets: SearchAssetSectionDto,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncAckDto {
    #[serde(rename = "type")]
    pub entity_type: String,
    pub ack: String,
}

pub fn format_duration_ms(ms: Option<i32>) -> String {
    let total_ms = ms.unwrap_or(0).max(0) as u64;
    let total_secs = total_ms / 1000;
    let rem_ms = total_ms % 1000;
    let hours = total_secs / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;
    format!("{hours:02}:{mins:02}:{secs:02}.{rem_ms:03}")
}
