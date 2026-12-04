use chrono::{DateTime, NaiveDate, Utc};
use immich_core::{
    ApiKeyId, ClusterGroupId, PasskeyId, Permission, ResourceKind, SessionId, UserAvatarColor,
    UserGroupId, UserGroupResponseDto, UserGroupRole, UserId, UserResponseDto, UserStatus,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use utoipa::ToSchema;
use uuid::Uuid;

pub fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

pub fn avatar_color_str(c: UserAvatarColor) -> &'static str {
    match c {
        UserAvatarColor::Primary => "primary",
        UserAvatarColor::Pink => "pink",
        UserAvatarColor::Red => "red",
        UserAvatarColor::Yellow => "yellow",
        UserAvatarColor::Blue => "blue",
        UserAvatarColor::Green => "green",
        UserAvatarColor::Purple => "purple",
        UserAvatarColor::Orange => "orange",
        UserAvatarColor::Gray => "gray",
        UserAvatarColor::Amber => "amber",
    }
}

pub fn parse_avatar_color(s: Option<&str>) -> Option<UserAvatarColor> {
    match s? {
        "primary" => Some(UserAvatarColor::Primary),
        "pink" => Some(UserAvatarColor::Pink),
        "red" => Some(UserAvatarColor::Red),
        "yellow" => Some(UserAvatarColor::Yellow),
        "blue" => Some(UserAvatarColor::Blue),
        "green" => Some(UserAvatarColor::Green),
        "purple" => Some(UserAvatarColor::Purple),
        "orange" => Some(UserAvatarColor::Orange),
        "gray" => Some(UserAvatarColor::Gray),
        "amber" => Some(UserAvatarColor::Amber),
        _ => None,
    }
}

pub fn parse_user_status(s: &str) -> UserStatus {
    match s {
        "removing" => UserStatus::Removing,
        "deleted" => UserStatus::Deleted,
        _ => UserStatus::Active,
    }
}

pub const USER_SELECT_COLS: &str = "id, email, name, profile_image_path, avatar_color, profile_changed_at, is_admin, should_change_password, status, storage_label, quota_size_in_bytes, quota_usage_in_bytes, cluster_group_id, created_at, updated_at, deleted_at";

pub fn user_dto_from_row(row: &sqlx::postgres::PgRow) -> UserResponseDto {
    let color: Option<String> = row.get("avatar_color");
    let status: String = row.get("status");
    UserResponseDto {
        id: UserId::from_uuid(row.get("id")),
        email: row.get("email"),
        name: row.get("name"),
        profile_image_path: row.get("profile_image_path"),
        avatar_color: parse_avatar_color(color.as_deref()),
        profile_changed_at: row.get("profile_changed_at"),
        is_admin: row.get("is_admin"),
        should_change_password: row.get("should_change_password"),
        status: parse_user_status(&status),
        storage_label: row.get("storage_label"),
        quota_size_in_bytes: row.get("quota_size_in_bytes"),
        quota_usage_in_bytes: row.get("quota_usage_in_bytes"),
        cluster_group_id: ClusterGroupId::from_uuid(row.get("cluster_group_id")),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        deleted_at: row.get("deleted_at"),
    }
}

// ---------- Authentication ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthStatusResponseDto {
    pub is_onboarded: bool,
    pub password_login: bool,
    pub pin_code: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AdminSignUpDto {
    pub email: String,
    pub password: String,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoginCredentialDto {
    pub email: String,
    pub password: String,
    #[serde(default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub device_os: Option<String>,
    #[serde(default)]
    pub app_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LoginResponseDto {
    pub access_token: String,
    pub user_id: UserId,
    pub user_email: String,
    pub name: String,
    pub profile_image_path: String,
    pub is_admin: bool,
    pub should_change_password: bool,
    pub is_onboarded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LogoutResponseDto {
    pub successful: bool,
    pub redirect_uri: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ValidateAccessTokenResponseDto {
    pub auth_status: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ChangePasswordDto {
    pub password: String,
    pub new_password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PinCodeSetupDto {
    pub pin_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PinCodeChangeDto {
    pub password: String,
    #[serde(alias = "pinCode")]
    pub new_pin_code: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PinCodeResetDto {
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUnlockDto {
    pub pin_code: String,
    #[serde(default)]
    pub duration: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateAuthCodeDto {
    pub code_challenge: String,
    #[serde(default)]
    pub code_challenge_method: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthCodeResponseDto {
    pub code: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthCodeExchangeDto {
    pub code: String,
    pub code_verifier: String,
    #[serde(default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub device_os: Option<String>,
    #[serde(default)]
    pub app_version: Option<String>,
}

// ---------- OAuth / OIDC ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OAuthConfigDto {
    pub redirect_uri: String,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub code_challenge: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OAuthAuthorizeResponseDto {
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OAuthCallbackDto {
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OAuthBackchannelLogoutDto {
    #[serde(alias = "logout_token")]
    pub logout_token: String,
}

// ---------- Passkeys ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PasskeyAuthStartDto {
    #[serde(default)]
    pub email: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PasskeyUpdateDto {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PasskeyResponseDto {
    pub id: PasskeyId,
    pub name: Option<String>,
    pub credential_id: String,
    pub transports: Vec<String>,
    pub backed_up: bool,
    pub device_type: String,
    pub used_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

// ---------- Sessions ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionResponseDto {
    pub id: SessionId,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub current: bool,
    pub device_type: String,
    pub device_os: String,
    pub app_version: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub is_pending_sync_reset: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionCreateDto {
    #[serde(default)]
    pub device_type: Option<String>,
    #[serde(default)]
    pub device_os: Option<String>,
    #[serde(default)]
    pub duration: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionCreateResponseDto {
    #[serde(flatten)]
    pub session: SessionResponseDto,
    pub token: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionUpdateDto {
    #[serde(default)]
    pub is_pending_sync_reset: Option<bool>,
}

// ---------- API Keys ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyResponseDto {
    pub id: ApiKeyId,
    pub name: String,
    pub permissions: Vec<Permission>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyCreateDto {
    #[serde(default)]
    pub name: Option<String>,
    pub permissions: Vec<Permission>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyUpdateDto {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub permissions: Option<Vec<Permission>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ApiKeyCreateResponseDto {
    pub secret: String,
    pub api_key: ApiKeyResponseDto,
}

// ---------- Users & Admin Users ----------

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserSearchQuery {
    #[serde(default)]
    pub with_deleted: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserUpdateMeDto {
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<UserAvatarColor>)]
    pub avatar_color: Option<Option<UserAvatarColor>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateProfileImageResponseDto {
    pub user_id: UserId,
    pub profile_image_path: String,
    pub profile_changed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserAdminCreateDto {
    pub email: String,
    pub password: String,
    pub name: String,
    #[serde(default)]
    pub should_change_password: Option<bool>,
    #[serde(default)]
    pub avatar_color: Option<UserAvatarColor>,
    #[serde(default)]
    pub storage_label: Option<String>,
    #[serde(default)]
    pub quota_size_in_bytes: Option<i64>,
    #[serde(default)]
    pub is_admin: Option<bool>,
    #[serde(default)]
    pub cluster_group_id: Option<ClusterGroupId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserAdminUpdateDto {
    #[serde(default)]
    pub email: Option<String>,
    #[serde(default)]
    pub password: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub should_change_password: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<UserAvatarColor>)]
    pub avatar_color: Option<Option<UserAvatarColor>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>)]
    pub storage_label: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<i64>)]
    pub quota_size_in_bytes: Option<Option<i64>>,
    #[serde(default)]
    pub is_admin: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserAdminDeleteDto {
    #[serde(default)]
    pub force: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserStatisticsResponseDto {
    pub images: i64,
    pub videos: i64,
    pub quota_size_in_bytes: Option<i64>,
    pub quota_usage_in_bytes: i64,
    pub total_bytes: i64,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CalendarHeatmapQuery {
    #[serde(default)]
    pub start_date: Option<NaiveDate>,
    #[serde(default)]
    pub end_date: Option<NaiveDate>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CalendarHeatmapItemDto {
    pub date: NaiveDate,
    pub count: i64,
}

// ---------- User Groups & Unified Grants (2027 Roadmap) ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateUserGroupDto {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub avatar_color: Option<UserAvatarColor>,
    #[serde(default)]
    pub member_ids: Vec<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateUserGroupDto {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<UserAvatarColor>)]
    pub avatar_color: Option<Option<UserAvatarColor>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupDetailResponseDto {
    #[serde(flatten)]
    pub group: UserGroupResponseDto,
    pub members: Vec<immich_core::UserGroupMemberDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddUserGroupMembersDto {
    pub user_ids: Vec<UserId>,
    #[serde(default)]
    pub role: Option<UserGroupRole>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TransferGroupOwnershipDto {
    pub new_owner_id: UserId,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ListGrantsQuery {
    #[serde(default)]
    pub resource_type: Option<ResourceKind>,
    #[serde(default)]
    pub resource_id: Option<Uuid>,
    #[serde(default)]
    pub user_id: Option<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateGrantDto {
    pub resource_type: ResourceKind,
    pub resource_id: Uuid,
    #[serde(default)]
    pub grantee_user_id: Option<UserId>,
    #[serde(default)]
    pub grantee_group_id: Option<UserGroupId>,
    pub role: immich_core::GrantRole,
    #[serde(default)]
    pub can_download: Option<bool>,
    #[serde(default)]
    pub can_upload: Option<bool>,
    #[serde(default)]
    pub can_comment: Option<bool>,
    #[serde(default)]
    pub can_see_exif: Option<bool>,
    #[serde(default)]
    pub can_see_people: Option<bool>,
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateGrantDto {
    #[serde(default)]
    pub role: Option<immich_core::GrantRole>,
    #[serde(default)]
    pub can_download: Option<bool>,
    #[serde(default)]
    pub can_upload: Option<bool>,
    #[serde(default)]
    pub can_comment: Option<bool>,
    #[serde(default)]
    pub can_see_exif: Option<bool>,
    #[serde(default)]
    pub can_see_people: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<DateTime<Utc>>)]
    pub expires_at: Option<Option<DateTime<Utc>>>,
}
