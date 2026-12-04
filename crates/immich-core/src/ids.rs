use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use utoipa::ToSchema;
use uuid::Uuid;

macro_rules! define_id {
    ($($name:ident),* $(,)?) => {
        $(
            #[derive(
                Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash,
                Serialize, Deserialize, ToSchema, sqlx::Type
            )]
            #[sqlx(transparent)]
            #[serde(transparent)]
            pub struct $name(pub Uuid);

            impl $name {
                #[inline]
                pub fn new() -> Self {
                    Self(Uuid::now_v7())
                }

                #[inline]
                pub fn from_uuid(id: Uuid) -> Self {
                    Self(id)
                }

                #[inline]
                pub fn into_inner(self) -> Uuid {
                    self.0
                }

                #[inline]
                pub fn as_uuid(&self) -> &Uuid {
                    &self.0
                }
            }

            impl Default for $name {
                fn default() -> Self {
                    Self::new()
                }
            }

            impl From<Uuid> for $name {
                fn from(value: Uuid) -> Self {
                    Self(value)
                }
            }

            impl From<$name> for Uuid {
                fn from(value: $name) -> Self {
                    value.0
                }
            }

            impl AsRef<Uuid> for $name {
                fn as_ref(&self) -> &Uuid {
                    &self.0
                }
            }

            impl fmt::Display for $name {
                fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                    write!(f, "{}", self.0)
                }
            }

            impl FromStr for $name {
                type Err = uuid::Error;
                fn from_str(s: &str) -> Result<Self, Self::Err> {
                    Ok(Self(Uuid::parse_str(s)?))
                }
            }
        )*
    };
}

define_id!(
    UserId,
    AssetId,
    AssetFileId,
    AlbumId,
    SmartAlbumId,
    MemoryId,
    PersonGroupId,
    ClusterGroupId,
    UserGroupId,
    LibraryId,
    StackId,
    TagId,
    SharedLinkId,
    SessionId,
    ApiKeyId,
    PasskeyId,
    FaceId,
    UploadSessionId,
    EmbeddingSpaceId,
    AiModelId,
    WorkflowId,
    PluginId,
    NotificationId,
    GrantId,
    JobId,
    ActivityId,
    VideoStreamSessionId,
);

/// Default seeded CLIP ViT-B-32 512-d embedding space ID (matches migration 4).
pub const DEFAULT_CLIP_SPACE_ID: EmbeddingSpaceId = EmbeddingSpaceId(Uuid::from_u128(
    0x01900000_0000_7000_8000_000000000001,
));

/// Default seeded InsightFace buffalo_l 512-d embedding space ID (matches migration 4).
pub const DEFAULT_FACE_SPACE_ID: EmbeddingSpaceId = EmbeddingSpaceId(Uuid::from_u128(
    0x01900000_0000_7000_8000_000000000002,
));
