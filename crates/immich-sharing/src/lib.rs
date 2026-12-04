//! immich-sharing: Unified ReBAC AccessEvaluator, User Groups, Albums, Smart Albums,
//! Shared People & Cluster Groups, Partners, Shared Links, Tags, and Activities.

pub mod access;
pub mod activities;
pub mod albums;
pub mod grants;
pub mod partners;
pub mod people;
pub mod shared_links;
pub mod smart_albums;
pub mod tags;
pub mod user_groups;

pub use access::{RequiredCapability, ResourceCapabilities, UnifiedAccessEvaluator};
pub use activities::{
    ActivityKind, ActivityLevel, ActivityResponseDto, ActivityService, ActivityStatisticsDto,
    ActivityTarget, CreateActivityRequest,
};
pub use albums::{
    AddAlbumGroupItem, AddAlbumUserItem, AlbumAssetResultItem, AlbumDetailDto, AlbumService,
    AlbumStatisticsDto, CreateAlbumRequest, UpdateAlbumRequest,
};
pub use grants::{CreateGrantRequest, GrantService, UpdateGrantRequest};
pub use partners::{PartnerResponseDto, PartnerService};
pub use people::{
    ClusterGroupAndPeopleService, ClusterGroupRequestDto, CreateClusterGroupRequest,
    UpdatePersonRequest,
};
pub use shared_links::{
    CreateSharedLinkRequest, SharedLinkAuthResult, SharedLinkService, UpdateSharedLinkRequest,
};
pub use smart_albums::{CreateSmartAlbumRequest, SmartAlbumService, UpdateSmartAlbumRequest};
pub use tags::{CreateTagRequest, TagService, UpdateTagRequest};
pub use user_groups::{
    CreateUserGroupRequest, UpdateUserGroupRequest, UserGroupDetailDto, UserGroupService,
};
