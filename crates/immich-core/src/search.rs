use crate::domain_enums::{AssetOrder, AssetType, AssetVisibility, SearchOrderField};
use crate::error::{ApiError, ApiResult};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use utoipa::ToSchema;
use uuid::Uuid;

pub const MAX_OR_BRANCHES: usize = 16;
pub const MAX_PREDICATES_TOTAL: usize = 64;
pub const MAX_IDS_PER_FILTER: usize = 256;
pub const MAX_STRINGS_PER_FILTER: usize = 128;
pub const MAX_STRING_LEN: usize = 512;

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IdFilter {
    pub eq: Option<Uuid>,
    pub ne: Option<Uuid>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IdFilterNullable {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub eq: Option<Option<Uuid>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub ne: Option<Option<Uuid>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct IdsFilter {
    pub any: Option<Vec<Uuid>>,
    pub all: Option<Vec<Uuid>>,
    pub none: Option<Vec<Uuid>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StringFilter {
    pub eq: Option<String>,
    pub ne: Option<String>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<String>>,
    pub not_in: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StringFilterNullable {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub eq: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub ne: Option<Option<String>>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<String>>,
    pub not_in: Option<Vec<String>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StringPatternFilter {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub eq: Option<Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub ne: Option<Option<String>>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<String>>,
    pub not_in: Option<Vec<String>>,
    pub like: Option<String>,
    pub not_like: Option<String>,
    pub starts_with: Option<String>,
    pub ends_with: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StringSimilarityFilter {
    pub matches: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NumberFilter {
    pub eq: Option<f64>,
    pub ne: Option<f64>,
    pub lt: Option<f64>,
    pub lte: Option<f64>,
    pub gt: Option<f64>,
    pub gte: Option<f64>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<f64>>,
    pub not_in: Option<Vec<f64>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NumberFilterNullable {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub eq: Option<Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub ne: Option<Option<f64>>,
    pub lt: Option<f64>,
    pub lte: Option<f64>,
    pub gt: Option<f64>,
    pub gte: Option<f64>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<f64>>,
    pub not_in: Option<Vec<f64>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DateFilter {
    pub eq: Option<DateTime<Utc>>,
    pub ne: Option<DateTime<Utc>>,
    pub lt: Option<DateTime<Utc>>,
    pub lte: Option<DateTime<Utc>>,
    pub gt: Option<DateTime<Utc>>,
    pub gte: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DateFilterNullable {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub eq: Option<Option<DateTime<Utc>>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_double_option")]
    pub ne: Option<Option<DateTime<Utc>>>,
    pub lt: Option<DateTime<Utc>>,
    pub lte: Option<DateTime<Utc>>,
    pub gt: Option<DateTime<Utc>>,
    pub gte: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BoolFilter {
    pub eq: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnumFilterAssetType {
    pub eq: Option<AssetType>,
    pub ne: Option<AssetType>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<AssetType>>,
    pub not_in: Option<Vec<AssetType>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnumFilterAssetVisibility {
    pub eq: Option<AssetVisibility>,
    pub ne: Option<AssetVisibility>,
    #[serde(rename = "in")]
    pub in_list: Option<Vec<AssetVisibility>>,
    pub not_in: Option<Vec<AssetVisibility>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchOrder {
    #[serde(default = "default_order_field")]
    pub field: SearchOrderField,
    #[serde(default = "default_order_dir")]
    pub direction: AssetOrder,
}

impl Default for SearchOrder {
    fn default() -> Self {
        Self {
            field: SearchOrderField::FileCreatedAt,
            direction: AssetOrder::Desc,
        }
    }
}

fn default_order_field() -> SearchOrderField { SearchOrderField::FileCreatedAt }
fn default_order_dir() -> AssetOrder { AssetOrder::Desc }

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchFilterBranch {
    pub id: Option<IdFilter>,
    pub library_id: Option<IdFilterNullable>,
    #[serde(rename = "type")]
    pub asset_type: Option<EnumFilterAssetType>,
    pub visibility: Option<EnumFilterAssetVisibility>,
    pub is_favorite: Option<BoolFilter>,
    pub is_motion: Option<BoolFilter>,
    pub is_offline: Option<BoolFilter>,
    pub is_encoded: Option<BoolFilter>,
    pub has_albums: Option<BoolFilter>,
    pub has_people: Option<BoolFilter>,
    pub has_tags: Option<BoolFilter>,
    pub city: Option<StringFilterNullable>,
    pub state: Option<StringFilterNullable>,
    pub country: Option<StringFilterNullable>,
    pub make: Option<StringFilterNullable>,
    pub model: Option<StringFilterNullable>,
    pub lens_model: Option<StringFilterNullable>,
    pub description: Option<StringPatternFilter>,
    pub original_file_name: Option<StringPatternFilter>,
    pub original_path: Option<StringPatternFilter>,
    pub ocr: Option<StringSimilarityFilter>,
    pub rating: Option<NumberFilterNullable>,
    pub file_size_in_bytes: Option<NumberFilter>,
    pub taken_at: Option<DateFilter>,
    pub created_at: Option<DateFilter>,
    pub updated_at: Option<DateFilter>,
    pub trashed_at: Option<DateFilterNullable>,
    pub person_ids: Option<IdsFilter>,
    pub tag_ids: Option<IdsFilter>,
    pub album_ids: Option<IdsFilter>,
    pub checksum: Option<StringFilter>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchFilter {
    #[serde(flatten)]
    pub root: SearchFilterBranch,
    pub or: Option<Vec<SearchFilterBranch>>,
}

#[derive(Debug, Clone, Default)]
pub struct ReferencedFilterIds {
    pub album_ids: BTreeSet<Uuid>,
    pub person_ids: BTreeSet<Uuid>,
    pub tag_ids: BTreeSet<Uuid>,
    pub library_ids: BTreeSet<Uuid>,
}

impl SearchFilterBranch {
    pub fn is_empty(&self) -> bool {
        self.predicate_count() == 0
    }

    pub fn predicate_count(&self) -> usize {
        let mut n = 0usize;
        if self.id.is_some() { n += 1; }
        if self.library_id.is_some() { n += 1; }
        if self.asset_type.is_some() { n += 1; }
        if self.visibility.is_some() { n += 1; }
        if self.is_favorite.is_some() { n += 1; }
        if self.is_motion.is_some() { n += 1; }
        if self.is_offline.is_some() { n += 1; }
        if self.is_encoded.is_some() { n += 1; }
        if self.has_albums.is_some() { n += 1; }
        if self.has_people.is_some() { n += 1; }
        if self.has_tags.is_some() { n += 1; }
        if self.city.is_some() { n += 1; }
        if self.state.is_some() { n += 1; }
        if self.country.is_some() { n += 1; }
        if self.make.is_some() { n += 1; }
        if self.model.is_some() { n += 1; }
        if self.lens_model.is_some() { n += 1; }
        if self.description.is_some() { n += 1; }
        if self.original_file_name.is_some() { n += 1; }
        if self.original_path.is_some() { n += 1; }
        if self.ocr.is_some() { n += 1; }
        if self.rating.is_some() { n += 1; }
        if self.file_size_in_bytes.is_some() { n += 1; }
        if self.taken_at.is_some() { n += 1; }
        if self.created_at.is_some() { n += 1; }
        if self.updated_at.is_some() { n += 1; }
        if self.trashed_at.is_some() { n += 1; }
        if self.person_ids.is_some() { n += 1; }
        if self.tag_ids.is_some() { n += 1; }
        if self.album_ids.is_some() { n += 1; }
        if self.checksum.is_some() { n += 1; }
        n
    }

    pub fn is_album_confined(&self) -> bool {
        self.album_ids.as_ref().is_some_and(|f| {
            f.any.as_ref().is_some_and(|v| !v.is_empty())
                || f.all.as_ref().is_some_and(|v| !v.is_empty())
        })
    }

    pub fn could_match_locked(&self) -> bool {
        let Some(vis) = &self.visibility else {
            return false;
        };
        if vis.eq == Some(AssetVisibility::Locked) {
            return true;
        }
        if let Some(list) = &vis.in_list
            && list.contains(&AssetVisibility::Locked)
        {
            return true;
        }
        if let Some(ne) = vis.ne
            && ne != AssetVisibility::Locked
        {
            return true;
        }
        if let Some(not_in) = &vis.not_in
            && !not_in.contains(&AssetVisibility::Locked)
        {
            return true;
        }
        false
    }

    pub fn collect_ids(&self, out: &mut ReferencedFilterIds) {
        if let Some(f) = &self.album_ids {
            for id in f.any.iter().flatten().chain(f.all.iter().flatten()).chain(f.none.iter().flatten()) {
                out.album_ids.insert(*id);
            }
        }
        if let Some(f) = &self.person_ids {
            for id in f.any.iter().flatten().chain(f.all.iter().flatten()).chain(f.none.iter().flatten()) {
                out.person_ids.insert(*id);
            }
        }
        if let Some(f) = &self.tag_ids {
            for id in f.any.iter().flatten().chain(f.all.iter().flatten()).chain(f.none.iter().flatten()) {
                out.tag_ids.insert(*id);
            }
        }
        if let Some(f) = &self.library_id {
            if let Some(Some(id)) = f.eq { out.library_ids.insert(id); }
            if let Some(Some(id)) = f.ne { out.library_ids.insert(id); }
        }
    }

    pub fn collect_fields(&self, out: &mut BTreeSet<&'static str>) {
        if self.id.is_some() { out.insert("id"); }
        if self.library_id.is_some() { out.insert("libraryId"); }
        if self.asset_type.is_some() { out.insert("type"); }
        if self.visibility.is_some() { out.insert("visibility"); }
        if self.is_favorite.is_some() { out.insert("isFavorite"); }
        if self.is_motion.is_some() { out.insert("isMotion"); }
        if self.is_offline.is_some() { out.insert("isOffline"); }
        if self.is_encoded.is_some() { out.insert("isEncoded"); }
        if self.has_albums.is_some() { out.insert("hasAlbums"); }
        if self.has_people.is_some() { out.insert("hasPeople"); }
        if self.has_tags.is_some() { out.insert("hasTags"); }
        if self.city.is_some() { out.insert("city"); }
        if self.state.is_some() { out.insert("state"); }
        if self.country.is_some() { out.insert("country"); }
        if self.make.is_some() { out.insert("make"); }
        if self.model.is_some() { out.insert("model"); }
        if self.lens_model.is_some() { out.insert("lensModel"); }
        if self.description.is_some() { out.insert("description"); }
        if self.original_file_name.is_some() { out.insert("originalFileName"); }
        if self.original_path.is_some() { out.insert("originalPath"); }
        if self.ocr.is_some() { out.insert("ocr"); }
        if self.rating.is_some() { out.insert("rating"); }
        if self.file_size_in_bytes.is_some() { out.insert("fileSizeInBytes"); }
        if self.taken_at.is_some() { out.insert("takenAt"); }
        if self.created_at.is_some() { out.insert("createdAt"); }
        if self.updated_at.is_some() { out.insert("updatedAt"); }
        if self.trashed_at.is_some() { out.insert("trashedAt"); }
        if self.person_ids.is_some() { out.insert("personIds"); }
        if self.tag_ids.is_some() { out.insert("tagIds"); }
        if self.album_ids.is_some() { out.insert("albumIds"); }
        if self.checksum.is_some() { out.insert("checksum"); }
    }

    pub fn validate(&self) -> ApiResult<()> {
        fn check_ids(name: &str, f: &IdsFilter) -> ApiResult<()> {
            for (op, list) in [("any", &f.any), ("all", &f.all), ("none", &f.none)] {
                if let Some(v) = list {
                    if v.is_empty() {
                        return Err(ApiError::BadRequest(format!("{name}.{op} cannot be empty")));
                    }
                    if v.len() > MAX_IDS_PER_FILTER {
                        return Err(ApiError::BadRequest(format!("{name}.{op} exceeds max {MAX_IDS_PER_FILTER} IDs")));
                    }
                }
            }
            Ok(())
        }
        fn check_str(name: &str, s: &str) -> ApiResult<()> {
            if s.len() > MAX_STRING_LEN {
                return Err(ApiError::BadRequest(format!("{name} exceeds max {MAX_STRING_LEN} bytes")));
            }
            Ok(())
        }
        fn check_str_list(name: &str, list: &[String]) -> ApiResult<()> {
            if list.is_empty() || list.len() > MAX_STRINGS_PER_FILTER {
                return Err(ApiError::BadRequest(format!("{name} list size must be 1..={MAX_STRINGS_PER_FILTER}")));
            }
            for s in list {
                check_str(name, s)?;
            }
            Ok(())
        }
        fn check_pat(name: &str, f: &StringPatternFilter) -> ApiResult<()> {
            if let Some(Some(s)) = &f.eq { check_str(name, s)?; }
            if let Some(Some(s)) = &f.ne { check_str(name, s)?; }
            if let Some(l) = &f.in_list { check_str_list(name, l)?; }
            if let Some(l) = &f.not_in { check_str_list(name, l)?; }
            if let Some(s) = &f.like { if s.is_empty() { return Err(ApiError::BadRequest(format!("{name}.like cannot be empty"))); } check_str(name, s)?; }
            if let Some(s) = &f.not_like { if s.is_empty() { return Err(ApiError::BadRequest(format!("{name}.notLike cannot be empty"))); } check_str(name, s)?; }
            if let Some(s) = &f.starts_with { if s.is_empty() { return Err(ApiError::BadRequest(format!("{name}.startsWith cannot be empty"))); } check_str(name, s)?; }
            if let Some(s) = &f.ends_with { if s.is_empty() { return Err(ApiError::BadRequest(format!("{name}.endsWith cannot be empty"))); } check_str(name, s)?; }
            Ok(())
        }

        if let Some(f) = &self.album_ids { check_ids("albumIds", f)?; }
        if let Some(f) = &self.person_ids { check_ids("personIds", f)?; }
        if let Some(f) = &self.tag_ids { check_ids("tagIds", f)?; }
        if let Some(f) = &self.description { check_pat("description", f)?; }
        if let Some(f) = &self.original_file_name { check_pat("originalFileName", f)?; }
        if let Some(f) = &self.original_path { check_pat("originalPath", f)?; }
        if let Some(f) = &self.ocr {
            if f.matches.is_empty() {
                return Err(ApiError::BadRequest("ocr.matches cannot be empty".into()));
            }
            check_str("ocr.matches", &f.matches)?;
        }
        if let Some(f) = &self.checksum {
            if let Some(s) = &f.eq { check_str("checksum.eq", s)?; }
            if let Some(s) = &f.ne { check_str("checksum.ne", s)?; }
            if let Some(l) = &f.in_list { check_str_list("checksum.in", l)?; }
            if let Some(l) = &f.not_in { check_str_list("checksum.notIn", l)?; }
        }
        Ok(())
    }
}

impl SearchFilter {
    pub fn validate(&self) -> ApiResult<()> {
        let mut total = self.root.predicate_count();
        self.root.validate()?;
        if let Some(branches) = &self.or {
            if branches.is_empty() {
                return Err(ApiError::BadRequest("filter.or must not be empty".into()));
            }
            if branches.len() > MAX_OR_BRANCHES {
                return Err(ApiError::BadRequest(format!("filter.or exceeds max {MAX_OR_BRANCHES} branches")));
            }
            for b in branches {
                if b.is_empty() {
                    return Err(ApiError::BadRequest("each filter.or branch requires at least one condition".into()));
                }
                b.validate()?;
                total += b.predicate_count();
            }
        }
        if total > MAX_PREDICATES_TOTAL {
            return Err(ApiError::BadRequest(format!("filter exceeds max {MAX_PREDICATES_TOTAL} predicates")));
        }
        Ok(())
    }

    pub fn is_fully_album_confined(&self) -> bool {
        if self.root.is_album_confined() {
            return true;
        }
        self.or
            .as_ref()
            .is_some_and(|b| !b.is_empty() && b.iter().all(SearchFilterBranch::is_album_confined))
    }

    pub fn could_match_locked(&self) -> bool {
        if self.root.could_match_locked() {
            return true;
        }
        self.or
            .as_ref()
            .is_some_and(|b| b.iter().any(SearchFilterBranch::could_match_locked))
    }

    pub fn referenced_ids(&self) -> ReferencedFilterIds {
        let mut out = ReferencedFilterIds::default();
        self.root.collect_ids(&mut out);
        if let Some(branches) = &self.or {
            for b in branches {
                b.collect_ids(&mut out);
            }
        }
        out
    }

    pub fn referenced_fields(&self) -> Vec<String> {
        let mut out = BTreeSet::new();
        self.root.collect_fields(&mut out);
        if let Some(branches) = &self.or {
            for b in branches {
                b.collect_fields(&mut out);
            }
        }
        out.into_iter().map(str::to_string).collect()
    }
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}
