use crate::pool::Db;
use chrono::{DateTime, Utc};
use immich_core::{
    ApiError, ApiResult, AssetOrder, AssetVisibility, Principal, SearchFilter, SearchFilterBranch,
    SearchOrder, SearchOrderField,
};
use sqlx::{Postgres, QueryBuilder};
use std::collections::HashSet;
use uuid::Uuid;

pub const MAX_SEARCH_LIMIT: i64 = 1000;

/// Access-checked search universe for a Principal.
/// Built ONLY via `AssetScope::resolve` so Search v2, Smart Albums, Smart Memories, and Workflows
/// share one invariant-enforcing boundary.
#[derive(Debug, Clone)]
pub struct AssetScope {
    pub owner_id: Uuid,
    pub partner_owner_ids: Vec<Uuid>,
    pub shared_link_album_id: Option<Uuid>,
    pub shared_link_id: Option<Uuid>,
    pub is_shared_link: bool,
    pub allow_locked: bool,
    pub allowed_album_ids: HashSet<Uuid>,
    pub allowed_tag_ids: HashSet<Uuid>,
    pub allowed_person_ids: HashSet<Uuid>,
}

impl AssetScope {
    /// Resolve caller universe and access-check EVERY referenced album, tag, person, and library ID.
    /// - `include_partners`: true for user search, false by default for shared Smart Albums (prevents transitive re-sharing).
    pub async fn resolve(
        db: &Db,
        principal: &Principal,
        filter: &SearchFilter,
        now: DateTime<Utc>,
        include_partners: bool,
    ) -> ApiResult<Self> {
        filter.validate()?;

        let elevated = principal.is_elevated(now);
        let refs = filter.referenced_ids();

        // Shared links MUST be fully album-confined on Search v2
        if let Some(ref link) = principal.shared_link {
            if !filter.is_fully_album_confined() {
                return Err(ApiError::Forbidden(
                    "shared link search must be confined to an accessible album".into(),
                ));
            }
            if filter.could_match_locked() {
                return Err(ApiError::Forbidden("shared links cannot access locked assets".into()));
            }
            let mut allowed_albums = HashSet::new();
            if let Some(aid) = link.album_id {
                allowed_albums.insert(aid.into_inner());
            }
            for aid in &refs.album_ids {
                if !allowed_albums.contains(aid) {
                    return Err(ApiError::NotFound("Not found or no album.read access".into()));
                }
            }
            return Ok(Self {
                owner_id: principal.user_id.into_inner(),
                partner_owner_ids: Vec::new(),
                shared_link_album_id: link.album_id.map(|a| a.into_inner()),
                shared_link_id: Some(link.id.into_inner()),
                is_shared_link: true,
                allow_locked: false,
                allowed_album_ids: allowed_albums,
                allowed_tag_ids: HashSet::new(),
                allowed_person_ids: HashSet::new(),
            });
        }

        // If caller explicitly asks for locked visibility without PIN elevation, fail closed
        if filter.could_match_locked() && !elevated {
            return Err(ApiError::Forbidden(
                "locked assets require an active PIN-unlocked session".into(),
            ));
        }

        let user_id = principal.user_id.into_inner();
        let cluster_group_id = principal.cluster_group_id.into_inner();

        // 1) Resolve partners with in_timeline = true (only if enabled for this scope)
        let partner_owner_ids: Vec<Uuid> = if include_partners {
            sqlx::query_scalar(
                "SELECT shared_by_id FROM v_partners WHERE shared_with_id = $1 AND in_timeline = true",
            )
            .bind(user_id)
            .fetch_all(db.pool())
            .await?
        } else {
            Vec::new()
        };

        // 2) Access-check EVERY referenced albumId (fails with 404/403 if any is unauthorized)
        let mut allowed_album_ids = HashSet::new();
        if !refs.album_ids.is_empty() {
            let requested: Vec<Uuid> = refs.album_ids.iter().copied().collect();
            let accessible: Vec<Uuid> = sqlx::query_scalar(
                "SELECT DISTINCT album_id FROM v_album_users WHERE user_id = $1 AND album_id = ANY($2)",
            )
            .bind(user_id)
            .bind(&requested)
            .fetch_all(db.pool())
            .await?;

            for id in accessible {
                allowed_album_ids.insert(id);
            }
            if allowed_album_ids.len() != refs.album_ids.len() {
                return Err(ApiError::NotFound("Not found or no album.read access".into()));
            }
        }

        // 3) Access-check EVERY referenced tagId (owner-scoped so callers cannot probe other users' private tags)
        let mut allowed_tag_ids = HashSet::new();
        if !refs.tag_ids.is_empty() {
            let requested: Vec<Uuid> = refs.tag_ids.iter().copied().collect();
            let accessible: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM tags WHERE user_id = $1 AND id = ANY($2)",
            )
            .bind(user_id)
            .bind(&requested)
            .fetch_all(db.pool())
            .await?;
            for id in accessible {
                allowed_tag_ids.insert(id);
            }
            if allowed_tag_ids.len() != refs.tag_ids.len() {
                return Err(ApiError::NotFound("Not found or no tag.read access".into()));
            }
        }

        // 4) Access-check EVERY referenced personId (must belong to caller's cluster_group)
        let mut allowed_person_ids = HashSet::new();
        if !refs.person_ids.is_empty() {
            let requested: Vec<Uuid> = refs.person_ids.iter().copied().collect();
            let accessible: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM person_groups WHERE cluster_group_id = $1 AND id = ANY($2)",
            )
            .bind(cluster_group_id)
            .bind(&requested)
            .fetch_all(db.pool())
            .await?;
            for id in accessible {
                allowed_person_ids.insert(id);
            }
            if allowed_person_ids.len() != refs.person_ids.len() {
                return Err(ApiError::NotFound("Not found or no person.read access".into()));
            }
        }

        // 5) Access-check EVERY referenced libraryId (owner or granted library read)
        if !refs.library_ids.is_empty() {
            let requested: Vec<Uuid> = refs.library_ids.iter().copied().collect();
            let accessible: Vec<Uuid> = sqlx::query_scalar(
                "SELECT l.id FROM libraries l
                  WHERE l.id = ANY($2)
                    AND l.deleted_at IS NULL
                    AND (
                        l.owner_id = $1
                        OR EXISTS (
                            SELECT 1 FROM resource_grants rg
                             WHERE rg.library_id = l.id
                               AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
                               AND (
                                   rg.grantee_user_id = $1
                                   OR EXISTS (
                                       SELECT 1 FROM user_group_members ugm
                                        WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $1
                                   )
                               )
                        )
                    )",
            )
            .bind(user_id)
            .bind(&requested)
            .fetch_all(db.pool())
            .await?;
            if accessible.len() != refs.library_ids.len() {
                return Err(ApiError::NotFound("Not found or no library.read access".into()));
            }
        }

        Ok(Self {
            owner_id: user_id,
            partner_owner_ids,
            shared_link_album_id: None,
            shared_link_id: None,
            is_shared_link: false,
            allow_locked: elevated,
            allowed_album_ids,
            allowed_tag_ids,
            allowed_person_ids,
        })
    }
}

/// Escape LIKE metacharacters (`\`, `%`, `_`) so user input is matched literally.
pub fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 4);
    for ch in input.chars() {
        match ch {
            '\\' | '%' | '_' => {
                out.push('\\');
                out.push(ch);
            }
            c => out.push(c),
        }
    }
    out
}

/// Compile a validated `SearchFilter` + `AssetScope` into a parameterized SQL WHERE clause
/// assuming `assets a` and `LEFT JOIN asset_exif e ON e.asset_id = a.id`.
///
/// Always excludes `status IN ('partial','deleted')` and strictly enforces per-branch universe
/// scoping + locked visibility policy.
pub fn compile_search_where(
    filter: &SearchFilter,
    scope: &AssetScope,
    qb: &mut QueryBuilder<Postgres>,
) -> ApiResult<()> {
    qb.push("a.status NOT IN ('partial', 'deleted')");

    // Enforce global locked visibility invariant:
    // - Non-elevated callers NEVER see locked assets.
    // - Elevated callers see locked assets ONLY if they are the owner AND explicitly queried locked visibility.
    if !scope.allow_locked || !filter.could_match_locked() {
        qb.push(" AND a.visibility <> 'locked'");
    } else {
        qb.push(" AND (a.visibility <> 'locked' OR a.owner_id = ");
        qb.push_bind(scope.owner_id);
        qb.push(")");
    }

    // Top-level predicates (ANDed into every branch)
    push_branch_predicates(&filter.root, scope, qb)?;

    // Universe scoping per OR branch (or single root branch)
    if let Some(branches) = &filter.or {
        qb.push(" AND (");
        for (idx, branch) in branches.iter().enumerate() {
            if idx > 0 {
                qb.push(" OR ");
            }
            qb.push("(");
            let confined = filter.root.is_album_confined() || branch.is_album_confined();
            push_universe_guard(confined, scope, qb);
            push_branch_predicates(branch, scope, qb)?;
            qb.push(")");
        }
        qb.push(")");
    } else {
        qb.push(" AND (");
        push_universe_guard(filter.root.is_album_confined(), scope, qb);
        qb.push(")");
    }

    Ok(())
}

fn push_universe_guard(
    album_confined: bool,
    scope: &AssetScope,
    qb: &mut QueryBuilder<Postgres>,
) {
    if album_confined {
        // Branch is provably confined by an access-checked albumIds.any / albumIds.all constraint.
        qb.push("TRUE");
    } else if scope.is_shared_link {
        // Defense in depth: non-album-confined shared link branch matches nothing.
        qb.push("FALSE");
    } else if scope.partner_owner_ids.is_empty() {
        qb.push("a.owner_id = ");
        qb.push_bind(scope.owner_id);
    } else {
        let mut owners = Vec::with_capacity(scope.partner_owner_ids.len() + 1);
        owners.push(scope.owner_id);
        owners.extend_from_slice(&scope.partner_owner_ids);
        qb.push("a.owner_id = ANY(");
        qb.push_bind(owners);
        qb.push(")");
    }
}

fn push_branch_predicates(
    b: &SearchFilterBranch,
    scope: &AssetScope,
    qb: &mut QueryBuilder<Postgres>,
) -> ApiResult<()> {
    if let Some(f) = &b.id {
        if let Some(v) = f.eq {
            qb.push(" AND a.id = ");
            qb.push_bind(v);
        }
        if let Some(v) = f.ne {
            qb.push(" AND a.id <> ");
            qb.push_bind(v);
        }
    }

    if let Some(f) = &b.library_id {
        match f.eq {
            Some(Some(v)) => { qb.push(" AND a.library_id = "); qb.push_bind(v); }
            Some(None) => { qb.push(" AND a.library_id IS NULL"); }
            None => {}
        }
        match f.ne {
            Some(Some(v)) => { qb.push(" AND (a.library_id IS NULL OR a.library_id <> "); qb.push_bind(v); qb.push(")"); }
            Some(None) => { qb.push(" AND a.library_id IS NOT NULL"); }
            None => {}
        }
    }

    if let Some(f) = &b.asset_type {
        if let Some(v) = f.eq {
            qb.push(" AND a.type = ");
            qb.push_bind(v.as_str());
        }
        if let Some(v) = f.ne {
            qb.push(" AND a.type <> ");
            qb.push_bind(v.as_str());
        }
        if let Some(list) = &f.in_list {
            let vals: Vec<String> = list.iter().map(|v| v.as_str().to_string()).collect();
            qb.push(" AND a.type = ANY(");
            qb.push_bind(vals);
            qb.push(")");
        }
        if let Some(list) = &f.not_in {
            let vals: Vec<String> = list.iter().map(|v| v.as_str().to_string()).collect();
            qb.push(" AND NOT (a.type = ANY(");
            qb.push_bind(vals);
            qb.push("))");
        }
    }

    if let Some(f) = &b.visibility {
        if let Some(v) = f.eq {
            qb.push(" AND a.visibility = ");
            qb.push_bind(v.as_str());
        }
        if let Some(v) = f.ne {
            qb.push(" AND a.visibility <> ");
            qb.push_bind(v.as_str());
        }
        if let Some(list) = &f.in_list {
            let vals: Vec<String> = list.iter().map(|v| v.as_str().to_string()).collect();
            qb.push(" AND a.visibility = ANY(");
            qb.push_bind(vals);
            qb.push(")");
        }
        if let Some(list) = &f.not_in {
            let vals: Vec<String> = list.iter().map(|v| v.as_str().to_string()).collect();
            qb.push(" AND NOT (a.visibility = ANY(");
            qb.push_bind(vals);
            qb.push("))");
        }
    }

    if let Some(f) = &b.is_favorite {
        qb.push(" AND a.is_favorite = ");
        qb.push_bind(f.eq);
    }
    if let Some(f) = &b.is_offline {
        qb.push(" AND a.is_offline = ");
        qb.push_bind(f.eq);
    }
    if let Some(f) = &b.is_motion {
        if f.eq {
            qb.push(" AND a.live_photo_video_id IS NOT NULL");
        } else {
            qb.push(" AND a.live_photo_video_id IS NULL");
        }
    }
    if let Some(f) = &b.is_encoded {
        if f.eq {
            qb.push(" AND EXISTS (SELECT 1 FROM asset_files af WHERE af.asset_id = a.id AND af.type = 'encoded_video')");
        } else {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM asset_files af WHERE af.asset_id = a.id AND af.type = 'encoded_video')");
        }
    }
    if let Some(f) = &b.has_albums {
        if f.eq {
            qb.push(" AND EXISTS (SELECT 1 FROM album_assets aa WHERE aa.asset_id = a.id)");
        } else {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM album_assets aa WHERE aa.asset_id = a.id)");
        }
    }
    if let Some(f) = &b.has_people {
        if f.eq {
            qb.push(" AND EXISTS (SELECT 1 FROM asset_faces afc WHERE afc.asset_id = a.id AND afc.deleted_at IS NULL AND afc.is_visible = true AND afc.person_group_id IS NOT NULL)");
        } else {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM asset_faces afc WHERE afc.asset_id = a.id AND afc.deleted_at IS NULL AND afc.is_visible = true AND afc.person_group_id IS NOT NULL)");
        }
    }
    if let Some(f) = &b.has_tags {
        if f.eq {
            qb.push(" AND EXISTS (SELECT 1 FROM tag_assets ta JOIN tags t ON t.id = ta.tag_id WHERE ta.asset_id = a.id AND t.user_id = ");
            qb.push_bind(scope.owner_id);
            qb.push(")");
        } else {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM tag_assets ta JOIN tags t ON t.id = ta.tag_id WHERE ta.asset_id = a.id AND t.user_id = ");
            qb.push_bind(scope.owner_id);
            qb.push(")");
        }
    }

    push_nullable_str("e.city", &b.city, qb);
    push_nullable_str("e.state", &b.state, qb);
    push_nullable_str("e.country", &b.country, qb);
    push_nullable_str("e.make", &b.make, qb);
    push_nullable_str("e.model", &b.model, qb);
    push_nullable_str("e.lens_model", &b.lens_model, qb);

    push_pattern_str("e.description", &b.description, qb);
    push_pattern_str("a.original_file_name", &b.original_file_name, qb);
    push_pattern_str("a.original_path", &b.original_path, qb);

    if let Some(ocr) = &b.ocr {
        qb.push(" AND EXISTS (SELECT 1 FROM ocr_search os WHERE os.asset_id = a.id AND public.f_unaccent(os.text) %>> public.f_unaccent(");
        qb.push_bind(ocr.matches.clone());
        qb.push("))");
    }

    if let Some(f) = &b.rating {
        match f.eq {
            Some(Some(v)) => { qb.push(" AND e.rating = "); qb.push_bind(v as i16); }
            Some(None) => { qb.push(" AND e.rating IS NULL"); }
            None => {}
        }
        match f.ne {
            Some(Some(v)) => { qb.push(" AND (e.rating IS NULL OR e.rating <> "); qb.push_bind(v as i16); qb.push(")"); }
            Some(None) => { qb.push(" AND e.rating IS NOT NULL"); }
            None => {}
        }
        if let Some(v) = f.lt { qb.push(" AND e.rating < "); qb.push_bind(v as i16); }
        if let Some(v) = f.lte { qb.push(" AND e.rating <= "); qb.push_bind(v as i16); }
        if let Some(v) = f.gt { qb.push(" AND e.rating > "); qb.push_bind(v as i16); }
        if let Some(v) = f.gte { qb.push(" AND e.rating >= "); qb.push_bind(v as i16); }
        if let Some(list) = &f.in_list {
            let vals: Vec<i16> = list.iter().map(|v| *v as i16).collect();
            qb.push(" AND e.rating = ANY("); qb.push_bind(vals); qb.push(")");
        }
        if let Some(list) = &f.not_in {
            let vals: Vec<i16> = list.iter().map(|v| *v as i16).collect();
            qb.push(" AND (e.rating IS NULL OR NOT (e.rating = ANY("); qb.push_bind(vals); qb.push(")))");
        }
    }

    if let Some(f) = &b.file_size_in_bytes {
        if let Some(v) = f.eq { qb.push(" AND a.file_size_in_bytes = "); qb.push_bind(v as i64); }
        if let Some(v) = f.ne { qb.push(" AND a.file_size_in_bytes <> "); qb.push_bind(v as i64); }
        if let Some(v) = f.lt { qb.push(" AND a.file_size_in_bytes < "); qb.push_bind(v as i64); }
        if let Some(v) = f.lte { qb.push(" AND a.file_size_in_bytes <= "); qb.push_bind(v as i64); }
        if let Some(v) = f.gt { qb.push(" AND a.file_size_in_bytes > "); qb.push_bind(v as i64); }
        if let Some(v) = f.gte { qb.push(" AND a.file_size_in_bytes >= "); qb.push_bind(v as i64); }
    }

    push_date("a.local_date_time", &b.taken_at, qb);
    push_date("a.created_at", &b.created_at, qb);
    push_date("a.updated_at", &b.updated_at, qb);

    if let Some(f) = &b.trashed_at {
        match f.eq {
            Some(Some(v)) => { qb.push(" AND a.deleted_at = "); qb.push_bind(v); }
            Some(None) => { qb.push(" AND a.deleted_at IS NULL"); }
            None => {}
        }
        match f.ne {
            Some(Some(v)) => { qb.push(" AND (a.deleted_at IS NULL OR a.deleted_at <> "); qb.push_bind(v); qb.push(")"); }
            Some(None) => { qb.push(" AND a.deleted_at IS NOT NULL"); }
            None => {}
        }
        if let Some(v) = f.lt { qb.push(" AND a.deleted_at < "); qb.push_bind(v); }
        if let Some(v) = f.lte { qb.push(" AND a.deleted_at <= "); qb.push_bind(v); }
        if let Some(v) = f.gt { qb.push(" AND a.deleted_at > "); qb.push_bind(v); }
        if let Some(v) = f.gte { qb.push(" AND a.deleted_at >= "); qb.push_bind(v); }
    }

    // Albums: any / all / none (all IDs already access-checked by AssetScope::resolve)
    if let Some(f) = &b.album_ids {
        if let Some(ids) = &f.any {
            qb.push(" AND EXISTS (SELECT 1 FROM album_assets aa WHERE aa.asset_id = a.id AND aa.album_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push("))");
        }
        if let Some(ids) = &f.all {
            let unique_len = ids.iter().collect::<HashSet<_>>().len() as i64;
            qb.push(" AND (SELECT COUNT(DISTINCT aa.album_id) FROM album_assets aa WHERE aa.asset_id = a.id AND aa.album_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push(")) = ");
            qb.push_bind(unique_len);
        }
        if let Some(ids) = &f.none {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM album_assets aa WHERE aa.asset_id = a.id AND aa.album_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push("))");
        }
    }

    // People: any / all / none (access-checked against caller cluster_group)
    if let Some(f) = &b.person_ids {
        if let Some(ids) = &f.any {
            qb.push(" AND EXISTS (SELECT 1 FROM asset_faces afc WHERE afc.asset_id = a.id AND afc.deleted_at IS NULL AND afc.is_visible = true AND afc.person_group_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push("))");
        }
        if let Some(ids) = &f.all {
            let unique_len = ids.iter().collect::<HashSet<_>>().len() as i64;
            qb.push(" AND (SELECT COUNT(DISTINCT afc.person_group_id) FROM asset_faces afc WHERE afc.asset_id = a.id AND afc.deleted_at IS NULL AND afc.is_visible = true AND afc.person_group_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push(")) = ");
            qb.push_bind(unique_len);
        }
        if let Some(ids) = &f.none {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM asset_faces afc WHERE afc.asset_id = a.id AND afc.deleted_at IS NULL AND afc.is_visible = true AND afc.person_group_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push("))");
        }
    }

    // Tags: any / all / none with hierarchical tag_closure AND owner check
    if let Some(f) = &b.tag_ids {
        if let Some(ids) = &f.any {
            qb.push(" AND EXISTS (SELECT 1 FROM tag_assets ta JOIN tag_closure tc ON tc.descendant_id = ta.tag_id JOIN tags t ON t.id = tc.ancestor_id WHERE ta.asset_id = a.id AND t.user_id = ");
            qb.push_bind(scope.owner_id);
            qb.push(" AND tc.ancestor_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push("))");
        }
        if let Some(ids) = &f.all {
            let unique_len = ids.iter().collect::<HashSet<_>>().len() as i64;
            qb.push(" AND (SELECT COUNT(DISTINCT tc.ancestor_id) FROM tag_assets ta JOIN tag_closure tc ON tc.descendant_id = ta.tag_id JOIN tags t ON t.id = tc.ancestor_id WHERE ta.asset_id = a.id AND t.user_id = ");
            qb.push_bind(scope.owner_id);
            qb.push(" AND tc.ancestor_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push(")) = ");
            qb.push_bind(unique_len);
        }
        if let Some(ids) = &f.none {
            qb.push(" AND NOT EXISTS (SELECT 1 FROM tag_assets ta JOIN tag_closure tc ON tc.descendant_id = ta.tag_id JOIN tags t ON t.id = tc.ancestor_id WHERE ta.asset_id = a.id AND t.user_id = ");
            qb.push_bind(scope.owner_id);
            qb.push(" AND tc.ancestor_id = ANY(");
            qb.push_bind(ids.clone());
            qb.push("))");
        }
    }

    if let Some(f) = &b.checksum {
        if let Some(s) = &f.eq {
            qb.push(" AND encode(a.checksum_sha1, 'hex') = ");
            qb.push_bind(s.to_lowercase());
        }
        if let Some(s) = &f.ne {
            qb.push(" AND encode(a.checksum_sha1, 'hex') <> ");
            qb.push_bind(s.to_lowercase());
        }
    }

    Ok(())
}

fn push_nullable_str(
    col: &'static str,
    opt: &Option<immich_core::search::StringFilterNullable>,
    qb: &mut QueryBuilder<Postgres>,
) {
    let Some(f) = opt else { return; };
    match &f.eq {
        Some(Some(v)) => { qb.push(" AND ").push(col).push(" = "); qb.push_bind(v.clone()); }
        Some(None) => { qb.push(" AND ").push(col).push(" IS NULL"); }
        None => {}
    }
    match &f.ne {
        Some(Some(v)) => { qb.push(" AND (").push(col).push(" IS NULL OR ").push(col).push(" <> "); qb.push_bind(v.clone()); qb.push(")"); }
        Some(None) => { qb.push(" AND ").push(col).push(" IS NOT NULL"); }
        None => {}
    }
    if let Some(list) = &f.in_list {
        qb.push(" AND ").push(col).push(" = ANY("); qb.push_bind(list.clone()); qb.push(")");
    }
    if let Some(list) = &f.not_in {
        qb.push(" AND (").push(col).push(" IS NULL OR NOT (").push(col).push(" = ANY("); qb.push_bind(list.clone()); qb.push(")))");
    }
}

fn push_pattern_str(
    col: &'static str,
    opt: &Option<immich_core::search::StringPatternFilter>,
    qb: &mut QueryBuilder<Postgres>,
) {
    let Some(f) = opt else { return; };
    match &f.eq {
        Some(Some(v)) => { qb.push(" AND ").push(col).push(" = "); qb.push_bind(v.clone()); }
        Some(None) => { qb.push(" AND ").push(col).push(" IS NULL"); }
        None => {}
    }
    match &f.ne {
        Some(Some(v)) => { qb.push(" AND (").push(col).push(" IS NULL OR ").push(col).push(" <> "); qb.push_bind(v.clone()); qb.push(")"); }
        Some(None) => { qb.push(" AND ").push(col).push(" IS NOT NULL"); }
        None => {}
    }
    if let Some(list) = &f.in_list {
        qb.push(" AND ").push(col).push(" = ANY("); qb.push_bind(list.clone()); qb.push(")");
    }
    if let Some(list) = &f.not_in {
        qb.push(" AND (").push(col).push(" IS NULL OR NOT (").push(col).push(" = ANY("); qb.push_bind(list.clone()); qb.push(")))");
    }
    if let Some(s) = &f.like {
        let pat = format!("%{}%", escape_like(s));
        qb.push(" AND ").push(col).push(" ILIKE "); qb.push_bind(pat); qb.push(" ESCAPE '\\'");
    }
    if let Some(s) = &f.not_like {
        let pat = format!("%{}%", escape_like(s));
        qb.push(" AND (").push(col).push(" IS NULL OR ").push(col).push(" NOT ILIKE "); qb.push_bind(pat); qb.push(" ESCAPE '\\')");
    }
    if let Some(s) = &f.starts_with {
        let pat = format!("{}%", escape_like(s));
        qb.push(" AND ").push(col).push(" ILIKE "); qb.push_bind(pat); qb.push(" ESCAPE '\\'");
    }
    if let Some(s) = &f.ends_with {
        let pat = format!("%{}", escape_like(s));
        qb.push(" AND ").push(col).push(" ILIKE "); qb.push_bind(pat); qb.push(" ESCAPE '\\'");
    }
}

fn push_date(
    col: &'static str,
    opt: &Option<immich_core::search::DateFilter>,
    qb: &mut QueryBuilder<Postgres>,
) {
    let Some(f) = opt else { return; };
    if let Some(v) = f.eq { qb.push(" AND ").push(col).push(" = "); qb.push_bind(v); }
    if let Some(v) = f.ne { qb.push(" AND ").push(col).push(" <> "); qb.push_bind(v); }
    if let Some(v) = f.lt { qb.push(" AND ").push(col).push(" < "); qb.push_bind(v); }
    if let Some(v) = f.lte { qb.push(" AND ").push(col).push(" <= "); qb.push_bind(v); }
    if let Some(v) = f.gt { qb.push(" AND ").push(col).push(" > "); qb.push_bind(v); }
    if let Some(v) = f.gte { qb.push(" AND ").push(col).push(" >= "); qb.push_bind(v); }
}

/// Append closed-enum ORDER BY + LIMIT to a Search v2 QueryBuilder.
pub fn push_order_and_limit(
    order: &SearchOrder,
    limit: i64,
    offset: i64,
    qb: &mut QueryBuilder<Postgres>,
) {
    let dir = match order.direction {
        AssetOrder::Asc => "ASC",
        AssetOrder::Desc => "DESC",
    };
    let col = match order.field {
        SearchOrderField::FileCreatedAt => "a.file_created_at",
        SearchOrderField::LocalDateTime => "a.local_date_time",
        SearchOrderField::FileSizeInBytes => "a.file_size_in_bytes",
        SearchOrderField::Rating => "COALESCE(e.rating, 0)",
    };
    qb.push(" ORDER BY ")
        .push(col)
        .push(" ")
        .push(dir)
        .push(", a.id ")
        .push(dir)
        .push(" LIMIT ")
        .push_bind(limit.clamp(1, MAX_SEARCH_LIMIT));
    if offset > 0 {
        qb.push(" OFFSET ").push_bind(offset);
    }
}

/// Execute a compiled Search v2 query and return matching Asset UUIDs in deterministic order.
pub async fn search_asset_ids(
    db: &Db,
    filter: &SearchFilter,
    scope: &AssetScope,
    order: &SearchOrder,
    limit: i64,
    offset: i64,
) -> ApiResult<Vec<Uuid>> {
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT a.id FROM assets a LEFT JOIN asset_exif e ON e.asset_id = a.id WHERE ",
    );
    compile_search_where(filter, scope, &mut qb)?;
    push_order_and_limit(order, limit, offset, &mut qb);

    let ids: Vec<Uuid> = qb.build_query_scalar().fetch_all(db.pool()).await?;
    Ok(ids)
}

pub fn visibility_requires_elevation(vis: AssetVisibility) -> bool {
    matches!(vis, AssetVisibility::Locked)
}
