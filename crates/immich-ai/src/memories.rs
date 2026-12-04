use crate::faces::{cosine_similarity, halfvec_to_f32};
use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc};
use immich_core::{ApiError, ApiResult, AssetId, EmbeddingSpaceId, MemoryId, MemoryType, UserId};
use immich_db::{advisory_xact_lock, uuid_lock_key, Db, LockNamespace, Tx};
use pgvector::HalfVector;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::collections::{HashMap, HashSet, VecDeque};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SmartMemoryOptions {
    pub enable_on_this_day: bool,
    pub enable_birthday: bool,
    /// Opt-in trip detection away from inferred or explicit home location.
    pub enable_trips: bool,
    pub home_location: Option<(f64, f64)>,
    pub trip_min_home_distance_km: f64,
    pub trip_eps_km: f64,
    pub trip_eps_hours: i64,
    pub trip_min_assets: usize,
    pub enable_events: bool,
    pub event_eps_hours: i64,
    pub event_min_assets: usize,
    pub enable_people_together: bool,
    pub people_together_min_assets: usize,
    pub enable_year_in_review: bool,
    pub enable_season_recap: bool,
    pub recap_year: Option<i32>,
    pub recap_min_assets: usize,
    pub recap_max_assets: usize,
    pub mmr_lambda: f32,
    pub embedding_space_id: Option<EmbeddingSpaceId>,
}

impl Default for SmartMemoryOptions {
    fn default() -> Self {
        Self {
            enable_on_this_day: true,
            enable_birthday: true,
            enable_trips: false,
            home_location: None,
            trip_min_home_distance_km: 50.0,
            trip_eps_km: 35.0,
            trip_eps_hours: 72,
            trip_min_assets: 4,
            enable_events: true,
            event_eps_hours: 4,
            event_min_assets: 5,
            enable_people_together: true,
            people_together_min_assets: 3,
            enable_year_in_review: true,
            enable_season_recap: true,
            recap_year: None,
            recap_min_assets: 3,
            recap_max_assets: 20,
            mmr_lambda: 0.6,
            embedding_space_id: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneratedMemorySummary {
    pub id: MemoryId,
    pub memory_type: MemoryType,
    pub dedup_key: String,
    pub data: serde_json::Value,
    pub asset_ids: Vec<AssetId>,
}

#[derive(Clone)]
pub struct SmartMemoryGenerator {
    db: Db,
}

impl SmartMemoryGenerator {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    /// Generate owner-scoped memories (`on_this_day`, `birthday`, opt-in `trip`, `event`,
    /// `people_together`, `year_in_review`, `season_recap`).
    /// Strictly excludes locked, trashed, deleted, partial, hidden, and other users' assets.
    pub async fn generate_for_owner(
        &self,
        owner_id: UserId,
        now: DateTime<Utc>,
        options: &SmartMemoryOptions,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        if !(0.0..=1.0).contains(&options.mmr_lambda) || !options.mmr_lambda.is_finite() {
            return Err(ApiError::BadRequest(format!(
                "mmr_lambda must be in [0.0, 1.0], got {}",
                options.mmr_lambda
            )));
        }

        let owner_uuid = owner_id.into_inner();
        let mut tx = self.db.begin_long().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::MemoryCreation,
            uuid_lock_key(owner_uuid),
        )
        .await?;

        let mut generated = Vec::new();

        if options.enable_on_this_day {
            let items = self.generate_on_this_day(&mut tx, owner_uuid, now).await?;
            generated.extend(items);
        }

        if options.enable_birthday {
            let items = self.generate_birthdays(&mut tx, owner_uuid, now).await?;
            generated.extend(items);
        }

        if options.enable_trips {
            let items = self
                .generate_trips(&mut tx, owner_uuid, options)
                .await?;
            generated.extend(items);
        }

        if options.enable_events {
            let items = self
                .generate_events(&mut tx, owner_uuid, options)
                .await?;
            generated.extend(items);
        }

        if options.enable_people_together {
            let items = self
                .generate_people_together(&mut tx, owner_uuid, options)
                .await?;
            generated.extend(items);
        }

        if options.enable_year_in_review || options.enable_season_recap {
            let items = self
                .generate_recaps(&mut tx, owner_uuid, now, options)
                .await?;
            generated.extend(items);
        }

        tx.commit().await?;
        Ok(generated)
    }

    async fn generate_on_this_day(
        &self,
        tx: &mut Tx<'_>,
        owner_uuid: Uuid,
        now: DateTime<Utc>,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        let today = now.date_naive();
        let cur_year = today.year();
        let cur_month = today.month() as i32;
        let cur_day = today.day() as i32;

        let rows = sqlx::query(
            "SELECT a.id,
                    EXTRACT(YEAR FROM a.local_date_time AT TIME ZONE 'UTC')::int AS asset_year
               FROM assets a
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.deleted_at IS NULL
                AND a.visibility = 'timeline'
                AND EXTRACT(MONTH FROM a.local_date_time AT TIME ZONE 'UTC')::int = $2
                AND EXTRACT(DAY FROM a.local_date_time AT TIME ZONE 'UTC')::int = $3
                AND EXTRACT(YEAR FROM a.local_date_time AT TIME ZONE 'UTC')::int < $4
              ORDER BY asset_year DESC, a.local_date_time ASC, a.id ASC",
        )
        .bind(owner_uuid)
        .bind(cur_month)
        .bind(cur_day)
        .bind(cur_year)
        .fetch_all(tx.as_conn())
        .await?;

        let mut by_year: HashMap<i32, Vec<Uuid>> = HashMap::new();
        for r in rows {
            let y: i32 = r.get("asset_year");
            let id: Uuid = r.get("id");
            by_year.entry(y).or_default().push(id);
        }

        let mut years: Vec<i32> = by_year.keys().copied().collect();
        years.sort_unstable_by(|a, b| b.cmp(a));

        let show_at = Utc.from_utc_datetime(&today.and_hms_opt(0, 0, 0).expect("valid hms"));
        let hide_at = show_at + chrono::Duration::days(1);

        let mut out = Vec::new();
        for src_year in years {
            let asset_ids = by_year.remove(&src_year).unwrap_or_default();
            if asset_ids.is_empty() {
                continue;
            }
            let dedup_key = format!(
                "on_this_day:{:04}-{:02}-{:02}:{src_year}",
                today.year(),
                today.month(),
                today.day()
            );
            let data = serde_json::json!({
                "year": src_year,
                "yearsAgo": cur_year - src_year,
                "month": today.month(),
                "day": today.day(),
            });
            let mem = upsert_memory_with_assets(
                tx,
                owner_uuid,
                MemoryType::OnThisDay,
                &dedup_key,
                &data,
                now,
                Some(show_at),
                Some(hide_at),
                &asset_ids,
            )
            .await?;
            out.push(mem);
        }

        Ok(out)
    }

    async fn generate_birthdays(
        &self,
        tx: &mut Tx<'_>,
        owner_uuid: Uuid,
        now: DateTime<Utc>,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        let today = now.date_naive();
        let cur_year = today.year();
        let cur_month = today.month() as i32;
        let cur_day = today.day() as i32;

        let people_rows = sqlx::query(
            "SELECT person_group_id, name, birth_date
               FROM person_profiles
              WHERE owner_id = $1
                AND birth_date IS NOT NULL
                AND is_hidden = false
                AND EXTRACT(MONTH FROM birth_date)::int = $2
                AND EXTRACT(DAY FROM birth_date)::int = $3
                AND EXTRACT(YEAR FROM birth_date)::int <= $4",
        )
        .bind(owner_uuid)
        .bind(cur_month)
        .bind(cur_day)
        .bind(cur_year)
        .fetch_all(tx.as_conn())
        .await?;

        let show_at = Utc.from_utc_datetime(&today.and_hms_opt(0, 0, 0).expect("valid hms"));
        let hide_at = show_at + chrono::Duration::days(1);

        let mut out = Vec::new();
        for pr in people_rows {
            let pg_id: Uuid = pr.get("person_group_id");
            let name: String = pr.get("name");
            let birth_date: NaiveDate = pr.get("birth_date");

            let asset_ids: Vec<Uuid> = sqlx::query_scalar(
                "SELECT DISTINCT a.id
                   FROM assets a
                   JOIN asset_faces af ON af.asset_id = a.id
                  WHERE a.owner_id = $1
                    AND a.status = 'active'
                    AND a.deleted_at IS NULL
                    AND a.visibility = 'timeline'
                    AND af.owner_id = $1
                    AND af.person_group_id = $2
                    AND af.deleted_at IS NULL
                    AND af.is_visible = true
                    AND af.asset_visibility = 'timeline'
                    AND af.asset_deleted_at IS NULL
                  ORDER BY a.id ASC
                  LIMIT 100",
            )
            .bind(owner_uuid)
            .bind(pg_id)
            .fetch_all(tx.as_conn())
            .await?;

            if asset_ids.is_empty() {
                continue;
            }

            let dedup_key = format!(
                "birthday:{pg_id}:{:04}-{:02}-{:02}",
                today.year(),
                today.month(),
                today.day()
            );
            let data = serde_json::json!({
                "personId": pg_id,
                "personName": name,
                "age": cur_year - birth_date.year(),
                "birthDate": birth_date,
            });
            let mem = upsert_memory_with_assets(
                tx,
                owner_uuid,
                MemoryType::Birthday,
                &dedup_key,
                &data,
                now,
                Some(show_at),
                Some(hide_at),
                &asset_ids,
            )
            .await?;
            out.push(mem);
        }

        Ok(out)
    }

    async fn generate_trips(
        &self,
        tx: &mut Tx<'_>,
        owner_uuid: Uuid,
        options: &SmartMemoryOptions,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        let rows = sqlx::query(
            "SELECT a.id, a.local_date_time, e.latitude, e.longitude, e.city, e.country
               FROM assets a
               JOIN asset_exif e ON e.asset_id = a.id
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.deleted_at IS NULL
                AND a.visibility = 'timeline'
                AND e.latitude IS NOT NULL
                AND e.longitude IS NOT NULL
              ORDER BY a.local_date_time ASC, a.id ASC",
        )
        .bind(owner_uuid)
        .fetch_all(tx.as_conn())
        .await?;

        if rows.is_empty() {
            return Ok(Vec::new());
        }

        #[derive(Clone)]
        struct GeoAsset {
            id: Uuid,
            ts: DateTime<Utc>,
            lat: f64,
            lon: f64,
            city: Option<String>,
            country: Option<String>,
        }

        let all_geo: Vec<GeoAsset> = rows
            .into_iter()
            .map(|r| GeoAsset {
                id: r.get("id"),
                ts: r.get("local_date_time"),
                lat: r.get("latitude"),
                lon: r.get("longitude"),
                city: r.get("city"),
                country: r.get("country"),
            })
            .collect();

        let (home_lat, home_lon) = match options.home_location {
            Some(loc) => loc,
            None => {
                let mut lats: Vec<f64> = all_geo.iter().map(|g| g.lat).collect();
                let mut lons: Vec<f64> = all_geo.iter().map(|g| g.lon).collect();
                (median_f64(&mut lats), median_f64(&mut lons))
            }
        };

        let away: Vec<GeoAsset> = all_geo
            .into_iter()
            .filter(|g| {
                haversine_km(home_lat, home_lon, g.lat, g.lon)
                    >= options.trip_min_home_distance_km
            })
            .collect();

        if away.len() < options.trip_min_assets {
            return Ok(Vec::new());
        }

        let eps_secs = options.trip_eps_hours.max(1) * 3600;
        let clusters = spatiotemporal_dbscan(
            &away,
            options.trip_min_assets.max(1),
            |a, b| {
                (a.ts - b.ts).num_seconds().abs() <= eps_secs
                    && haversine_km(a.lat, a.lon, b.lat, b.lon) <= options.trip_eps_km
            },
        );

        let mut out = Vec::new();
        for cluster_indices in clusters {
            let mut members: Vec<&GeoAsset> =
                cluster_indices.iter().map(|&i| &away[i]).collect();
            members.sort_by_key(|m| (m.ts, m.id));

            let start_ts = members.first().expect("non-empty").ts;
            let end_ts = members.last().expect("non-empty").ts;
            let center_lat = members.iter().map(|m| m.lat).sum::<f64>() / members.len() as f64;
            let center_lon = members.iter().map(|m| m.lon).sum::<f64>() / members.len() as f64;
            let primary_city = most_common_str(members.iter().filter_map(|m| m.city.as_deref()));
            let primary_country =
                most_common_str(members.iter().filter_map(|m| m.country.as_deref()));

            let mut sig = Sha256::new();
            sig.update(start_ts.format("%Y-%m-%d").to_string().as_bytes());
            sig.update(end_ts.format("%Y-%m-%d").to_string().as_bytes());
            sig.update(format!("{:.1},{:.1}", center_lat, center_lon).as_bytes());
            let sig_hex = hex_prefix(&sig.finalize(), 6);

            let dedup_key = format!(
                "trip:{}:{}:{sig_hex}",
                start_ts.format("%Y-%m-%d"),
                end_ts.format("%Y-%m-%d")
            );
            let data = serde_json::json!({
                "startDate": start_ts,
                "endDate": end_ts,
                "city": primary_city,
                "country": primary_country,
                "centerLat": center_lat,
                "centerLon": center_lon,
                "assetCount": members.len(),
            });
            let asset_ids: Vec<Uuid> = members.iter().map(|m| m.id).collect();
            let mem = upsert_memory_with_assets(
                tx,
                owner_uuid,
                MemoryType::Trip,
                &dedup_key,
                &data,
                start_ts,
                None,
                None,
                &asset_ids,
            )
            .await?;
            out.push(mem);
        }

        Ok(out)
    }

    async fn generate_events(
        &self,
        tx: &mut Tx<'_>,
        owner_uuid: Uuid,
        options: &SmartMemoryOptions,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        let rows = sqlx::query(
            "SELECT a.id, a.local_date_time, e.city, e.country
               FROM assets a
               LEFT JOIN asset_exif e ON e.asset_id = a.id
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.deleted_at IS NULL
                AND a.visibility = 'timeline'
              ORDER BY a.local_date_time ASC, a.id ASC",
        )
        .bind(owner_uuid)
        .fetch_all(tx.as_conn())
        .await?;

        if rows.len() < options.event_min_assets {
            return Ok(Vec::new());
        }

        struct EventAsset {
            id: Uuid,
            ts: DateTime<Utc>,
            city: Option<String>,
            country: Option<String>,
        }

        let items: Vec<EventAsset> = rows
            .into_iter()
            .map(|r| EventAsset {
                id: r.get("id"),
                ts: r.get("local_date_time"),
                city: r.get("city"),
                country: r.get("country"),
            })
            .collect();

        let eps_secs = options.event_eps_hours.max(1) * 3600;
        let clusters = spatiotemporal_dbscan(&items, options.event_min_assets.max(1), |a, b| {
            (a.ts - b.ts).num_seconds().abs() <= eps_secs
        });

        let mut out = Vec::new();
        for cluster_indices in clusters {
            let mut members: Vec<&EventAsset> =
                cluster_indices.iter().map(|&i| &items[i]).collect();
            members.sort_by_key(|m| (m.ts, m.id));

            let start_ts = members.first().expect("non-empty").ts;
            let end_ts = members.last().expect("non-empty").ts;
            let primary_city = most_common_str(members.iter().filter_map(|m| m.city.as_deref()));
            let primary_country =
                most_common_str(members.iter().filter_map(|m| m.country.as_deref()));

            let dedup_key = format!(
                "event:{}:{}",
                start_ts.format("%Y-%m-%dT%H:%M"),
                end_ts.format("%Y-%m-%dT%H:%M")
            );
            let data = serde_json::json!({
                "startDate": start_ts,
                "endDate": end_ts,
                "city": primary_city,
                "country": primary_country,
                "assetCount": members.len(),
            });
            let asset_ids: Vec<Uuid> = members.iter().map(|m| m.id).collect();
            let mem = upsert_memory_with_assets(
                tx,
                owner_uuid,
                MemoryType::Event,
                &dedup_key,
                &data,
                start_ts,
                None,
                None,
                &asset_ids,
            )
            .await?;
            out.push(mem);
        }

        Ok(out)
    }

    async fn generate_people_together(
        &self,
        tx: &mut Tx<'_>,
        owner_uuid: Uuid,
        options: &SmartMemoryOptions,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        let rows = sqlx::query(
            "SELECT af1.person_group_id AS pg1,
                    af2.person_group_id AS pg2,
                    pp1.name AS name1,
                    pp2.name AS name2,
                    array_agg(DISTINCT a.id ORDER BY a.id) AS asset_ids,
                    MAX(a.local_date_time) AS latest_ts
               FROM asset_faces af1
               JOIN asset_faces af2
                 ON af2.asset_id = af1.asset_id
                AND af1.person_group_id < af2.person_group_id
               JOIN assets a ON a.id = af1.asset_id
               JOIN person_profiles pp1
                 ON pp1.person_group_id = af1.person_group_id AND pp1.owner_id = $1
               JOIN person_profiles pp2
                 ON pp2.person_group_id = af2.person_group_id AND pp2.owner_id = $1
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.deleted_at IS NULL
                AND a.visibility = 'timeline'
                AND af1.owner_id = $1
                AND af2.owner_id = $1
                AND af1.deleted_at IS NULL AND af1.is_visible = true
                AND af2.deleted_at IS NULL AND af2.is_visible = true
                AND af1.asset_visibility = 'timeline' AND af1.asset_deleted_at IS NULL
                AND af2.asset_visibility = 'timeline' AND af2.asset_deleted_at IS NULL
                AND pp1.is_hidden = false AND btrim(pp1.name) <> ''
                AND pp2.is_hidden = false AND btrim(pp2.name) <> ''
              GROUP BY af1.person_group_id, af2.person_group_id, pp1.name, pp2.name
             HAVING COUNT(DISTINCT a.id) >= $2
              ORDER BY COUNT(DISTINCT a.id) DESC, af1.person_group_id ASC, af2.person_group_id ASC",
        )
        .bind(owner_uuid)
        .bind(options.people_together_min_assets.max(1) as i64)
        .fetch_all(tx.as_conn())
        .await?;

        let mut out = Vec::new();
        for r in rows {
            let pg1: Uuid = r.get("pg1");
            let pg2: Uuid = r.get("pg2");
            let name1: String = r.get("name1");
            let name2: String = r.get("name2");
            let asset_ids: Vec<Uuid> = r.get("asset_ids");
            let latest_ts: DateTime<Utc> = r.get("latest_ts");

            let dedup_key = format!("people_together:{pg1}:{pg2}");
            let data = serde_json::json!({
                "personIds": [pg1, pg2],
                "personNames": [name1, name2],
                "coOccurrenceCount": asset_ids.len(),
            });
            let mem = upsert_memory_with_assets(
                tx,
                owner_uuid,
                MemoryType::PeopleTogether,
                &dedup_key,
                &data,
                latest_ts,
                None,
                None,
                &asset_ids,
            )
            .await?;
            out.push(mem);
        }

        Ok(out)
    }

    async fn generate_recaps(
        &self,
        tx: &mut Tx<'_>,
        owner_uuid: Uuid,
        now: DateTime<Utc>,
        options: &SmartMemoryOptions,
    ) -> ApiResult<Vec<GeneratedMemorySummary>> {
        let target_year = options.recap_year.unwrap_or_else(|| now.year());

        // Resolve CLIP space for embeddings used in MMR diversity
        let space_id: Option<Uuid> = if let Some(sid) = options.embedding_space_id {
            Some(sid.into_inner())
        } else {
            sqlx::query_scalar(
                "SELECT id FROM embedding_spaces WHERE task = 'clip' AND is_active = true",
            )
            .fetch_optional(tx.as_conn())
            .await?
        };

        // Load candidate assets for target_year (plus December of target_year - 1 for Winter)
        let rows = if let Some(sid) = space_id {
            sqlx::query(
                "SELECT a.id,
                        a.local_date_time,
                        (SELECT MAX(ac.aesthetic_score)
                           FROM asset_captions ac
                          WHERE ac.asset_id = a.id) AS aesthetic_score,
                        (SELECT ae.embedding
                           FROM asset_embeddings ae
                          WHERE ae.asset_id = a.id
                            AND ae.embedding_space_id = $2
                            AND ae.modality = 'image'
                          ORDER BY ae.frame_offset_ms ASC
                          LIMIT 1) AS embedding
                   FROM assets a
                  WHERE a.owner_id = $1
                    AND a.status = 'active'
                    AND a.deleted_at IS NULL
                    AND a.visibility = 'timeline'
                    AND EXTRACT(YEAR FROM a.local_date_time AT TIME ZONE 'UTC')::int IN ($3, $4)
                  ORDER BY a.local_date_time ASC, a.id ASC",
            )
            .bind(owner_uuid)
            .bind(sid)
            .bind(target_year)
            .bind(target_year - 1)
            .fetch_all(tx.as_conn())
            .await?
        } else {
            sqlx::query(
                "SELECT a.id,
                        a.local_date_time,
                        (SELECT MAX(ac.aesthetic_score)
                           FROM asset_captions ac
                          WHERE ac.asset_id = a.id) AS aesthetic_score,
                        NULL::halfvec AS embedding
                   FROM assets a
                  WHERE a.owner_id = $1
                    AND a.status = 'active'
                    AND a.deleted_at IS NULL
                    AND a.visibility = 'timeline'
                    AND EXTRACT(YEAR FROM a.local_date_time AT TIME ZONE 'UTC')::int IN ($2, $3)
                  ORDER BY a.local_date_time ASC, a.id ASC",
            )
            .bind(owner_uuid)
            .bind(target_year)
            .bind(target_year - 1)
            .fetch_all(tx.as_conn())
            .await?
        };

        let candidates: Vec<MmrCandidate> = rows
            .into_iter()
            .map(|r| {
                let emb: Option<HalfVector> = r.get("embedding");
                MmrCandidate {
                    id: r.get("id"),
                    ts: r.get("local_date_time"),
                    aesthetic: r.get::<Option<f32>, _>("aesthetic_score").unwrap_or(0.5),
                    embedding: emb.map(|hv| halfvec_to_f32(&hv)),
                }
            })
            .collect();

        let mut out = Vec::new();
        let min_assets = options.recap_min_assets.max(1);
        let max_assets = options.recap_max_assets.max(1);

        if options.enable_year_in_review {
            let year_cands: Vec<&MmrCandidate> = candidates
                .iter()
                .filter(|c| c.ts.year() == target_year)
                .collect();

            if year_cands.len() >= min_assets {
                let selected = mmr_select(&year_cands, max_assets, options.mmr_lambda);
                let memory_at = Utc
                    .with_ymd_and_hms(target_year, 12, 31, 23, 59, 59)
                    .single()
                    .unwrap_or(now);
                let dedup_key = format!("year_in_review:{target_year}");
                let data = serde_json::json!({
                    "year": target_year,
                    "assetCount": selected.len(),
                });
                let mem = upsert_memory_with_assets(
                    tx,
                    owner_uuid,
                    MemoryType::YearInReview,
                    &dedup_key,
                    &data,
                    memory_at,
                    None,
                    None,
                    &selected,
                )
                .await?;
                out.push(mem);
            }
        }

        if options.enable_season_recap {
            let seasons = [
                ("winter", target_year, 2u32),
                ("spring", target_year, 5u32),
                ("summer", target_year, 8u32),
                ("autumn", target_year, 11u32),
            ];
            for (season_slug, s_year, end_month) in seasons {
                let season_cands: Vec<&MmrCandidate> = candidates
                    .iter()
                    .filter(|c| match season_slug {
                        "winter" => {
                            (c.ts.year() == s_year - 1 && c.ts.month() == 12)
                                || (c.ts.year() == s_year && matches!(c.ts.month(), 1 | 2))
                        }
                        "spring" => c.ts.year() == s_year && matches!(c.ts.month(), 3..=5),
                        "summer" => c.ts.year() == s_year && matches!(c.ts.month(), 6..=8),
                        "autumn" => c.ts.year() == s_year && matches!(c.ts.month(), 9..=11),
                        _ => false,
                    })
                    .collect();

                if season_cands.len() >= min_assets {
                    let selected = mmr_select(&season_cands, max_assets, options.mmr_lambda);
                    let memory_at = Utc
                        .with_ymd_and_hms(s_year, end_month, 28, 12, 0, 0)
                        .single()
                        .unwrap_or(now);
                    let dedup_key = format!("season_recap:{s_year}:{season_slug}");
                    let data = serde_json::json!({
                        "year": s_year,
                        "season": season_slug,
                        "assetCount": selected.len(),
                    });
                    let mem = upsert_memory_with_assets(
                        tx,
                        owner_uuid,
                        MemoryType::SeasonRecap,
                        &dedup_key,
                        &data,
                        memory_at,
                        None,
                        None,
                        &selected,
                    )
                    .await?;
                    out.push(mem);
                }
            }
        }

        Ok(out)
    }
}

struct MmrCandidate {
    id: Uuid,
    ts: DateTime<Utc>,
    aesthetic: f32,
    embedding: Option<Vec<f32>>,
}

/// Maximal Marginal Relevance (MMR) selection balancing `aesthetic_score`
/// against maximum cosine similarity to already-selected items.
fn mmr_select(candidates: &[&MmrCandidate], k: usize, lambda: f32) -> Vec<Uuid> {
    if candidates.is_empty() || k == 0 {
        return Vec::new();
    }

    let max_aes = candidates
        .iter()
        .map(|c| c.aesthetic.max(0.0))
        .fold(1.0_f32, f32::max);

    let norm_rel = |c: &MmrCandidate| -> f32 {
        if max_aes > 1.0 {
            (c.aesthetic.max(0.0) / max_aes).clamp(0.0, 1.0)
        } else {
            c.aesthetic.clamp(0.0, 1.0)
        }
    };

    let mut remaining: Vec<usize> = (0..candidates.len()).collect();
    let mut selected: Vec<usize> = Vec::with_capacity(k.min(candidates.len()));

    // First pick: highest relevance (deterministic tie-break by timestamp, id)
    if let Some((best_pos, _)) = remaining.iter().enumerate().max_by(|&(_, &a), &(_, &b)| {
        norm_rel(candidates[a])
            .total_cmp(&norm_rel(candidates[b]))
            .then_with(|| candidates[b].ts.cmp(&candidates[a].ts))
            .then_with(|| candidates[b].id.cmp(&candidates[a].id))
    }) {
        selected.push(remaining.swap_remove(best_pos));
    }

    while !remaining.is_empty() && selected.len() < k {
        let mut best_pos = 0usize;
        let mut best_mmr = f32::NEG_INFINITY;

        for (pos, &cand_idx) in remaining.iter().enumerate() {
            let cand = candidates[cand_idx];
            let rel = norm_rel(cand);
            let max_sim = selected
                .iter()
                .map(|&sel_idx| {
                    let sel = candidates[sel_idx];
                    match (&cand.embedding, &sel.embedding) {
                        (Some(ea), Some(eb)) => cosine_similarity(ea, eb).max(0.0),
                        _ => 0.0,
                    }
                })
                .fold(0.0_f32, f32::max);

            let mmr = lambda * rel - (1.0 - lambda) * max_sim;
            let better = match mmr.total_cmp(&best_mmr) {
                std::cmp::Ordering::Greater => true,
                std::cmp::Ordering::Equal => {
                    let cur_best = candidates[remaining[best_pos]];
                    (cand.ts, cand.id) < (cur_best.ts, cur_best.id)
                }
                std::cmp::Ordering::Less => false,
            };
            if better {
                best_mmr = mmr;
                best_pos = pos;
            }
        }

        selected.push(remaining.swap_remove(best_pos));
    }

    selected.into_iter().map(|i| candidates[i].id).collect()
}

#[allow(clippy::too_many_arguments)]
async fn upsert_memory_with_assets(
    tx: &mut Tx<'_>,
    owner_uuid: Uuid,
    memory_type: MemoryType,
    dedup_key: &str,
    data: &serde_json::Value,
    memory_at: DateTime<Utc>,
    show_at: Option<DateTime<Utc>>,
    hide_at: Option<DateTime<Utc>>,
    asset_ids: &[Uuid],
) -> ApiResult<GeneratedMemorySummary> {
    let mem_id: Uuid = sqlx::query_scalar(
        "INSERT INTO memories (
            id, owner_id, type, dedup_key, data, memory_at, show_at, hide_at
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
         ON CONFLICT (owner_id, dedup_key) WHERE dedup_key IS NOT NULL AND deleted_at IS NULL
         DO UPDATE SET
            type = EXCLUDED.type,
            data = EXCLUDED.data,
            memory_at = EXCLUDED.memory_at,
            show_at = EXCLUDED.show_at,
            hide_at = EXCLUDED.hide_at
         RETURNING id",
    )
    .bind(Uuid::now_v7())
    .bind(owner_uuid)
    .bind(memory_type.as_str())
    .bind(dedup_key)
    .bind(data)
    .bind(memory_at)
    .bind(show_at)
    .bind(hide_at)
    .fetch_one(tx.as_conn())
    .await?;

    // Replace asset set cleanly on regeneration while preserving idempotent dedup_key
    sqlx::query("DELETE FROM memory_assets WHERE memory_id = $1 AND NOT (asset_id = ANY($2))")
        .bind(mem_id)
        .bind(asset_ids)
        .execute(tx.as_conn())
        .await?;

    for (rank, &aid) in asset_ids.iter().enumerate() {
        sqlx::query(
            "INSERT INTO memory_assets (memory_id, asset_id, rank)
             VALUES ($1, $2, $3)
             ON CONFLICT (memory_id, asset_id) DO UPDATE SET rank = EXCLUDED.rank",
        )
        .bind(mem_id)
        .bind(aid)
        .bind(rank as i16)
        .execute(tx.as_conn())
        .await?;
    }

    Ok(GeneratedMemorySummary {
        id: MemoryId::from_uuid(mem_id),
        memory_type,
        dedup_key: dedup_key.to_string(),
        data: data.clone(),
        asset_ids: asset_ids.iter().copied().map(AssetId::from_uuid).collect(),
    })
}

fn median_f64(vals: &mut [f64]) -> f64 {
    vals.sort_by(f64::total_cmp);
    let n = vals.len();
    if n == 0 {
        return 0.0;
    }
    if n % 2 == 1 {
        vals[n / 2]
    } else {
        (vals[n / 2 - 1] + vals[n / 2]) / 2.0
    }
}

pub(crate) fn haversine_km(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    const EARTH_RADIUS_KM: f64 = 6371.0;
    let dlat = (lat2 - lat1).to_radians();
    let dlon = (lon2 - lon1).to_radians();
    let rlat1 = lat1.to_radians();
    let rlat2 = lat2.to_radians();
    let a = (dlat / 2.0).sin().powi(2) + rlat1.cos() * rlat2.cos() * (dlon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().atan2((1.0 - a).max(0.0).sqrt());
    EARTH_RADIUS_KM * c
}

fn most_common_str<'a>(iter: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut counts: HashMap<&'a str, usize> = HashMap::new();
    for s in iter {
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            *counts.entry(trimmed).or_insert(0) += 1;
        }
    }
    counts
        .into_iter()
        .max_by(|(sa, ca), (sb, cb)| ca.cmp(cb).then_with(|| sb.cmp(sa)))
        .map(|(s, _)| s.to_string())
}

fn hex_prefix(bytes: &[u8], byte_len: usize) -> String {
    bytes
        .iter()
        .take(byte_len)
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn spatiotemporal_dbscan<T, F>(items: &[T], min_pts: usize, is_neighbor: F) -> Vec<Vec<usize>>
where
    F: Fn(&T, &T) -> bool,
{
    let n = items.len();
    if n == 0 {
        return Vec::new();
    }

    let mut labels: Vec<Option<usize>> = vec![None; n];
    let mut clusters: Vec<Vec<usize>> = Vec::new();

    for i in 0..n {
        if labels[i].is_some() {
            continue;
        }
        let neighbors: Vec<usize> = (0..n).filter(|&j| is_neighbor(&items[i], &items[j])).collect();
        if neighbors.len() < min_pts {
            labels[i] = Some(0);
            continue;
        }

        let cid = clusters.len() + 1;
        let mut members = Vec::new();
        labels[i] = Some(cid);
        members.push(i);

        let mut queue: VecDeque<usize> = neighbors.into_iter().filter(|&j| j != i).collect();
        let mut queued: HashSet<usize> = queue.iter().copied().collect();
        queued.insert(i);

        while let Some(q) = queue.pop_front() {
            let prev = labels[q];
            if prev.is_none() || prev == Some(0) {
                labels[q] = Some(cid);
                members.push(q);
            }
            if prev.is_some() {
                continue;
            }
            let q_neighbors: Vec<usize> =
                (0..n).filter(|&j| is_neighbor(&items[q], &items[j])).collect();
            if q_neighbors.len() >= min_pts {
                for nb in q_neighbors {
                    if queued.insert(nb) {
                        queue.push_back(nb);
                    }
                }
            }
        }

        clusters.push(members);
    }

    clusters
}
