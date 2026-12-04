use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use dashmap::DashMap;
use immich_api_core::{generate_token, hash_secret, sha256_bytes, AppState, RateLimiters};
use immich_config::{AppConfig, ConfigHandle, SystemConfigDto};
use immich_core::{
    AccessEvaluator, AlbumId, ApiError, ApiResult, AssetId, AssetIngest, AssetStatus, AssetType,
    AssetVisibility, Clock, ClusterGroupId, DetectedFaceOutput, DomainEvent, EmbeddingSpaceId,
    EventBus, GeoResolver, GrantId, IngestOutcome, MlClient, OcrBoxOutput, Permission, Principal,
    RealtimeHub, ResourceKind, ReverseGeocodeResult, SessionCtx, SessionId, SharedLinkId,
    StagedUpload, StorageBackend, StorageKey, StoredObjectMeta, TimeoutPolicy, UserGroupId, UserId,
    VlmCaptionOutput,
};
use immich_db::{Db, JobQueue, MIGRATOR};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, RwLock};
use tokio::sync::OnceCell;
use uuid::Uuid;

pub const DEFAULT_TEST_DB_URL: &str = "postgres://immich:immich@127.0.0.1:55432/immich";
const TEMPLATE_DB: &str = "immich_rs_test_template";
static TEMPLATE_INIT: OnceCell<()> = OnceCell::const_new();

fn base_db_url() -> String {
    std::env::var("TEST_DATABASE_URL").unwrap_or_else(|_| DEFAULT_TEST_DB_URL.to_string())
}

fn replace_db_name(url: &str, new_db: &str) -> String {
    match url.rfind('/') {
        Some(idx) => format!("{}/{}", &url[..idx], new_db),
        None => format!("{url}/{new_db}"),
    }
}

/// Isolated PostgreSQL 17 + pgvector test database cloned from a migrated template DB.
pub struct TestDb {
    pub db: Db,
    pub db_name: String,
    admin_url: String,
}

impl TestDb {
    pub async fn new() -> Self {
        let base = base_db_url();
        let admin_url = replace_db_name(&base, "postgres");

        // Ensure migrated template DB exists (advisory-lock serialized across concurrent test processes)
        TEMPLATE_INIT
            .get_or_init(|| async {
                let admin_pool = PgPoolOptions::new()
                    .max_connections(2)
                    .connect(&admin_url)
                    .await
                    .expect("connect to postgres admin db");

                let mut lock_conn = admin_pool.acquire().await.expect("acquire admin conn");
                sqlx::query("SELECT pg_advisory_lock(99887766)")
                    .execute(&mut *lock_conn)
                    .await
                    .expect("acquire template lock");

                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)",
                )
                .bind(TEMPLATE_DB)
                .fetch_one(&mut *lock_conn)
                .await
                .expect("check template db");

                if !exists {
                    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {TEMPLATE_DB}")))
                        .execute(&mut *lock_conn)
                        .await
                        .expect("create template db");
                }

                // Always run migrations idempotently in case migrations changed
                let tmpl_url = replace_db_name(&base, TEMPLATE_DB);
                let tmpl_pool = PgPoolOptions::new()
                    .max_connections(2)
                    .connect(&tmpl_url)
                    .await
                    .expect("connect template db");
                MIGRATOR.run(&tmpl_pool).await.expect("migrate template db");
                tmpl_pool.close().await;

                // Ensure zero remaining connections to template DB before cloning
                sqlx::query(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
                )
                .bind(TEMPLATE_DB)
                .execute(&mut *lock_conn)
                .await
                .expect("terminate template conns");

                sqlx::query("SELECT pg_advisory_unlock(99887766)")
                    .execute(&mut *lock_conn)
                    .await
                    .expect("unlock template lock");
                drop(lock_conn);
                admin_pool.close().await;
            })
            .await;

        let db_name = format!("immich_t_{}", Uuid::now_v7().simple());
        let admin_pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&admin_url)
            .await
            .expect("connect admin db for clone");

        // Serialize CREATE DATABASE ... TEMPLATE because PG requires exclusive access to template
        let mut conn = admin_pool.acquire().await.expect("acquire clone conn");
        sqlx::query("SELECT pg_advisory_lock(99887767)")
            .execute(&mut *conn)
            .await
            .expect("clone lock");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {db_name} TEMPLATE {TEMPLATE_DB}")))
            .execute(&mut *conn)
            .await
            .expect("clone template db");
        sqlx::query("SELECT pg_advisory_unlock(99887767)")
            .execute(&mut *conn)
            .await
            .expect("clone unlock");
        drop(conn);
        admin_pool.close().await;

        let test_url = replace_db_name(&base, &db_name);
        let db = Db::connect(&test_url, TimeoutPolicy::default())
            .await
            .expect("connect test db");

        Self {
            db,
            db_name,
            admin_url,
        }
    }

    pub fn pool(&self) -> &PgPool {
        self.db.pool()
    }

    pub async fn cleanup(self) {
        self.db.pool().close().await;
        if let Ok(admin_pool) = PgPoolOptions::new().max_connections(1).connect(&self.admin_url).await {
            let _ = sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()",
            )
            .bind(&self.db_name)
            .execute(&admin_pool)
            .await;
            let _ = sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE IF EXISTS {}", self.db_name)))
                .execute(&admin_pool)
                .await;
            admin_pool.close().await;
        }
    }
}

#[derive(Clone)]
pub struct FakeClock {
    now: Arc<RwLock<DateTime<Utc>>>,
}

impl FakeClock {
    pub fn new(start: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(RwLock::new(start)),
        }
    }

    pub fn now_utc() -> Self {
        Self::new(Utc::now())
    }

    pub fn advance(&self, delta: Duration) {
        let mut guard = self.now.write().expect("clock write");
        *guard += delta;
    }

    pub fn set(&self, ts: DateTime<Utc>) {
        let mut guard = self.now.write().expect("clock write");
        *guard = ts;
    }
}

impl Clock for FakeClock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.read().expect("clock read")
    }
}

#[derive(Clone, Default)]
pub struct MemoryStorage {
    objects: Arc<DashMap<String, Bytes>>,
}

#[async_trait]
impl StorageBackend for MemoryStorage {
    fn backend_name(&self) -> &'static str {
        "memory"
    }

    async fn put_bytes(&self, key: &StorageKey, data: Bytes) -> ApiResult<StoredObjectMeta> {
        let size = data.len() as u64;
        let sha256 = sha256_bytes(&data);
        self.objects.insert(key.as_str().to_string(), data);
        Ok(StoredObjectMeta {
            key: key.clone(),
            size,
            sha256: Some(sha256),
            last_modified: Some(Utc::now()),
        })
    }

    async fn get_bytes(&self, key: &StorageKey) -> ApiResult<Bytes> {
        self.objects
            .get(key.as_str())
            .map(|v| v.clone())
            .ok_or_else(|| ApiError::NotFound(format!("object not found: {}", key.as_str())))
    }

    async fn get_range(&self, key: &StorageKey, range: Range<u64>) -> ApiResult<Bytes> {
        let full = self.get_bytes(key).await?;
        let start = (range.start as usize).min(full.len());
        let end = (range.end as usize).min(full.len());
        Ok(full.slice(start..end))
    }

    async fn head(&self, key: &StorageKey) -> ApiResult<Option<StoredObjectMeta>> {
        Ok(self.objects.get(key.as_str()).map(|v| StoredObjectMeta {
            key: key.clone(),
            size: v.len() as u64,
            sha256: Some(sha256_bytes(&v)),
            last_modified: Some(Utc::now()),
        }))
    }

    async fn delete(&self, key: &StorageKey) -> ApiResult<()> {
        self.objects.remove(key.as_str());
        Ok(())
    }

    async fn copy(&self, from: &StorageKey, to: &StorageKey) -> ApiResult<()> {
        let data = self.get_bytes(from).await?;
        self.objects.insert(to.as_str().to_string(), data);
        Ok(())
    }

    async fn list_prefix(&self, prefix: &str) -> ApiResult<Vec<StoredObjectMeta>> {
        let mut out = Vec::new();
        for entry in self.objects.iter() {
            if entry.key().starts_with(prefix)
                && let Ok(key) = StorageKey::parse(entry.key())
            {
                out.push(StoredObjectMeta {
                    key,
                    size: entry.value().len() as u64,
                    sha256: None,
                    last_modified: Some(Utc::now()),
                });
            }
        }
        Ok(out)
    }
}

/// Deterministic ML client generating unit-norm 512-d vectors from SHA-256 of inputs.
#[derive(Clone, Default)]
pub struct StubMlClient;

impl StubMlClient {
    pub fn deterministic_vec(seed: &[u8], dims: usize) -> Vec<f32> {
        let mut out = Vec::with_capacity(dims);
        let mut counter: u32 = 0;
        while out.len() < dims {
            let mut h = Sha256::new();
            h.update(seed);
            h.update(counter.to_le_bytes());
            let digest = h.finalize();
            for chunk in digest.as_chunks::<4>().0 {
                if out.len() == dims {
                    break;
                }
                let val = i32::from_le_bytes(*chunk) as f32 / (i32::MAX as f32);
                out.push(val);
            }
            counter += 1;
        }
        let norm: f32 = out.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-6);
        for x in &mut out {
            *x /= norm;
        }
        out
    }
}

#[async_trait]
impl MlClient for StubMlClient {
    async fn encode_image(&self, _space_id: EmbeddingSpaceId, image_bytes: Bytes) -> ApiResult<Vec<f32>> {
        Ok(Self::deterministic_vec(&image_bytes, 512))
    }

    async fn encode_text(&self, _space_id: EmbeddingSpaceId, text: &str) -> ApiResult<Vec<f32>> {
        Ok(Self::deterministic_vec(text.as_bytes(), 512))
    }

    async fn detect_faces(&self, image_bytes: Bytes, _min_score: f32) -> ApiResult<Vec<DetectedFaceOutput>> {
        Ok(vec![DetectedFaceOutput {
            x1: 10,
            y1: 10,
            x2: 110,
            y2: 110,
            image_width: 400,
            image_height: 400,
            score: 0.98,
            embedding: Self::deterministic_vec(&image_bytes, 512),
        }])
    }

    async fn extract_ocr(&self, _image_bytes: Bytes, _min_score: f32) -> ApiResult<Vec<OcrBoxOutput>> {
        Ok(vec![])
    }

    async fn generate_caption(&self, _image_bytes: Bytes) -> ApiResult<VlmCaptionOutput> {
        Ok(VlmCaptionOutput {
            caption: "A stub test photograph".into(),
            detailed_description: "Deterministic caption produced by StubMlClient".into(),
            scene_tags: vec!["test".into(), "photo".into()],
            mood: Some("neutral".into()),
            aesthetic_score: Some(0.75),
        })
    }
}

#[derive(Clone, Default)]
pub struct StubGeoResolver;

#[async_trait]
impl GeoResolver for StubGeoResolver {
    async fn reverse_geocode(&self, lat: f64, lon: f64) -> ApiResult<Option<ReverseGeocodeResult>> {
        Ok(Some(ReverseGeocodeResult {
            formatted_address: Some(format!("123 Test St, Oslo ({lat:.3}, {lon:.3})")),
            house_number: Some("123".into()),
            street: Some("Test St".into()),
            neighbourhood: Some("Sentrum".into()),
            city: Some("Oslo".into()),
            state: Some("Oslo".into()),
            postcode: Some("0150".into()),
            country: Some("Norway".into()),
            country_code: Some("NO".into()),
            poi_id: None,
            poi_name: Some("Oslo Opera House".into()),
            poi_category: Some("landmark".into()),
            confidence: 0.95,
            dataset_version: Some("stub-v1".into()),
        }))
    }
}

#[derive(Clone, Default)]
pub struct NoopRealtimeHub;

#[async_trait]
impl RealtimeHub for NoopRealtimeHub {
    async fn emit_to_user(&self, _user_id: UserId, _event: &str, _payload: serde_json::Value) -> ApiResult<()> {
        Ok(())
    }
    async fn broadcast(&self, _event: &str, _payload: serde_json::Value) -> ApiResult<()> {
        Ok(())
    }
}

#[derive(Clone, Default)]
pub struct RecordingEventBus {
    pub events: Arc<RwLock<Vec<DomainEvent>>>,
}

#[async_trait]
impl EventBus for RecordingEventBus {
    async fn publish(&self, event: DomainEvent) -> ApiResult<()> {
        self.events.write().expect("events lock").push(event);
        Ok(())
    }
}

/// Minimal test AccessEvaluator checking direct ownership + album grants (replaced by `immich-sharing` in production).
#[derive(Clone)]
pub struct BasicDbAccessEvaluator {
    db: Db,
}

impl BasicDbAccessEvaluator {
    pub fn new(db: Db) -> Self {
        Self { db }
    }
}

#[async_trait]
impl AccessEvaluator for BasicDbAccessEvaluator {
    async fn allowed_ids(
        &self,
        principal: &Principal,
        kind: ResourceKind,
        _permission: Permission,
        ids: &[Uuid],
    ) -> ApiResult<HashSet<Uuid>> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let uid = principal.user_id.into_inner();
        let rows: Vec<Uuid> = match kind {
            ResourceKind::Asset => {
                sqlx::query_scalar(
                    "SELECT id FROM assets WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted' AND visibility <> 'locked'",
                )
                .bind(ids)
                .bind(uid)
                .fetch_all(self.db.pool())
                .await?
            }
            ResourceKind::Album => {
                sqlx::query_scalar(
                    "SELECT DISTINCT album_id FROM v_album_users WHERE user_id = $1 AND album_id = ANY($2)",
                )
                .bind(uid)
                .bind(ids)
                .fetch_all(self.db.pool())
                .await?
            }
            _ => Vec::new(),
        };
        Ok(rows.into_iter().collect())
    }
}

/// Minimal reference AssetIngest used in Phase 0 / testkit before `immich-assets` is wired in.
#[derive(Clone)]
pub struct BasicAssetIngest {
    db: Db,
}

impl BasicAssetIngest {
    pub fn new(db: Db) -> Self {
        Self { db }
    }
}

#[async_trait]
impl AssetIngest for BasicAssetIngest {
    async fn ingest(&self, principal: &Principal, staged: StagedUpload) -> ApiResult<IngestOutcome> {
        let mut tx = self.db.begin().await?;
        let existing: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM assets WHERE owner_id = $1 AND checksum_sha1 = $2 AND library_id IS NOT DISTINCT FROM $3 AND status <> 'deleted'",
        )
        .bind(principal.user_id.into_inner())
        .bind(&staged.checksum_sha1)
        .bind(staged.library_id.map(|l| l.into_inner()))
        .fetch_optional(tx.as_conn())
        .await?;

        if let Some(id) = existing {
            return Ok(IngestOutcome {
                id: AssetId::from_uuid(id),
                status: "duplicate".into(),
            });
        }

        let id = AssetId::new();
        sqlx::query(
            "INSERT INTO assets (
                id, owner_id, library_id, type, status, visibility,
                original_path, original_file_name, device_asset_id, device_id,
                checksum_sha1, checksum_sha256, file_size_in_bytes, is_favorite,
                duration_ms, live_photo_video_id, file_created_at, file_modified_at, local_date_time
             ) VALUES ($1,$2,$3,$4,'active','timeline',$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$15)",
        )
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .bind(staged.library_id.map(|l| l.into_inner()))
        .bind(staged.asset_type.as_str())
        .bind(staged.storage_key.as_str())
        .bind(&staged.original_file_name)
        .bind(&staged.device_asset_id)
        .bind(&staged.device_id)
        .bind(&staged.checksum_sha1)
        .bind(&staged.checksum_sha256)
        .bind(staged.file_size_in_bytes)
        .bind(staged.is_favorite)
        .bind(staged.duration_ms)
        .bind(staged.live_photo_video_id.map(|v| v.into_inner()))
        .bind(staged.file_created_at)
        .bind(staged.file_modified_at)
        .execute(tx.as_conn())
        .await?;

        sqlx::query("INSERT INTO asset_exif (asset_id, file_size_in_bytes) VALUES ($1, $2)")
            .bind(id.into_inner())
            .bind(staged.file_size_in_bytes)
            .execute(tx.as_conn())
            .await?;

        tx.commit().await?;
        Ok(IngestOutcome {
            id,
            status: "created".into(),
        })
    }
}

pub fn make_test_state(test_db: &TestDb) -> AppState {
    let app_cfg = AppConfig::default();
    let rate_limits = RateLimiters::new(&app_cfg.rate_limits);
    let config = ConfigHandle::new(app_cfg, SystemConfigDto::default());
    let db = test_db.db.clone();
    AppState {
        jobs: JobQueue::new(db.clone()),
        access: Arc::new(BasicDbAccessEvaluator::new(db.clone())),
        ingest: Arc::new(BasicAssetIngest::new(db.clone())),
        db,
        config,
        clock: Arc::new(FakeClock::now_utc()),
        rate_limits,
        storage: Arc::new(MemoryStorage::default()),
        ml: Arc::new(StubMlClient),
        geo: Arc::new(StubGeoResolver),
        realtime: Arc::new(NoopRealtimeHub),
        events: Arc::new(RecordingEventBus::default()),
        legacy_bridge: None,
    }
}

// ---------- Entity Factory Helpers ----------

#[derive(Debug, Clone)]
pub struct TestUser {
    pub id: UserId,
    pub cluster_group_id: ClusterGroupId,
    pub email: String,
    pub is_admin: bool,
}

impl TestUser {
    pub fn principal(&self, elevated: bool, now: DateTime<Utc>) -> Principal {
        Principal {
            user_id: self.id,
            cluster_group_id: self.cluster_group_id,
            is_admin: self.is_admin,
            is_service_principal: false,
            session: Some(SessionCtx {
                id: SessionId::new(),
                pin_expires_at: if elevated {
                    Some(now + Duration::minutes(30))
                } else {
                    None
                },
                is_pending_sync_reset: false,
            }),
            api_key: None,
            shared_link: None,
        }
    }
}

pub async fn create_cluster_group(db: &Db, name: Option<&str>) -> ClusterGroupId {
    let id = ClusterGroupId::new();
    sqlx::query("INSERT INTO cluster_groups (id, name) VALUES ($1, $2)")
        .bind(id.into_inner())
        .bind(name)
        .execute(db.pool())
        .await
        .expect("insert cluster_group");
    id
}

pub async fn create_user(
    db: &Db,
    email: &str,
    password: &str,
    is_admin: bool,
    cluster_group_id: Option<ClusterGroupId>,
) -> TestUser {
    let cg_id = match cluster_group_id {
        Some(id) => id,
        None => create_cluster_group(db, None).await,
    };
    let uid = UserId::new();
    let pw_hash = hash_secret(password).expect("hash password");
    sqlx::query(
        "INSERT INTO users (id, email, password_hash, name, is_admin, should_change_password, cluster_group_id)
         VALUES ($1, $2, $3, $4, $5, false, $6)",
    )
    .bind(uid.into_inner())
    .bind(email)
    .bind(pw_hash)
    .bind(email)
    .bind(is_admin)
    .bind(cg_id.into_inner())
    .execute(db.pool())
    .await
    .expect("insert user");

    TestUser {
        id: uid,
        cluster_group_id: cg_id,
        email: email.to_string(),
        is_admin,
    }
}

pub async fn create_session_token(db: &Db, user_id: UserId, pin_expires_at: Option<DateTime<Utc>>) -> (SessionId, String) {
    let sid = SessionId::new();
    let raw = generate_token();
    let hash = sha256_bytes(raw.as_bytes());
    sqlx::query(
        "INSERT INTO sessions (id, user_id, token_hash, device_type, device_os, pin_expires_at)
         VALUES ($1, $2, $3, 'test', 'rust', $4)",
    )
    .bind(sid.into_inner())
    .bind(user_id.into_inner())
    .bind(hash)
    .bind(pin_expires_at)
    .execute(db.pool())
    .await
    .expect("insert session");
    (sid, raw)
}

pub async fn create_asset(db: &Db, owner_id: UserId, file_name: &str, visibility: AssetVisibility) -> AssetId {
    let aid = AssetId::new();
    let mut sha1 = Sha1::new();
    sha1.update(aid.into_inner().as_bytes());
    sha1.update(file_name.as_bytes());
    let checksum = sha1.finalize().to_vec();

    sqlx::query(
        "INSERT INTO assets (id, owner_id, type, status, visibility, original_path, original_file_name, checksum_sha1, file_size_in_bytes)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 1024)",
    )
    .bind(aid.into_inner())
    .bind(owner_id.into_inner())
    .bind(AssetType::Image.as_str())
    .bind(AssetStatus::Active.as_str())
    .bind(visibility.as_str())
    .bind(format!("upload/{}/{file_name}", owner_id))
    .bind(file_name)
    .bind(checksum)
    .execute(db.pool())
    .await
    .expect("insert asset");

    sqlx::query("INSERT INTO asset_exif (asset_id, file_size_in_bytes) VALUES ($1, 1024)")
        .bind(aid.into_inner())
        .execute(db.pool())
        .await
        .expect("insert asset_exif");

    aid
}

pub async fn create_album(db: &Db, owner_id: UserId, name: &str) -> AlbumId {
    let id = AlbumId::new();
    sqlx::query("INSERT INTO albums (id, owner_id, album_name) VALUES ($1, $2, $3)")
        .bind(id.into_inner())
        .bind(owner_id.into_inner())
        .bind(name)
        .execute(db.pool())
        .await
        .expect("insert album");
    id
}

pub async fn create_user_group(db: &Db, owner_id: UserId, name: &str) -> UserGroupId {
    let id = UserGroupId::new();
    sqlx::query("INSERT INTO user_groups (id, name, owner_id) VALUES ($1, $2, $3)")
        .bind(id.into_inner())
        .bind(name)
        .bind(owner_id.into_inner())
        .execute(db.pool())
        .await
        .expect("insert user_group");
    id
}

pub async fn add_user_to_group(db: &Db, group_id: UserGroupId, user_id: UserId) {
    sqlx::query("INSERT INTO user_group_members (group_id, user_id, role) VALUES ($1, $2, 'member')")
        .bind(group_id.into_inner())
        .bind(user_id.into_inner())
        .execute(db.pool())
        .await
        .expect("insert group member");
}

pub async fn grant_album_to_user(db: &Db, album_id: AlbumId, grantee: UserId, granted_by: UserId) -> GrantId {
    let id = GrantId::new();
    sqlx::query(
        "INSERT INTO resource_grants (id, album_id, grantee_user_id, role, granted_by_id) VALUES ($1, $2, $3, 'viewer', $4)",
    )
    .bind(id.into_inner())
    .bind(album_id.into_inner())
    .bind(grantee.into_inner())
    .bind(granted_by.into_inner())
    .execute(db.pool())
    .await
    .expect("grant album to user");
    id
}

pub async fn grant_album_to_group(db: &Db, album_id: AlbumId, group_id: UserGroupId, granted_by: UserId) -> GrantId {
    let id = GrantId::new();
    sqlx::query(
        "INSERT INTO resource_grants (id, album_id, grantee_group_id, role, granted_by_id) VALUES ($1, $2, $3, 'viewer', $4)",
    )
    .bind(id.into_inner())
    .bind(album_id.into_inner())
    .bind(group_id.into_inner())
    .bind(granted_by.into_inner())
    .execute(db.pool())
    .await
    .expect("grant album to group");
    id
}

pub async fn create_partner(db: &Db, shared_by: UserId, shared_with: UserId, in_timeline: bool) {
    sqlx::query(
        "INSERT INTO resource_grants (partner_owner_id, grantee_user_id, role, granted_by_id) VALUES ($1, $2, 'viewer', $1)",
    )
    .bind(shared_by.into_inner())
    .bind(shared_with.into_inner())
    .execute(db.pool())
    .await
    .expect("insert partner grant");

    sqlx::query(
        "INSERT INTO partner_preferences (shared_by_id, shared_with_id, in_timeline) VALUES ($1, $2, $3)",
    )
    .bind(shared_by.into_inner())
    .bind(shared_with.into_inner())
    .bind(in_timeline)
    .execute(db.pool())
    .await
    .expect("insert partner_preferences");
}

pub async fn create_album_shared_link(db: &Db, owner_id: UserId, album_id: AlbumId) -> (SharedLinkId, String) {
    let id = SharedLinkId::new();
    let key_bytes = sha256_bytes(id.into_inner().as_bytes());
    let key_hex = hex::encode(&key_bytes);
    sqlx::query(
        "INSERT INTO shared_links (id, user_id, key, type, album_id, allow_download, show_exif)
         VALUES ($1, $2, $3, 'ALBUM', $4, true, true)",
    )
    .bind(id.into_inner())
    .bind(owner_id.into_inner())
    .bind(&key_bytes)
    .bind(album_id.into_inner())
    .execute(db.pool())
    .await
    .expect("insert shared_link");
    (id, key_hex)
}

/// Run `EXPLAIN (FORMAT TEXT)` on a SQL statement to assert index usage in tests.
pub async fn explain_sql(db: &Db, sql: &str) -> String {
    let rows: Vec<(String,)> = sqlx::query_as(sqlx::AssertSqlSafe(format!("EXPLAIN (FORMAT TEXT) {sql}")))
        .fetch_all(db.pool())
        .await
        .expect("explain sql");
    rows.into_iter().map(|(line,)| line).collect::<Vec<_>>().join("\n")
}
