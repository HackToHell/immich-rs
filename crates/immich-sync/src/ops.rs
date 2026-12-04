use chrono::{DateTime, Utc};
use immich_core::{ApiError, ApiResult};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::{Duration, Instant};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use uuid::Uuid;

const MAINTENANCE_METADATA_KEY: &str = "maintenance-mode";
const MAINTENANCE_TOKEN_KEY: &str = "maintenance-token";
const DEFAULT_BACKUP_TIMEOUT: Duration = Duration::from_secs(300);
const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Strict allowlist validator for database backup filenames (rejects path traversal and unsafe characters).
pub fn validate_backup_filename(filename: &str) -> ApiResult<()> {
    if filename.is_empty() || filename.len() > 255 {
        return Err(ApiError::BadRequest(format!(
            "invalid backup filename length: {filename}"
        )));
    }
    if filename.contains('/')
        || filename.contains('\\')
        || filename.contains('\0')
        || filename.contains("..")
    {
        return Err(ApiError::BadRequest(format!(
            "path traversal in backup filename: {filename}"
        )));
    }
    if filename.starts_with('.') || filename.starts_with('-') {
        return Err(ApiError::BadRequest(format!(
            "invalid leading character in backup filename: {filename}"
        )));
    }
    if !filename
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b'_')
    {
        return Err(ApiError::BadRequest(format!(
            "disallowed characters in backup filename: {filename}"
        )));
    }

    let stem = if let Some(s) = filename.strip_suffix(".sql.gz") {
        s
    } else if let Some(s) = filename.strip_suffix(".sql") {
        s
    } else {
        return Err(ApiError::BadRequest(format!(
            "backup filename must end with .sql or .sql.gz: {filename}"
        )));
    };

    if stem.is_empty() || stem.ends_with('.') {
        return Err(ApiError::BadRequest(format!(
            "invalid backup filename stem: {filename}"
        )));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseBackupDto {
    pub filename: String,
    pub filesize: i64,
    pub timezone: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseBackupListResponseDto {
    pub backups: Vec<DatabaseBackupDto>,
}

/// Manages PostgreSQL backups via `pg_dump` / `pg_restore` with `kill_on_drop(true)`,
/// progress/idle timeouts, SHA-256 verification, and `database_backups` registry persistence.
#[derive(Clone)]
pub struct DatabaseBackupService {
    db: Db,
    backup_dir: PathBuf,
    database_url: String,
    pg_dump_bin: String,
    pg_restore_bin: String,
    psql_bin: String,
    total_timeout: Duration,
    idle_timeout: Duration,
}

impl DatabaseBackupService {
    pub fn new(db: Db, backup_dir: PathBuf, database_url: impl Into<String>) -> Self {
        Self {
            db,
            backup_dir,
            database_url: database_url.into(),
            pg_dump_bin: "pg_dump".to_string(),
            pg_restore_bin: "pg_restore".to_string(),
            psql_bin: "psql".to_string(),
            total_timeout: DEFAULT_BACKUP_TIMEOUT,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
        }
    }

    pub fn with_binaries(
        mut self,
        pg_dump_bin: impl Into<String>,
        pg_restore_bin: impl Into<String>,
        psql_bin: impl Into<String>,
    ) -> Self {
        self.pg_dump_bin = pg_dump_bin.into();
        self.pg_restore_bin = pg_restore_bin.into();
        self.psql_bin = psql_bin.into();
        self
    }

    pub fn with_timeouts(mut self, total_timeout: Duration, idle_timeout: Duration) -> Self {
        self.total_timeout = total_timeout;
        self.idle_timeout = idle_timeout;
        self
    }

    pub fn backup_dir(&self) -> &Path {
        &self.backup_dir
    }

    pub async fn list_backups(&self) -> ApiResult<Vec<DatabaseBackupDto>> {
        let rows = sqlx::query(
            "SELECT filename, file_size_in_bytes, created_at
               FROM database_backups
              ORDER BY created_at DESC, filename DESC",
        )
        .fetch_all(self.db.pool())
        .await?;

        let tz = local_timezone_label();
        Ok(rows
            .into_iter()
            .map(|r| DatabaseBackupDto {
                filename: r.get("filename"),
                filesize: r.get("file_size_in_bytes"),
                timezone: tz.clone(),
            })
            .collect())
    }

    pub async fn list_backups_response(&self) -> ApiResult<DatabaseBackupListResponseDto> {
        Ok(DatabaseBackupListResponseDto {
            backups: self.list_backups().await?,
        })
    }

    pub async fn get_backup_path(&self, filename: &str) -> ApiResult<PathBuf> {
        validate_backup_filename(filename)?;
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM database_backups WHERE filename = $1)",
        )
        .bind(filename)
        .fetch_one(self.db.pool())
        .await?;

        let path = self.backup_dir.join(filename);
        if !exists || !tokio::fs::try_exists(&path).await.unwrap_or(false) {
            return Err(ApiError::NotFound(format!(
                "database backup not found: {filename}"
            )));
        }
        Ok(path)
    }

    pub async fn create_backup(&self, keep_last_amount: u32) -> ApiResult<DatabaseBackupDto> {
        tokio::fs::create_dir_all(&self.backup_dir)
            .await
            .map_err(|e| {
                ApiError::Internal(format!(
                    "failed to create backup dir {}: {e}",
                    self.backup_dir.display()
                ))
            })?;

        let ts = Utc::now().format("%Y%m%dT%H%M%S");
        let suffix = &Uuid::now_v7().simple().to_string()[..8];
        let filename = format!(
            "immich-db-backup-{ts}-{suffix}-v{}-pg17.sql",
            env!("CARGO_PKG_VERSION")
        );
        validate_backup_filename(&filename)?;

        let tmp_name = format!(".tmp-{}-{filename}", Uuid::now_v7().simple());
        let tmp_path = self.backup_dir.join(&tmp_name);
        let final_path = self.backup_dir.join(&filename);

        let mut cmd = Command::new(&self.pg_dump_bin);
        cmd.kill_on_drop(true)
            .env("PGCONNECT_TIMEOUT", "10")
            .arg("--no-password")
            .arg("--format=plain")
            .arg("--clean")
            .arg("--if-exists")
            .arg("--no-owner")
            .arg("--no-acl")
            .arg("--file")
            .arg(&tmp_path)
            .arg(&self.database_url)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        let mut child = cmd.spawn().map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                ApiError::ServiceUnavailable(format!(
                    "pg_dump binary '{}' not found; install postgresql-client to create backups",
                    self.pg_dump_bin
                ))
            } else {
                ApiError::Internal(format!("failed to spawn pg_dump '{}': {e}", self.pg_dump_bin))
            }
        })?;

        let wait_res = wait_with_progress_timeout(
            &mut child,
            Some(&tmp_path),
            self.total_timeout,
            self.idle_timeout,
            "pg_dump",
        )
        .await;

        if let Err(err) = wait_res {
            let _ = child.kill().await;
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(err);
        }

        let status = wait_res?;
        if !status.success() {
            let mut stderr_buf = String::new();
            if let Some(mut stderr) = child.stderr.take() {
                let _ = stderr.read_to_string(&mut stderr_buf).await;
            }
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(ApiError::Internal(format!(
                "pg_dump failed with status {status}: {}",
                stderr_buf.trim()
            )));
        }

        let (size, sha256) = hash_and_verify_nonempty_file(&tmp_path).await.inspect_err(|_| {
            let tmp = tmp_path.clone();
            tokio::spawn(async move {
                let _ = tokio::fs::remove_file(tmp).await;
            });
        })?;

        tokio::fs::rename(&tmp_path, &final_path).await.map_err(|e| {
            ApiError::Internal(format!("failed to finalize backup file {filename}: {e}"))
        })?;

        sqlx::query(
            "INSERT INTO database_backups (filename, file_size_in_bytes, sha256)
             VALUES ($1, $2, $3)
             ON CONFLICT (filename)
             DO UPDATE SET file_size_in_bytes = EXCLUDED.file_size_in_bytes, sha256 = EXCLUDED.sha256",
        )
        .bind(&filename)
        .bind(size)
        .bind(&sha256)
        .execute(self.db.pool())
        .await?;

        if keep_last_amount > 0 {
            self.prune_old_backups(keep_last_amount).await?;
        }

        Ok(DatabaseBackupDto {
            filename,
            filesize: size,
            timezone: local_timezone_label(),
        })
    }

    pub async fn register_uploaded_backup(
        &self,
        filename: &str,
        data: &[u8],
    ) -> ApiResult<DatabaseBackupDto> {
        validate_backup_filename(filename)?;
        if data.is_empty() {
            return Err(ApiError::BadRequest(
                "uploaded database backup cannot be empty".into(),
            ));
        }

        tokio::fs::create_dir_all(&self.backup_dir)
            .await
            .map_err(|e| {
                ApiError::Internal(format!(
                    "failed to create backup dir {}: {e}",
                    self.backup_dir.display()
                ))
            })?;

        let sha256 = Sha256::digest(data).to_vec();
        let size = data.len() as i64;
        let tmp_path = self
            .backup_dir
            .join(format!(".upload-{}-{filename}", Uuid::now_v7().simple()));
        let final_path = self.backup_dir.join(filename);

        tokio::fs::write(&tmp_path, data).await.map_err(|e| {
            ApiError::Internal(format!("failed to write uploaded backup {filename}: {e}"))
        })?;
        tokio::fs::rename(&tmp_path, &final_path).await.map_err(|e| {
            ApiError::Internal(format!("failed to finalize uploaded backup {filename}: {e}"))
        })?;

        sqlx::query(
            "INSERT INTO database_backups (filename, file_size_in_bytes, sha256)
             VALUES ($1, $2, $3)
             ON CONFLICT (filename)
             DO UPDATE SET file_size_in_bytes = EXCLUDED.file_size_in_bytes, sha256 = EXCLUDED.sha256",
        )
        .bind(filename)
        .bind(size)
        .bind(&sha256)
        .execute(self.db.pool())
        .await?;

        Ok(DatabaseBackupDto {
            filename: filename.to_string(),
            filesize: size,
            timezone: local_timezone_label(),
        })
    }

    pub async fn delete_backup(&self, filename: &str) -> ApiResult<()> {
        validate_backup_filename(filename)?;
        sqlx::query("DELETE FROM database_backups WHERE filename = $1")
            .bind(filename)
            .execute(self.db.pool())
            .await?;

        let path = self.backup_dir.join(filename);
        match tokio::fs::remove_file(&path).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(ApiError::Internal(format!(
                "failed to remove backup file {filename}: {e}"
            ))),
        }
    }

    pub async fn delete_backups(&self, filenames: &[String]) -> ApiResult<()> {
        for name in filenames {
            validate_backup_filename(name)?;
        }
        for name in filenames {
            self.delete_backup(name).await?;
        }
        Ok(())
    }

    pub async fn restore_backup(&self, filename: &str) -> ApiResult<()> {
        validate_backup_filename(filename)?;
        let row = sqlx::query(
            "SELECT sha256 FROM database_backups WHERE filename = $1",
        )
        .bind(filename)
        .fetch_optional(self.db.pool())
        .await?;

        let path = self.backup_dir.join(filename);
        if !tokio::fs::try_exists(&path).await.unwrap_or(false) {
            return Err(ApiError::NotFound(format!(
                "backup file not found on disk: {filename}"
            )));
        }

        let (_size, actual_sha256) = hash_and_verify_nonempty_file(&path).await?;
        if let Some(r) = row
            && let Some(expected_sha256) = r.get::<Option<Vec<u8>>, _>("sha256")
            && !constant_time_eq(&expected_sha256, &actual_sha256)
        {
            return Err(ApiError::BadRequest(format!(
                "backup checksum verification failed for {filename}"
            )));
        }

        let is_plain_sql = filename.ends_with(".sql");
        let bin = if is_plain_sql {
            &self.psql_bin
        } else {
            &self.pg_restore_bin
        };

        let mut cmd = Command::new(bin);
        cmd.kill_on_drop(true)
            .env("PGCONNECT_TIMEOUT", "10")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());

        if is_plain_sql {
            cmd.arg("--no-password")
                .arg("--single-transaction")
                .arg("-v")
                .arg("ON_ERROR_STOP=1")
                .arg("--file")
                .arg(&path)
                .arg(&self.database_url);
        } else {
            cmd.arg("--no-password")
                .arg("--single-transaction")
                .arg("--clean")
                .arg("--if-exists")
                .arg("--dbname")
                .arg(&self.database_url)
                .arg(&path);
        }

        let mut child = cmd.spawn().map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                ApiError::ServiceUnavailable(format!(
                    "restore binary '{bin}' not found; install postgresql-client"
                ))
            } else {
                ApiError::Internal(format!("failed to spawn {bin}: {e}"))
            }
        })?;

        let status = wait_with_progress_timeout(
            &mut child,
            None,
            self.total_timeout,
            self.idle_timeout,
            bin,
        )
        .await?;

        if !status.success() {
            let mut stderr_buf = String::new();
            if let Some(mut stderr) = child.stderr.take() {
                let _ = stderr.read_to_string(&mut stderr_buf).await;
            }
            return Err(ApiError::Internal(format!(
                "{bin} failed with status {status}: {}",
                stderr_buf.trim()
            )));
        }
        Ok(())
    }

    async fn prune_old_backups(&self, keep_last_amount: u32) -> ApiResult<()> {
        let stale: Vec<String> = sqlx::query_scalar(
            "SELECT filename
               FROM database_backups
              ORDER BY created_at DESC, filename DESC
              OFFSET $1",
        )
        .bind(keep_last_amount as i64)
        .fetch_all(self.db.pool())
        .await?;

        for filename in stale {
            self.delete_backup(&filename).await?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceAction {
    Start,
    End,
    SelectDatabaseRestore,
    RestoreDatabase,
    Rollback,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceStatusResponseDto {
    pub active: bool,
    pub action: MaintenanceAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SetMaintenanceModeDto {
    pub action: Option<MaintenanceAction>,
    pub restore_backup_filename: Option<String>,
    pub rollback_repository_id: Option<String>,
    pub rollback_snapshot_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceDetectInstallStorageFolderDto {
    pub folder: String,
    pub files: i64,
    pub readable: bool,
    pub writable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceDetectInstallResponseDto {
    pub storage: Vec<MaintenanceDetectInstallStorageFolderDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StoredMaintenanceState {
    active: bool,
    action: MaintenanceAction,
    task: Option<String>,
    progress: Option<i64>,
    error: Option<String>,
    restore_backup_filename: Option<String>,
    rollback_repository_id: Option<String>,
    rollback_snapshot_id: Option<String>,
    updated_at: DateTime<Utc>,
}

impl Default for StoredMaintenanceState {
    fn default() -> Self {
        Self {
            active: false,
            action: MaintenanceAction::End,
            task: None,
            progress: None,
            error: None,
            restore_backup_filename: None,
            rollback_repository_id: None,
            rollback_snapshot_id: None,
            updated_at: Utc::now(),
        }
    }
}

impl From<StoredMaintenanceState> for MaintenanceStatusResponseDto {
    fn from(s: StoredMaintenanceState) -> Self {
        Self {
            active: s.active,
            action: s.action,
            task: s.task,
            progress: s.progress,
            error: s.error,
        }
    }
}

/// Manages Immich maintenance mode state in `system_metadata ('maintenance-mode')`,
/// maintenance tokens, and prior installation storage detection.
#[derive(Clone)]
pub struct MaintenanceService {
    db: Db,
    media_location: PathBuf,
}

impl MaintenanceService {
    pub fn new(db: Db, media_location: PathBuf) -> Self {
        Self { db, media_location }
    }

    pub async fn get_status(&self) -> ApiResult<MaintenanceStatusResponseDto> {
        let state = self.load_state().await?;
        Ok(state.into())
    }

    pub async fn set_mode(
        &self,
        action: MaintenanceAction,
        restore_backup_filename: Option<String>,
        rollback_repository_id: Option<String>,
        rollback_snapshot_id: Option<String>,
    ) -> ApiResult<MaintenanceStatusResponseDto> {
        let prev = self.load_state().await?;

        let next = match action {
            MaintenanceAction::Start => StoredMaintenanceState {
                active: true,
                action: MaintenanceAction::Start,
                task: Some("Maintenance mode active".into()),
                progress: None,
                error: None,
                restore_backup_filename: prev.restore_backup_filename,
                rollback_repository_id: None,
                rollback_snapshot_id: None,
                updated_at: Utc::now(),
            },
            MaintenanceAction::End => StoredMaintenanceState {
                active: false,
                action: MaintenanceAction::End,
                task: None,
                progress: None,
                error: None,
                restore_backup_filename: None,
                rollback_repository_id: None,
                rollback_snapshot_id: None,
                updated_at: Utc::now(),
            },
            MaintenanceAction::SelectDatabaseRestore => {
                let filename = restore_backup_filename.ok_or_else(|| {
                    ApiError::BadRequest(
                        "restoreBackupFilename is required for select_database_restore".into(),
                    )
                })?;
                validate_backup_filename(&filename)?;
                StoredMaintenanceState {
                    active: true,
                    action: MaintenanceAction::SelectDatabaseRestore,
                    task: Some(format!("Selected database backup {filename}")),
                    progress: Some(0),
                    error: None,
                    restore_backup_filename: Some(filename),
                    rollback_repository_id: None,
                    rollback_snapshot_id: None,
                    updated_at: Utc::now(),
                }
            }
            MaintenanceAction::RestoreDatabase => {
                let filename = restore_backup_filename
                    .or(prev.restore_backup_filename)
                    .ok_or_else(|| {
                        ApiError::BadRequest(
                            "no backup filename selected for restore_database".into(),
                        )
                    })?;
                validate_backup_filename(&filename)?;
                StoredMaintenanceState {
                    active: true,
                    action: MaintenanceAction::RestoreDatabase,
                    task: Some(format!("Restoring database from {filename}")),
                    progress: Some(0),
                    error: None,
                    restore_backup_filename: Some(filename),
                    rollback_repository_id: None,
                    rollback_snapshot_id: None,
                    updated_at: Utc::now(),
                }
            }
            MaintenanceAction::Rollback => StoredMaintenanceState {
                active: true,
                action: MaintenanceAction::Rollback,
                task: Some("Rolling back database".into()),
                progress: Some(0),
                error: None,
                restore_backup_filename: None,
                rollback_repository_id,
                rollback_snapshot_id,
                updated_at: Utc::now(),
            },
        };

        self.save_state(&next).await?;
        Ok(next.into())
    }

    pub async fn issue_maintenance_token(&self, username: &str) -> ApiResult<String> {
        let token = format!(
            "{}{}",
            Uuid::now_v7().simple(),
            Uuid::now_v7().simple()
        );
        let hash = Sha256::digest(token.as_bytes()).to_vec();
        let hash_hex = encode_hex(&hash);
        let val = serde_json::json!({
            "username": username,
            "tokenHash": hash_hex,
            "issuedAt": Utc::now(),
        });
        sqlx::query(
            "INSERT INTO system_metadata (key, value)
             VALUES ($1, $2)
             ON CONFLICT (key)
             DO UPDATE SET value = EXCLUDED.value, updated_at = clock_timestamp()",
        )
        .bind(MAINTENANCE_TOKEN_KEY)
        .bind(val)
        .execute(self.db.pool())
        .await?;

        Ok(token)
    }

    pub async fn verify_maintenance_token(&self, token: &str) -> ApiResult<bool> {
        if token.is_empty() {
            return Ok(false);
        }

        let presented_hash = Sha256::digest(token.as_bytes()).to_vec();

        if let Ok(env_token) = std::env::var("IMMICH_MAINTENANCE_TOKEN")
            && !env_token.is_empty()
        {
            let env_hash = Sha256::digest(env_token.as_bytes()).to_vec();
            if constant_time_eq(&presented_hash, &env_hash) {
                return Ok(true);
            }
        }

        let stored: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT value FROM system_metadata WHERE key = $1",
        )
        .bind(MAINTENANCE_TOKEN_KEY)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(val) = stored else {
            return Ok(false);
        };
        let Some(hex_str) = val.get("tokenHash").and_then(|v| v.as_str()) else {
            return Ok(false);
        };
        let Some(expected_hash) = decode_hex(hex_str) else {
            return Ok(false);
        };

        Ok(constant_time_eq(&presented_hash, &expected_hash))
    }

    pub async fn detect_prior_install(&self) -> ApiResult<MaintenanceDetectInstallResponseDto> {
        const FOLDERS: &[&str] = &[
            "upload",
            "library",
            "thumbs",
            "encoded-video",
            "profile",
            "backups",
        ];

        let base = self.media_location.clone();
        let storage = tokio::task::spawn_blocking(move || {
            let mut results = Vec::with_capacity(FOLDERS.len());
            for &folder in FOLDERS {
                let dir = base.join(folder);
                let (readable, writable, files) = inspect_folder(&dir);
                results.push(MaintenanceDetectInstallStorageFolderDto {
                    folder: folder.to_string(),
                    files,
                    readable,
                    writable,
                });
            }
            results
        })
        .await
        .map_err(|e| ApiError::Internal(format!("detect_prior_install task failed: {e}")))?;

        Ok(MaintenanceDetectInstallResponseDto { storage })
    }

    async fn load_state(&self) -> ApiResult<StoredMaintenanceState> {
        let val: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT value FROM system_metadata WHERE key = $1",
        )
        .bind(MAINTENANCE_METADATA_KEY)
        .fetch_optional(self.db.pool())
        .await?;

        match val {
            Some(v) => serde_json::from_value(v).map_err(|e| {
                ApiError::Internal(format!("corrupt maintenance-mode metadata: {e}"))
            }),
            None => Ok(StoredMaintenanceState::default()),
        }
    }

    async fn save_state(&self, state: &StoredMaintenanceState) -> ApiResult<()> {
        let val = serde_json::to_value(state)
            .map_err(|e| ApiError::Internal(format!("serialize maintenance state: {e}")))?;
        sqlx::query(
            "INSERT INTO system_metadata (key, value)
             VALUES ($1, $2)
             ON CONFLICT (key)
             DO UPDATE SET value = EXCLUDED.value, updated_at = clock_timestamp()",
        )
        .bind(MAINTENANCE_METADATA_KEY)
        .bind(val)
        .execute(self.db.pool())
        .await?;
        Ok(())
    }
}

async fn wait_with_progress_timeout(
    child: &mut tokio::process::Child,
    watched_file: Option<&Path>,
    total_timeout: Duration,
    idle_timeout: Duration,
    label: &str,
) -> ApiResult<std::process::ExitStatus> {
    let start = Instant::now();
    let mut last_progress = Instant::now();
    let mut last_size: u64 = 0;

    loop {
        if let Some(status) = child
            .try_wait()
            .map_err(|e| ApiError::Internal(format!("failed polling {label}: {e}")))?
        {
            return Ok(status);
        }

        if let Some(path) = watched_file
            && let Ok(meta) = tokio::fs::metadata(path).await
            && meta.len() > last_size
        {
            last_size = meta.len();
            last_progress = Instant::now();
        }

        if start.elapsed() >= total_timeout {
            return Err(ApiError::Timeout(format!(
                "{label} exceeded total timeout of {}ms",
                total_timeout.as_millis()
            )));
        }
        if last_progress.elapsed() >= idle_timeout {
            return Err(ApiError::Timeout(format!(
                "{label} made no progress for {}ms",
                idle_timeout.as_millis()
            )));
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn hash_and_verify_nonempty_file(path: &Path) -> ApiResult<(i64, Vec<u8>)> {
    let mut file = tokio::fs::File::open(path).await.map_err(|e| {
        ApiError::Internal(format!("failed to open backup {}: {e}", path.display()))
    })?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut total: u64 = 0;

    loop {
        let n = file.read(&mut buf).await.map_err(|e| {
            ApiError::Internal(format!("failed to read backup {}: {e}", path.display()))
        })?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }

    if total == 0 {
        return Err(ApiError::Internal(format!(
            "backup file {} is empty",
            path.display()
        )));
    }
    Ok((total as i64, hasher.finalize().to_vec()))
}

fn inspect_folder(dir: &Path) -> (bool, bool, i64) {
    if std::fs::read_dir(dir).is_err() {
        return (false, false, 0);
    }
    let mut count: i64 = 0;
    let mut stack: Vec<(std::path::PathBuf, usize)> = vec![(dir.to_path_buf(), 0)];
    while let Some((cur, depth)) = stack.pop() {
        if depth > 8 || count >= 100_000 {
            continue;
        }
        let Ok(rd) = std::fs::read_dir(&cur) else {
            continue;
        };
        for entry in rd.flatten() {
            if let Ok(ft) = entry.file_type() {
                if ft.is_file() {
                    count += 1;
                    if count >= 100_000 {
                        break;
                    }
                } else if ft.is_dir() && !ft.is_symlink() {
                    stack.push((entry.path(), depth + 1));
                }
            }
        }
    }

    let probe = dir.join(format!(".immich_write_probe_{}", Uuid::now_v7().simple()));
    let writable = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    };

    (true, writable, count)
}

fn local_timezone_label() -> String {
    std::env::var("TZ").unwrap_or_else(|_| "UTC".to_string())
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff: u8 = 0;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn decode_hex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    for i in (0..s.len()).step_by(2) {
        let byte = u8::from_str_radix(&s[i..i + 2], 16).ok()?;
        out.push(byte);
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_filename_allowlist_rejects_traversal() {
        assert!(validate_backup_filename("immich-db-backup-20261202T010203-v0.1.0-pg17.sql").is_ok());
        assert!(validate_backup_filename("backup_01.sql.gz").is_ok());

        for bad in [
            "",
            "../etc/passwd.sql",
            "../../backup.sql",
            "sub/backup.sql",
            "sub\\backup.sql",
            ".hidden.sql",
            "-flag.sql",
            "backup.sql\0.txt",
            "backup.tar.gz",
            ".sql",
            "foo..bar.sql",
            "bad name.sql",
            "bad;rm.sql",
        ] {
            assert!(
                validate_backup_filename(bad).is_err(),
                "expected rejection for {bad:?}"
            );
        }
    }
}
