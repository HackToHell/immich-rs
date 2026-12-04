use crate::pool::Tx;
use immich_core::ApiResult;
use uuid::Uuid;

#[repr(i32)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockNamespace {
    GeodataImport = 100,
    Migrations = 200,
    StorageTemplateMigration = 420,
    BackupDatabase = 42,
    MemoryCreation = 777,
    IntegrityCheck = 67,
    FacialRecognition = 900,
    DuplicateDetection = 1000,
    ClusterGroup = 1100,
    UploadSession = 1200,
    SingletonQueue = 1300,
}

/// Deterministic 32-bit subkey derived from a UUID or queue name for two-key pg_advisory_xact_lock.
pub fn uuid_lock_key(id: Uuid) -> i32 {
    let bytes = id.as_bytes();
    let hi = i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let lo = i32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    hi ^ lo
}

pub fn str_lock_key(s: &str) -> i32 {
    let mut h: u32 = 2166136261;
    for b in s.as_bytes() {
        h ^= *b as u32;
        h = h.wrapping_mul(16777619);
    }
    h as i32
}

/// Blocking transaction-scoped advisory lock (bounded by `lock_timeout` set in `Db::begin`).
pub async fn advisory_xact_lock(tx: &mut Tx<'_>, ns: LockNamespace, key: i32) -> ApiResult<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1, $2)")
        .bind(ns as i32)
        .bind(key)
        .execute(tx.as_conn())
        .await?;
    Ok(())
}

/// Non-blocking transaction-scoped advisory lock returning true if acquired.
pub async fn try_advisory_xact_lock(tx: &mut Tx<'_>, ns: LockNamespace, key: i32) -> ApiResult<bool> {
    let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_xact_lock($1, $2)")
        .bind(ns as i32)
        .bind(key)
        .fetch_one(tx.as_conn())
        .await?;
    Ok(acquired)
}
