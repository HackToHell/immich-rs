use immich_core::{ApiError, ApiResult, TimeoutPolicy};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Postgres, Transaction};
use std::ops::{Deref, DerefMut};
use std::str::FromStr;
use std::time::Duration;

pub static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("../../migrations");

#[derive(Clone)]
pub struct Db {
    pool: PgPool,
    timeouts: TimeoutPolicy,
}

/// Guarded transaction handle whose constructor sets `statement_timeout`, `lock_timeout`,
/// and `idle_in_transaction_session_timeout` via `SET LOCAL`.
pub struct Tx<'c> {
    inner: Transaction<'c, Postgres>,
}

impl<'c> Tx<'c> {
    pub async fn commit(self) -> ApiResult<()> {
        self.inner.commit().await.map_err(ApiError::Database)
    }

    pub async fn rollback(self) -> ApiResult<()> {
        self.inner.rollback().await.map_err(ApiError::Database)
    }

    pub fn as_conn(&mut self) -> &mut sqlx::PgConnection {
        &mut self.inner
    }
}

impl<'c> Deref for Tx<'c> {
    type Target = Transaction<'c, Postgres>;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<'c> DerefMut for Tx<'c> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl Db {
    pub async fn connect(database_url: &str, timeouts: TimeoutPolicy) -> ApiResult<Self> {
        let connect_opts = PgConnectOptions::from_str(database_url)
            .map_err(|e| ApiError::Internal(format!("invalid database url: {e}")))?;

        let stmt_ms = timeouts.db_statement_ms;
        let lock_ms = timeouts.db_lock_ms;
        let idle_tx_ms = timeouts.db_idle_in_tx_ms;

        let pool = PgPoolOptions::new()
            .max_connections(32)
            .min_connections(1)
            .acquire_timeout(timeouts.db_acquire())
            .idle_timeout(Duration::from_secs(300))
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    sqlx::query("SELECT set_config('statement_timeout', $1, false), set_config('lock_timeout', $2, false), set_config('idle_in_transaction_session_timeout', $3, false)")
                        .bind(format!("{stmt_ms}ms"))
                        .bind(format!("{lock_ms}ms"))
                        .bind(format!("{idle_tx_ms}ms"))
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect_with(connect_opts)
            .await
            .map_err(ApiError::Database)?;

        Ok(Self { pool, timeouts })
    }

    pub fn from_pool(pool: PgPool, timeouts: TimeoutPolicy) -> Self {
        Self { pool, timeouts }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn timeouts(&self) -> &TimeoutPolicy {
        &self.timeouts
    }

    pub async fn migrate(&self) -> ApiResult<()> {
        tokio::time::timeout(
            Duration::from_millis(self.timeouts.db_long_op_ms),
            MIGRATOR.run(&self.pool),
        )
        .await
        .map_err(|_| ApiError::Timeout("database migrations timed out".into()))?
        .map_err(|e| ApiError::Internal(format!("migration failed: {e}")))
    }

    /// Begin a transaction with enforced `statement_timeout`, `lock_timeout`, and `idle_in_transaction_session_timeout`.
    pub async fn begin(&self) -> ApiResult<Tx<'_>> {
        self.begin_with_timeouts(
            self.timeouts.db_statement_ms,
            self.timeouts.db_lock_ms,
            self.timeouts.db_idle_in_tx_ms,
        )
        .await
    }

    pub async fn begin_long(&self) -> ApiResult<Tx<'_>> {
        self.begin_with_timeouts(
            self.timeouts.db_long_op_ms,
            self.timeouts.db_lock_ms,
            self.timeouts.db_long_op_ms,
        )
        .await
    }

    async fn begin_with_timeouts(&self, stmt_ms: u64, lock_ms: u64, idle_ms: u64) -> ApiResult<Tx<'_>> {
        let mut tx = self.pool.begin().await.map_err(ApiError::Database)?;
        sqlx::query("SELECT set_config('statement_timeout', $1, true), set_config('lock_timeout', $2, true), set_config('idle_in_transaction_session_timeout', $3, true)")
            .bind(format!("{stmt_ms}ms"))
            .bind(format!("{lock_ms}ms"))
            .bind(format!("{idle_ms}ms"))
            .execute(&mut *tx)
            .await?;
        Ok(Tx { inner: tx })
    }

    pub async fn ping(&self) -> ApiResult<()> {
        tokio::time::timeout(self.timeouts.db_acquire(), sqlx::query("SELECT 1").execute(&self.pool))
            .await
            .map_err(|_| ApiError::Timeout("database ping timed out".into()))?
            .map_err(ApiError::Database)?;
        Ok(())
    }
}
