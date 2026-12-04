use crate::locks::{str_lock_key, try_advisory_xact_lock, LockNamespace};
use crate::pool::{Db, Tx};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use immich_core::{ApiResult, Job, JobId, QueueName, JOB_PAYLOAD_VERSION};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::sync::Arc;
use std::time::{Duration, Instant};
use utoipa::ToSchema;
use uuid::Uuid;

pub const JOB_NOTIFY_CHANNEL: &str = "immich_job_queue";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeasedJob {
    pub id: JobId,
    pub queue_name: String,
    pub job_name: String,
    pub payload_version: i16,
    pub payload: serde_json::Value,
    pub attempts: i16,
    pub max_attempts: i16,
    pub lease_token: Uuid,
    pub lease_expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueStatsDto {
    pub name: String,
    pub concurrency: i32,
    pub is_global_singleton: bool,
    pub is_paused: bool,
    pub waiting: i64,
    pub delayed: i64,
    pub active: i64,
    pub failed: i64,
    pub completed: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobRecordDto {
    pub id: JobId,
    pub queue_name: String,
    pub job_name: String,
    pub status: String,
    pub attempts: i16,
    pub max_attempts: i16,
    pub last_error: Option<String>,
    pub run_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Hardened PostgreSQL JobQueue:
/// - Transactional `enqueue(&mut Tx, &Job)`
/// - Lease fencing (`lease_token`, `lease_expires_at`)
/// - Dequeue partial index on `waiting` only + delayed promoter
/// - Delete-on-completion + `queue_metrics` counters (zero bloat)
/// - Dedup excluding `active` with `rerun_requested` coalescing
/// - Pause checked inside dequeue SQL + global singleton advisory locks
/// - Coalesced `NOTIFY` (<= 1 per 50ms per queue) to prevent `PreCommit_Notify` serialization
#[derive(Clone)]
pub struct JobQueue {
    db: Db,
    last_notify: Arc<DashMap<String, Instant>>,
}

impl JobQueue {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            last_notify: Arc::new(DashMap::new()),
        }
    }

    /// Enqueue a typed job inside an existing DB transaction.
    /// If an active job with the same `(queue_name, dedup_key)` is already running, marks
    /// `rerun_requested = true` so fresh work runs immediately after completion without being lost.
    pub async fn enqueue(
        &self,
        tx: &mut Tx<'_>,
        job: &Job,
        priority: i16,
        run_at: Option<DateTime<Utc>>,
    ) -> ApiResult<JobId> {
        let queue_name = job.queue().as_str();
        let job_name = job.job_name().as_str();
        let dedup_key = job.dedup_key();
        let payload = serde_json::to_value(job)
            .map_err(|e| immich_core::ApiError::Internal(format!("serialize job: {e}")))?;

        let now = Utc::now();
        let (status, effective_run_at) = match run_at {
            Some(t) if t > now => ("delayed", t),
            Some(t) => ("waiting", t),
            None => ("waiting", now),
        };

        // 1) If an active job holds this dedup_key, serialize on dedup_key advisory lock so a concurrent
        // lease/reap cannot leave duplicate active + waiting rows, then coalesce via rerun_requested.
        if let Some(ref key) = dedup_key {
            let lock_k = str_lock_key(&format!("{queue_name}:{key}"));
            crate::locks::advisory_xact_lock(tx, LockNamespace::SingletonQueue, lock_k).await?;
            let active_id: Option<Uuid> = sqlx::query_scalar(
                "UPDATE job_queue
                    SET rerun_requested = true,
                        payload = $3,
                        priority = GREATEST(priority, $4),
                        updated_at = clock_timestamp()
                  WHERE queue_name = $1
                    AND dedup_key = $2
                    AND status = 'active'
                  RETURNING id",
            )
            .bind(queue_name)
            .bind(key)
            .bind(&payload)
            .bind(priority)
            .fetch_optional(tx.as_conn())
            .await?;

            if let Some(id) = active_id {
                return Ok(JobId::from_uuid(id));
            }
        }

        // 2) Insert or upsert waiting/delayed dedup entry
        let id = if let Some(ref key) = dedup_key {
            sqlx::query_scalar::<_, Uuid>(
                "INSERT INTO job_queue (queue_name, job_name, payload_version, payload, priority, status, dedup_key, run_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                 ON CONFLICT (queue_name, dedup_key) WHERE dedup_key IS NOT NULL AND status IN ('waiting','delayed')
                 DO UPDATE SET
                    payload = EXCLUDED.payload,
                    priority = GREATEST(job_queue.priority, EXCLUDED.priority),
                    run_at = LEAST(job_queue.run_at, EXCLUDED.run_at),
                    status = CASE WHEN LEAST(job_queue.run_at, EXCLUDED.run_at) <= clock_timestamp() THEN 'waiting' ELSE 'delayed' END,
                    updated_at = clock_timestamp()
                 RETURNING id",
            )
            .bind(queue_name)
            .bind(job_name)
            .bind(JOB_PAYLOAD_VERSION)
            .bind(&payload)
            .bind(priority)
            .bind(status)
            .bind(key)
            .bind(effective_run_at)
            .fetch_one(tx.as_conn())
            .await?
        } else {
            sqlx::query_scalar::<_, Uuid>(
                "INSERT INTO job_queue (queue_name, job_name, payload_version, payload, priority, status, run_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)
                 RETURNING id",
            )
            .bind(queue_name)
            .bind(job_name)
            .bind(JOB_PAYLOAD_VERSION)
            .bind(&payload)
            .bind(priority)
            .bind(status)
            .bind(effective_run_at)
            .fetch_one(tx.as_conn())
            .await?
        };

        Ok(JobId::from_uuid(id))
    }

    /// Convenience non-transactional enqueue + coalesced NOTIFY wake-up.
    pub async fn enqueue_now(&self, job: &Job, priority: i16, run_at: Option<DateTime<Utc>>) -> ApiResult<JobId> {
        let mut tx = self.db.begin().await?;
        let id = self.enqueue(&mut tx, job, priority, run_at).await?;
        tx.commit().await?;
        self.notify_coalesced(job.queue().as_str()).await;
        Ok(id)
    }

    /// Coalesced NOTIFY (max once per 50ms per queue) fired outside hot write transactions.
    pub async fn notify_coalesced(&self, queue_name: &str) {
        let now = Instant::now();
        let should_send = !matches!(
            self.last_notify.get(queue_name),
            Some(prev) if now.duration_since(*prev) < Duration::from_millis(50)
        );
        if !should_send {
            return;
        }
        self.last_notify.insert(queue_name.to_string(), now);
        let _ = sqlx::query("SELECT pg_notify($1, $2)")
            .bind(JOB_NOTIFY_CHANNEL)
            .bind(queue_name)
            .execute(self.db.pool())
            .await;
    }

    /// Lease up to `batch_size` waiting jobs from `queue`, honoring `is_paused` and global singleton locks.
    pub async fn lease(
        &self,
        queue: QueueName,
        worker_id: &str,
        batch_size: i64,
        lease_ttl: Duration,
    ) -> ApiResult<Vec<LeasedJob>> {
        let queue_name = queue.as_str();
        let mut tx = self.db.begin().await?;

        // Check config (pause + singleton)
        let cfg = sqlx::query(
            "SELECT is_paused, is_global_singleton FROM queue_configs WHERE queue_name = $1",
        )
        .bind(queue_name)
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(cfg_row) = cfg else {
            return Ok(Vec::new());
        };
        let is_paused: bool = cfg_row.get("is_paused");
        let is_singleton: bool = cfg_row.get("is_global_singleton");
        if is_paused {
            return Ok(Vec::new());
        }

        let effective_limit = if is_singleton {
            if !try_advisory_xact_lock(&mut tx, LockNamespace::SingletonQueue, str_lock_key(queue_name)).await? {
                return Ok(Vec::new());
            }
            // Also verify no active row currently exists for this singleton queue
            let active_exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM job_queue WHERE queue_name = $1 AND status = 'active')",
            )
            .bind(queue_name)
            .fetch_one(tx.as_conn())
            .await?;
            if active_exists {
                return Ok(Vec::new());
            }
            1i64
        } else {
            batch_size.max(1)
        };

        let lease_secs = lease_ttl.as_secs_f64().max(5.0);
        let rows = sqlx::query(
            "WITH candidates AS (
                SELECT jq.id
                  FROM job_queue jq
                  JOIN queue_configs qc ON qc.queue_name = jq.queue_name
                 WHERE jq.queue_name = $1
                   AND jq.status = 'waiting'
                   AND qc.is_paused = false
                 ORDER BY jq.priority DESC, jq.run_at ASC, jq.id ASC
                 LIMIT $2
                 FOR UPDATE OF jq SKIP LOCKED
             )
             UPDATE job_queue jq
                SET status = 'active',
                    attempts = jq.attempts + 1,
                    lease_token = public.immich_uuid_v7(),
                    lease_expires_at = clock_timestamp() + make_interval(secs => $3),
                    locked_by = $4,
                    updated_at = clock_timestamp()
               FROM candidates c
              WHERE jq.id = c.id
             RETURNING jq.id, jq.queue_name, jq.job_name, jq.payload_version, jq.payload,
                       jq.attempts, jq.max_attempts, jq.lease_token, jq.lease_expires_at",
        )
        .bind(queue_name)
        .bind(effective_limit)
        .bind(lease_secs)
        .bind(worker_id)
        .fetch_all(tx.as_conn())
        .await?;

        tx.commit().await?;

        Ok(rows
            .into_iter()
            .map(|r| LeasedJob {
                id: JobId::from_uuid(r.get("id")),
                queue_name: r.get("queue_name"),
                job_name: r.get("job_name"),
                payload_version: r.get("payload_version"),
                payload: r.get("payload"),
                attempts: r.get("attempts"),
                max_attempts: r.get("max_attempts"),
                lease_token: r.get("lease_token"),
                lease_expires_at: r.get("lease_expires_at"),
            })
            .collect())
    }

    /// Extend a running job's lease strictly if `lease_token` still matches (fenced).
    pub async fn heartbeat(&self, id: JobId, lease_token: Uuid, extend: Duration) -> ApiResult<bool> {
        let secs = extend.as_secs_f64().max(5.0);
        let res = sqlx::query(
            "UPDATE job_queue
                SET lease_expires_at = clock_timestamp() + make_interval(secs => $3),
                    updated_at = clock_timestamp()
              WHERE id = $1 AND lease_token = $2 AND status = 'active'",
        )
        .bind(id.into_inner())
        .bind(lease_token)
        .bind(secs)
        .execute(self.db.pool())
        .await?;
        Ok(res.rows_affected() == 1)
    }

    /// Complete a job (fenced by `lease_token`), delete its row to prevent bloat, increment
    /// `queue_metrics.completed_count`, and re-enqueue immediately if `rerun_requested = true`.
    pub async fn complete(&self, id: JobId, lease_token: Uuid) -> ApiResult<bool> {
        let mut tx = self.db.begin().await?;
        let deleted = sqlx::query(
            "DELETE FROM job_queue
              WHERE id = $1 AND lease_token = $2 AND status = 'active'
             RETURNING queue_name, job_name, payload_version, payload, priority, max_attempts, dedup_key, rerun_requested",
        )
        .bind(id.into_inner())
        .bind(lease_token)
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = deleted else {
            return Ok(false);
        };

        let queue_name: String = row.get("queue_name");
        let rerun_requested: bool = row.get("rerun_requested");

        sqlx::query(
            "UPDATE queue_metrics SET completed_count = completed_count + 1, updated_at = clock_timestamp() WHERE queue_name = $1",
        )
        .bind(&queue_name)
        .execute(tx.as_conn())
        .await?;

        if rerun_requested {
            let job_name: String = row.get("job_name");
            let payload_version: i16 = row.get("payload_version");
            let payload: serde_json::Value = row.get("payload");
            let priority: i16 = row.get("priority");
            let max_attempts: i16 = row.get("max_attempts");
            let dedup_key: Option<String> = row.get("dedup_key");
            sqlx::query(
                "INSERT INTO job_queue (queue_name, job_name, payload_version, payload, priority, status, max_attempts, dedup_key, run_at)
                 VALUES ($1, $2, $3, $4, $5, 'waiting', $6, $7, clock_timestamp())
                 ON CONFLICT (queue_name, dedup_key) WHERE dedup_key IS NOT NULL AND status IN ('waiting','delayed')
                 DO NOTHING",
            )
            .bind(&queue_name)
            .bind(job_name)
            .bind(payload_version)
            .bind(payload)
            .bind(priority)
            .bind(max_attempts)
            .bind(dedup_key)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        if rerun_requested {
            self.notify_coalesced(&queue_name).await;
        }
        Ok(true)
    }

    /// Fail a leased job (fenced by `lease_token`). Retryable failures with remaining attempts
    /// move to `delayed` with exponential backoff; terminal failures move to `failed`.
    pub async fn fail(&self, id: JobId, lease_token: Uuid, err: &str, retryable: bool) -> ApiResult<bool> {
        let mut tx = self.db.begin().await?;
        let row = sqlx::query(
            "SELECT queue_name, dedup_key, attempts, max_attempts FROM job_queue
              WHERE id = $1 AND lease_token = $2 AND status = 'active' FOR UPDATE",
        )
        .bind(id.into_inner())
        .bind(lease_token)
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = row else {
            return Ok(false);
        };
        let queue_name: String = row.get("queue_name");
        let dedup_key: Option<String> = row.get("dedup_key");
        let attempts: i16 = row.get("attempts");
        let max_attempts: i16 = row.get("max_attempts");

        if retryable && attempts < max_attempts {
            // If a pending waiting/delayed row with the same dedup_key already exists, drop this row cleanly
            let dup_pending: bool = if let Some(ref dk) = dedup_key {
                sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM job_queue
                         WHERE queue_name = $1 AND dedup_key = $2 AND status IN ('waiting','delayed') AND id <> $3
                     )",
                )
                .bind(&queue_name)
                .bind(dk)
                .bind(id.into_inner())
                .fetch_one(tx.as_conn())
                .await?
            } else {
                false
            };

            if dup_pending {
                sqlx::query("DELETE FROM job_queue WHERE id = $1 AND lease_token = $2")
                    .bind(id.into_inner())
                    .bind(lease_token)
                    .execute(tx.as_conn())
                    .await?;
            } else {
                let backoff_secs = (5i64 * (1i64 << attempts.min(8) as u32)) as f64;
                sqlx::query(
                    "UPDATE job_queue
                        SET status = 'delayed',
                            lease_token = NULL,
                            lease_expires_at = NULL,
                            locked_by = NULL,
                            last_error = $3,
                            run_at = clock_timestamp() + make_interval(secs => $4),
                            updated_at = clock_timestamp()
                      WHERE id = $1 AND lease_token = $2",
                )
                .bind(id.into_inner())
                .bind(lease_token)
                .bind(err)
                .bind(backoff_secs)
                .execute(tx.as_conn())
                .await?;
            }
        } else {
            sqlx::query(
                "UPDATE job_queue
                    SET status = 'failed',
                        lease_token = NULL,
                        lease_expires_at = NULL,
                        locked_by = NULL,
                        last_error = $3,
                        updated_at = clock_timestamp()
                  WHERE id = $1 AND lease_token = $2",
            )
            .bind(id.into_inner())
            .bind(lease_token)
            .bind(err)
            .execute(tx.as_conn())
            .await?;

            sqlx::query(
                "UPDATE queue_metrics SET failed_count = failed_count + 1, updated_at = clock_timestamp() WHERE queue_name = $1",
            )
            .bind(&queue_name)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        Ok(true)
    }

    /// Promote due `delayed` jobs into `waiting` so dequeue scans strictly `status = 'waiting'`.
    pub async fn promote_delayed(&self) -> ApiResult<u64> {
        let res = sqlx::query(
            "UPDATE job_queue
                SET status = 'waiting', updated_at = clock_timestamp()
              WHERE status = 'delayed' AND run_at <= clock_timestamp()",
        )
        .execute(self.db.pool())
        .await?;
        Ok(res.rows_affected())
    }

    /// Reap expired active leases (incrementing backoff or failing exhausted crash-looping jobs).
    /// Safely deletes/merges rows whose dedup_key already has a pending waiting/delayed duplicate.
    pub async fn reap_expired_leases(&self) -> ApiResult<u64> {
        let mut tx = self.db.begin().await?;
        // 1) Delete expired active jobs that would collide with an already-pending dedup row
        let merged = sqlx::query(
            "DELETE FROM job_queue jq
              WHERE jq.status = 'active'
                AND jq.lease_expires_at < clock_timestamp()
                AND jq.attempts < jq.max_attempts
                AND jq.dedup_key IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM job_queue p
                     WHERE p.queue_name = jq.queue_name
                       AND p.dedup_key = jq.dedup_key
                       AND p.status IN ('waiting','delayed')
                )",
        )
        .execute(tx.as_conn())
        .await?;

        // 2) Transition remaining expired active leases cleanly
        let requeued = sqlx::query(
            "UPDATE job_queue jq
                SET status = CASE WHEN jq.attempts < jq.max_attempts THEN 'delayed' ELSE 'failed' END,
                    lease_token = NULL,
                    lease_expires_at = NULL,
                    locked_by = NULL,
                    last_error = COALESCE(jq.last_error, 'lease expired'),
                    run_at = CASE WHEN jq.attempts < jq.max_attempts THEN clock_timestamp() + interval '10 seconds' ELSE jq.run_at END,
                    updated_at = clock_timestamp()
              WHERE jq.status = 'active'
                AND jq.lease_expires_at < clock_timestamp()
                AND (
                    jq.attempts >= jq.max_attempts
                    OR jq.dedup_key IS NULL
                    OR NOT EXISTS (
                        SELECT 1 FROM job_queue p
                         WHERE p.queue_name = jq.queue_name
                           AND p.dedup_key = jq.dedup_key
                           AND p.status IN ('waiting','delayed')
                    )
                )",
        )
        .execute(tx.as_conn())
        .await?;
        tx.commit().await?;
        Ok(merged.rows_affected() + requeued.rows_affected())
    }

    pub async fn set_paused(&self, queue: QueueName, paused: bool) -> ApiResult<()> {
        sqlx::query("UPDATE queue_configs SET is_paused = $2, updated_at = clock_timestamp() WHERE queue_name = $1")
            .bind(queue.as_str())
            .bind(paused)
            .execute(self.db.pool())
            .await?;
        Ok(())
    }

    pub async fn set_concurrency(&self, queue: QueueName, concurrency: i32) -> ApiResult<()> {
        sqlx::query(
            "UPDATE queue_configs
                SET concurrency = CASE WHEN is_global_singleton THEN 1 ELSE GREATEST(1, $2) END,
                    updated_at = clock_timestamp()
              WHERE queue_name = $1",
        )
        .bind(queue.as_str())
        .bind(concurrency)
        .execute(self.db.pool())
        .await?;
        Ok(())
    }

    /// Empty only waiting and delayed jobs (active & failed untouched).
    pub async fn empty_queue(&self, queue: QueueName) -> ApiResult<u64> {
        let res = sqlx::query(
            "DELETE FROM job_queue WHERE queue_name = $1 AND status IN ('waiting','delayed')",
        )
        .bind(queue.as_str())
        .execute(self.db.pool())
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn clear_failed(&self, queue: QueueName) -> ApiResult<u64> {
        let res = sqlx::query("DELETE FROM job_queue WHERE queue_name = $1 AND status = 'failed'")
            .bind(queue.as_str())
            .execute(self.db.pool())
            .await?;
        Ok(res.rows_affected())
    }

    pub async fn retry_failed(&self, queue: QueueName) -> ApiResult<u64> {
        let mut tx = self.db.begin().await?;
        // 1) Drop failed rows that duplicate an already waiting/delayed job
        sqlx::query(
            "DELETE FROM job_queue jq
              WHERE jq.queue_name = $1
                AND jq.status = 'failed'
                AND jq.dedup_key IS NOT NULL
                AND EXISTS (
                    SELECT 1 FROM job_queue p
                     WHERE p.queue_name = jq.queue_name
                       AND p.dedup_key = jq.dedup_key
                       AND p.status IN ('waiting','delayed')
                )",
        )
        .bind(queue.as_str())
        .execute(tx.as_conn())
        .await?;

        // 2) Deduplicate multiple failed rows sharing the same dedup_key (keep most recent)
        sqlx::query(
            "DELETE FROM job_queue jq
              WHERE jq.id IN (
                  SELECT id FROM (
                      SELECT id, ROW_NUMBER() OVER (PARTITION BY dedup_key ORDER BY updated_at DESC, id DESC) AS rn
                        FROM job_queue
                       WHERE queue_name = $1 AND status = 'failed' AND dedup_key IS NOT NULL
                  ) ranked
                  WHERE rn > 1
              )",
        )
        .bind(queue.as_str())
        .execute(tx.as_conn())
        .await?;

        let res = sqlx::query(
            "UPDATE job_queue
                SET status = 'waiting', attempts = 0, last_error = NULL, run_at = clock_timestamp(), updated_at = clock_timestamp()
              WHERE queue_name = $1 AND status = 'failed'",
        )
        .bind(queue.as_str())
        .execute(tx.as_conn())
        .await?;
        tx.commit().await?;
        Ok(res.rows_affected())
    }

    pub async fn stats(&self) -> ApiResult<Vec<QueueStatsDto>> {
        let rows = sqlx::query(
            "SELECT qc.queue_name, qc.concurrency, qc.is_global_singleton, qc.is_paused,
                    COALESCE(qm.completed_count, 0) AS completed_count,
                    COALESCE(qm.failed_count, 0) AS failed_metric,
                    COUNT(*) FILTER (WHERE jq.status = 'waiting') AS waiting,
                    COUNT(*) FILTER (WHERE jq.status = 'delayed') AS delayed,
                    COUNT(*) FILTER (WHERE jq.status = 'active') AS active,
                    COUNT(*) FILTER (WHERE jq.status = 'failed') AS failed
               FROM queue_configs qc
               LEFT JOIN queue_metrics qm ON qm.queue_name = qc.queue_name
               LEFT JOIN job_queue jq ON jq.queue_name = qc.queue_name
              GROUP BY qc.queue_name, qc.concurrency, qc.is_global_singleton, qc.is_paused,
                       qm.completed_count, qm.failed_count
              ORDER BY qc.queue_name",
        )
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| QueueStatsDto {
                name: r.get("queue_name"),
                concurrency: r.get("concurrency"),
                is_global_singleton: r.get("is_global_singleton"),
                is_paused: r.get("is_paused"),
                waiting: r.get("waiting"),
                delayed: r.get("delayed"),
                active: r.get("active"),
                failed: r.get("failed"),
                completed: r.get("completed_count"),
            })
            .collect())
    }

    pub async fn list_jobs(&self, queue: QueueName, status: Option<&str>, limit: i64) -> ApiResult<Vec<JobRecordDto>> {
        let rows = sqlx::query(
            "SELECT id, queue_name, job_name, status, attempts, max_attempts, last_error, run_at, created_at, updated_at
               FROM job_queue
              WHERE queue_name = $1
                AND ($2::text IS NULL OR status = $2)
              ORDER BY created_at DESC
              LIMIT $3",
        )
        .bind(queue.as_str())
        .bind(status)
        .bind(limit.clamp(1, 500))
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| JobRecordDto {
                id: JobId::from_uuid(r.get("id")),
                queue_name: r.get("queue_name"),
                job_name: r.get("job_name"),
                status: r.get("status"),
                attempts: r.get("attempts"),
                max_attempts: r.get("max_attempts"),
                last_error: r.get("last_error"),
                run_at: r.get("run_at"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }
}
