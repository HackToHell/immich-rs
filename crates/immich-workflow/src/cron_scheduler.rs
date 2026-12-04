use chrono::{DateTime, Utc};
use cron::Schedule;
use immich_config::SystemConfigDto;
use immich_core::{ApiError, ApiResult, Job, JobId, JobName, LibraryId, QueueName};
use immich_db::{Db, JobQueue};
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ScheduledTaskKind {
    NightlyJobs,
    LibraryScan,
    BackupDatabase,
    GrantExpirySweep,
    UploadSessionCleanup,
    VersionCheck,
}

impl ScheduledTaskKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NightlyJobs => "nightlyJobs",
            Self::LibraryScan => "libraryScan",
            Self::BackupDatabase => "backupDatabase",
            Self::GrantExpirySweep => "grantExpirySweep",
            Self::UploadSessionCleanup => "uploadSessionCleanup",
            Self::VersionCheck => "versionCheck",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduledTask {
    pub kind: ScheduledTaskKind,
    pub cron_expression: String,
    pub enabled: bool,
    pub last_run_at: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct CronScheduler {
    tasks: Vec<ScheduledTask>,
}

impl CronScheduler {
    pub fn new(tasks: Vec<ScheduledTask>) -> Self {
        Self { tasks }
    }

    pub fn from_system_config(cfg: &SystemConfigDto, now: DateTime<Utc>) -> ApiResult<Self> {
        let defaults = [
            (ScheduledTaskKind::NightlyJobs, "0 0 0 * * *".to_string(), true),
            (ScheduledTaskKind::LibraryScan, "0 0 */6 * * *".to_string(), true),
            (
                ScheduledTaskKind::BackupDatabase,
                cfg.backup.cron_expression.clone(),
                cfg.backup.enabled,
            ),
            (ScheduledTaskKind::GrantExpirySweep, "0 */15 * * * *".to_string(), true),
            (ScheduledTaskKind::UploadSessionCleanup, "0 0 * * * *".to_string(), true),
            (ScheduledTaskKind::VersionCheck, "0 30 3 * * *".to_string(), true),
        ];

        let mut tasks = Vec::with_capacity(defaults.len());
        for (kind, expr, enabled) in defaults {
            let next_run_at = if enabled {
                Self::next_run_after(&expr, now)?
            } else {
                None
            };
            tasks.push(ScheduledTask {
                kind,
                cron_expression: expr,
                enabled,
                last_run_at: None,
                next_run_at,
            });
        }
        Ok(Self { tasks })
    }

    pub fn tasks(&self) -> &[ScheduledTask] {
        &self.tasks
    }

    pub fn set_task_schedule(
        &mut self,
        kind: ScheduledTaskKind,
        cron_expression: &str,
        enabled: bool,
        now: DateTime<Utc>,
    ) -> ApiResult<()> {
        let next = if enabled {
            Self::next_run_after(cron_expression, now)?
        } else {
            Self::parse_schedule(cron_expression)?;
            None
        };

        if let Some(task) = self.tasks.iter_mut().find(|t| t.kind == kind) {
            task.cron_expression = cron_expression.to_string();
            task.enabled = enabled;
            task.next_run_at = next;
        } else {
            self.tasks.push(ScheduledTask {
                kind,
                cron_expression: cron_expression.to_string(),
                enabled,
                last_run_at: None,
                next_run_at: next,
            });
        }
        Ok(())
    }

    /// Normalize 5-field Unix cron expressions to 6-field (`sec min hour dom month dow`)
    /// and parse with `cron::Schedule`.
    pub fn parse_schedule(expr: &str) -> ApiResult<Schedule> {
        let trimmed = expr.trim();
        if trimmed.is_empty() {
            return Err(ApiError::BadRequest("cron expression must not be empty".into()));
        }
        let field_count = trimmed.split_whitespace().count();
        let normalized = if field_count == 5 {
            format!("0 {trimmed}")
        } else {
            trimmed.to_string()
        };
        Schedule::from_str(&normalized)
            .map_err(|e| ApiError::BadRequest(format!("invalid cron expression '{expr}': {e}")))
    }

    /// Compute the next timestamp strictly after `after`.
    pub fn next_run_after(expr: &str, after: DateTime<Utc>) -> ApiResult<Option<DateTime<Utc>>> {
        let schedule = Self::parse_schedule(expr)?;
        Ok(schedule.after(&after).next())
    }

    /// Return up to `count` upcoming timestamps strictly after `after`.
    pub fn upcoming_runs(
        expr: &str,
        after: DateTime<Utc>,
        count: usize,
    ) -> ApiResult<Vec<DateTime<Utc>>> {
        let schedule = Self::parse_schedule(expr)?;
        Ok(schedule.after(&after).take(count).collect())
    }

    /// Evaluate due tasks as of `now`, dispatch their jobs into `JobQueue`, and advance `next_run_at`.
    pub async fn tick(
        &mut self,
        now: DateTime<Utc>,
        jobs: &JobQueue,
        db: &Db,
    ) -> ApiResult<Vec<(ScheduledTaskKind, Vec<JobId>)>> {
        let mut dispatched = Vec::new();
        for task in &mut self.tasks {
            if !task.enabled {
                continue;
            }
            let Some(due_at) = task.next_run_at else {
                continue;
            };
            if due_at <= now {
                let ids = Self::dispatch_task(task.kind, jobs, db).await?;
                task.last_run_at = Some(now);
                task.next_run_at = Self::next_run_after(&task.cron_expression, now)?;
                dispatched.push((task.kind, ids));
            }
        }
        Ok(dispatched)
    }

    /// Dispatch a specific scheduled maintenance task into `JobQueue`.
    pub async fn dispatch_task(
        kind: ScheduledTaskKind,
        jobs: &JobQueue,
        db: &Db,
    ) -> ApiResult<Vec<JobId>> {
        let mut enqueued = Vec::new();
        match kind {
            ScheduledTaskKind::NightlyJobs => {
                let nightly_jobs = [
                    Job::Custom {
                        queue: QueueName::BackgroundTask,
                        job_name: JobName::AuditTableCleanup,
                        dedup_key: Some("nightly:audit-cleanup".into()),
                        payload: serde_json::json!({}),
                    },
                    Job::Custom {
                        queue: QueueName::BackgroundTask,
                        job_name: JobName::SessionCleanup,
                        dedup_key: Some("nightly:session-cleanup".into()),
                        payload: serde_json::json!({}),
                    },
                    Job::Custom {
                        queue: QueueName::BackgroundTask,
                        job_name: JobName::AuthChallengeCleanup,
                        dedup_key: Some("nightly:auth-challenge-cleanup".into()),
                        payload: serde_json::json!({}),
                    },
                    Job::Custom {
                        queue: QueueName::Notifications,
                        job_name: JobName::NotificationsCleanup,
                        dedup_key: Some("nightly:notifications-cleanup".into()),
                        payload: serde_json::json!({}),
                    },
                    Job::Custom {
                        queue: QueueName::BackgroundTask,
                        job_name: JobName::TagCleanup,
                        dedup_key: Some("nightly:tag-cleanup".into()),
                        payload: serde_json::json!({}),
                    },
                    Job::Custom {
                        queue: QueueName::BackgroundTask,
                        job_name: JobName::PersonCleanup,
                        dedup_key: Some("nightly:person-cleanup".into()),
                        payload: serde_json::json!({}),
                    },
                    Job::Custom {
                        queue: QueueName::BackgroundTask,
                        job_name: JobName::MemoryGenerate,
                        dedup_key: Some("nightly:memory-generate".into()),
                        payload: serde_json::json!({}),
                    },
                ];
                let mut tx = db.begin().await?;
                for job in &nightly_jobs {
                    let id = jobs.enqueue(&mut tx, job, 0, None).await?;
                    enqueued.push(id);
                }
                tx.commit().await?;
                jobs.notify_coalesced(QueueName::BackgroundTask.as_str()).await;
                jobs.notify_coalesced(QueueName::Notifications.as_str()).await;
            }
            ScheduledTaskKind::LibraryScan => {
                let library_ids: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT id FROM libraries WHERE deleted_at IS NULL",
                )
                .fetch_all(db.pool())
                .await?;

                let mut tx = db.begin().await?;
                for raw_id in library_ids {
                    let job = Job::LibraryScan {
                        library_id: LibraryId::from_uuid(raw_id),
                        force: false,
                    };
                    let id = jobs.enqueue(&mut tx, &job, 0, None).await?;
                    enqueued.push(id);
                }
                tx.commit().await?;
                if !enqueued.is_empty() {
                    jobs.notify_coalesced(QueueName::Library.as_str()).await;
                }
            }
            ScheduledTaskKind::BackupDatabase => {
                let id = jobs.enqueue_now(&Job::DatabaseBackup, 0, None).await?;
                enqueued.push(id);
            }
            ScheduledTaskKind::GrantExpirySweep => {
                let id = jobs.enqueue_now(&Job::GrantExpirySweep, 0, None).await?;
                enqueued.push(id);
            }
            ScheduledTaskKind::UploadSessionCleanup => {
                let id = jobs.enqueue_now(&Job::UploadSessionCleanup, 0, None).await?;
                enqueued.push(id);
            }
            ScheduledTaskKind::VersionCheck => {
                let job = Job::Custom {
                    queue: QueueName::BackgroundTask,
                    job_name: JobName::VersionCheck,
                    dedup_key: Some("version-check".into()),
                    payload: serde_json::json!({}),
                };
                let id = jobs.enqueue_now(&job, 0, None).await?;
                enqueued.push(id);
            }
        }
        Ok(enqueued)
    }
}
