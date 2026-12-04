use crate::notifications::{
    level_from_str, type_from_str, CreateNotificationInput, NotificationService,
};
use crate::plugin_runtime::ExtismPluginRuntime;
use crate::ssrf::SsrfGuard;
use chrono::{DateTime, Utc};
use immich_core::{
    AccessEvaluator, ApiError, ApiResult, AssetId, Clock, EmbeddingSpaceId, Job, Permission,
    Principal, ResourceKind, SearchFilter, TimeoutPolicy, UserId, WorkflowId, WorkflowResult,
};
use immich_db::{compile_search_where, AssetScope, Db, JobQueue};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use reqwest::Method;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

pub const BUILTIN_FILTER_SEARCH_AST: &str = "filter.search_ast";
pub const BUILTIN_ACTION_ADD_TAG: &str = "action.add_tag";
pub const BUILTIN_ACTION_ADD_TO_ALBUM: &str = "action.add_to_album";
pub const BUILTIN_ACTION_SET_FAVORITE: &str = "action.set_favorite";
pub const BUILTIN_ACTION_SET_ARCHIVED: &str = "action.set_archived";
pub const BUILTIN_ACTION_NOTIFY_USER: &str = "action.notify_user";
pub const BUILTIN_ACTION_ENQUEUE_JOB: &str = "action.enqueue_job";
pub const BUILTIN_ACTION_WEBHOOK: &str = "action.webhook";

pub const ALL_BUILTIN_ACTIONS: &[&str] = &[
    BUILTIN_FILTER_SEARCH_AST,
    BUILTIN_ACTION_ADD_TAG,
    BUILTIN_ACTION_ADD_TO_ALBUM,
    BUILTIN_ACTION_SET_FAVORITE,
    BUILTIN_ACTION_SET_ARCHIVED,
    BUILTIN_ACTION_NOTIFY_USER,
    BUILTIN_ACTION_ENQUEUE_JOB,
    BUILTIN_ACTION_WEBHOOK,
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowTriggerInfo {
    pub trigger: String,
    pub description: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStepDto {
    pub id: Uuid,
    pub workflow_id: WorkflowId,
    pub plugin_method_id: Option<Uuid>,
    pub builtin_action: Option<String>,
    pub enabled: bool,
    pub config: Option<serde_json::Value>,
    pub step_order: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowDto {
    pub id: WorkflowId,
    pub owner_id: UserId,
    pub trigger: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub enabled: bool,
    pub logging: bool,
    pub steps: Vec<WorkflowStepDto>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStepInput {
    pub plugin_method_id: Option<Uuid>,
    pub builtin_action: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub config: Option<serde_json::Value>,
    pub step_order: Option<i32>,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateWorkflowInput {
    pub trigger: String,
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub logging: bool,
    #[serde(default)]
    pub steps: Vec<WorkflowStepInput>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateWorkflowInput {
    pub trigger: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub enabled: Option<bool>,
    pub logging: Option<bool>,
    pub steps: Option<Vec<WorkflowStepInput>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowShareExportStepDto {
    pub plugin_name: Option<String>,
    pub plugin_method_name: Option<String>,
    pub builtin_action: Option<String>,
    pub enabled: bool,
    pub config: Option<serde_json::Value>,
    pub step_order: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowShareExportDto {
    pub schema_version: u16,
    pub trigger: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub steps: Vec<WorkflowShareExportStepDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowLogDto {
    pub id: Uuid,
    pub workflow_id: WorkflowId,
    pub workflow_step_id: Option<Uuid>,
    pub run_id: Uuid,
    pub trigger_data_id: Option<Uuid>,
    pub result: WorkflowResult,
    pub message: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStepRunOutcome {
    pub step_id: Uuid,
    pub result: WorkflowResult,
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRunResult {
    pub workflow_id: WorkflowId,
    pub run_id: Uuid,
    pub final_result: WorkflowResult,
    pub steps: Vec<WorkflowStepRunOutcome>,
}

enum StepOutcome {
    Completed(Option<String>),
    Halted(String),
}

#[derive(Clone)]
pub struct WorkflowEngine {
    db: Db,
    access: Arc<dyn AccessEvaluator>,
    jobs: JobQueue,
    notifications: NotificationService,
    plugins: ExtismPluginRuntime,
    clock: Arc<dyn Clock>,
    timeouts: TimeoutPolicy,
    webhook_allowed_hosts: Vec<String>,
}

impl WorkflowEngine {
    pub fn new(
        db: Db,
        access: Arc<dyn AccessEvaluator>,
        jobs: JobQueue,
        notifications: NotificationService,
        plugins: ExtismPluginRuntime,
        clock: Arc<dyn Clock>,
        timeouts: TimeoutPolicy,
    ) -> Self {
        Self {
            db,
            access,
            jobs,
            notifications,
            plugins,
            clock,
            timeouts,
            webhook_allowed_hosts: Vec::new(),
        }
    }

    pub fn with_webhook_allowed_hosts(mut self, hosts: Vec<String>) -> Self {
        self.webhook_allowed_hosts = hosts;
        self
    }

    pub async fn create(
        &self,
        owner_id: UserId,
        input: CreateWorkflowInput,
    ) -> ApiResult<WorkflowDto> {
        if input.trigger.trim().is_empty() {
            return Err(ApiError::BadRequest(
                "workflow trigger must not be empty".into(),
            ));
        }
        validate_steps(&input.steps)?;

        let mut tx = self.db.begin().await?;
        let wf_row = sqlx::query(
            "INSERT INTO workflows (owner_id, trigger, name, description, enabled, logging)
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING id, owner_id, trigger, name, description, enabled, logging, created_at, updated_at",
        )
        .bind(owner_id.into_inner())
        .bind(input.trigger.trim())
        .bind(input.name.as_deref())
        .bind(input.description.as_deref())
        .bind(input.enabled)
        .bind(input.logging)
        .fetch_one(tx.as_conn())
        .await?;

        let wf_uuid: Uuid = wf_row.get("id");
        let steps = insert_steps(&mut tx, wf_uuid, &input.steps).await?;
        tx.commit().await?;

        Ok(WorkflowDto {
            id: WorkflowId::from_uuid(wf_uuid),
            owner_id,
            trigger: wf_row.get("trigger"),
            name: wf_row.get("name"),
            description: wf_row.get("description"),
            enabled: wf_row.get("enabled"),
            logging: wf_row.get("logging"),
            steps,
            created_at: wf_row.get("created_at"),
            updated_at: wf_row.get("updated_at"),
        })
    }

    pub async fn list(&self, owner_id: UserId) -> ApiResult<Vec<WorkflowDto>> {
        let wf_rows = sqlx::query(
            "SELECT id, owner_id, trigger, name, description, enabled, logging, created_at, updated_at
               FROM workflows
              WHERE owner_id = $1
              ORDER BY created_at DESC",
        )
        .bind(owner_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let mut out = Vec::with_capacity(wf_rows.len());
        for r in wf_rows {
            let wf_uuid: Uuid = r.get("id");
            let steps = self.fetch_steps(wf_uuid).await?;
            out.push(WorkflowDto {
                id: WorkflowId::from_uuid(wf_uuid),
                owner_id,
                trigger: r.get("trigger"),
                name: r.get("name"),
                description: r.get("description"),
                enabled: r.get("enabled"),
                logging: r.get("logging"),
                steps,
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            });
        }
        Ok(out)
    }

    pub async fn get(&self, owner_id: UserId, workflow_id: WorkflowId) -> ApiResult<WorkflowDto> {
        let r = sqlx::query(
            "SELECT id, owner_id, trigger, name, description, enabled, logging, created_at, updated_at
               FROM workflows
              WHERE id = $1 AND owner_id = $2",
        )
        .bind(workflow_id.into_inner())
        .bind(owner_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("workflow {workflow_id} not found")))?;

        let steps = self.fetch_steps(workflow_id.into_inner()).await?;
        Ok(WorkflowDto {
            id: workflow_id,
            owner_id,
            trigger: r.get("trigger"),
            name: r.get("name"),
            description: r.get("description"),
            enabled: r.get("enabled"),
            logging: r.get("logging"),
            steps,
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn update(
        &self,
        owner_id: UserId,
        workflow_id: WorkflowId,
        input: UpdateWorkflowInput,
    ) -> ApiResult<WorkflowDto> {
        if let Some(ref t) = input.trigger
            && t.trim().is_empty()
        {
            return Err(ApiError::BadRequest(
                "workflow trigger must not be empty".into(),
            ));
        }
        if let Some(ref steps) = input.steps {
            validate_steps(steps)?;
        }

        let mut tx = self.db.begin().await?;
        let existing = sqlx::query(
            "SELECT trigger, name, description, enabled, logging
               FROM workflows
              WHERE id = $1 AND owner_id = $2
              FOR UPDATE",
        )
        .bind(workflow_id.into_inner())
        .bind(owner_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("workflow {workflow_id} not found")))?;

        let trigger = input
            .trigger
            .map(|t| t.trim().to_string())
            .unwrap_or_else(|| existing.get("trigger"));
        let name = input.name.or_else(|| existing.get("name"));
        let description = input.description.or_else(|| existing.get("description"));
        let enabled = input.enabled.unwrap_or_else(|| existing.get("enabled"));
        let logging = input.logging.unwrap_or_else(|| existing.get("logging"));

        let updated = sqlx::query(
            "UPDATE workflows
                SET trigger = $3,
                    name = $4,
                    description = $5,
                    enabled = $6,
                    logging = $7
              WHERE id = $1 AND owner_id = $2
             RETURNING id, owner_id, trigger, name, description, enabled, logging, created_at, updated_at",
        )
        .bind(workflow_id.into_inner())
        .bind(owner_id.into_inner())
        .bind(&trigger)
        .bind(&name)
        .bind(&description)
        .bind(enabled)
        .bind(logging)
        .fetch_one(tx.as_conn())
        .await?;

        if let Some(ref steps_in) = input.steps {
            sqlx::query("DELETE FROM workflow_steps WHERE workflow_id = $1")
                .bind(workflow_id.into_inner())
                .execute(tx.as_conn())
                .await?;
            insert_steps(&mut tx, workflow_id.into_inner(), steps_in).await?;
        }

        tx.commit().await?;

        let steps = self.fetch_steps(workflow_id.into_inner()).await?;
        Ok(WorkflowDto {
            id: workflow_id,
            owner_id,
            trigger: updated.get("trigger"),
            name: updated.get("name"),
            description: updated.get("description"),
            enabled: updated.get("enabled"),
            logging: updated.get("logging"),
            steps,
            created_at: updated.get("created_at"),
            updated_at: updated.get("updated_at"),
        })
    }

    pub async fn delete(&self, owner_id: UserId, workflow_id: WorkflowId) -> ApiResult<()> {
        let res = sqlx::query("DELETE FROM workflows WHERE id = $1 AND owner_id = $2")
            .bind(workflow_id.into_inner())
            .bind(owner_id.into_inner())
            .execute(self.db.pool())
            .await?;
        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound(format!("workflow {workflow_id} not found")));
        }
        Ok(())
    }

    /// Export a workflow definition for sharing, stripping all internal IDs and secret values.
    pub async fn get_share_export(
        &self,
        owner_id: UserId,
        workflow_id: WorkflowId,
    ) -> ApiResult<WorkflowShareExportDto> {
        let wf = self.get(owner_id, workflow_id).await?;

        let mut exported_steps = Vec::with_capacity(wf.steps.len());
        for step in wf.steps {
            let (plugin_name, plugin_method_name) = if let Some(pmid) = step.plugin_method_id {
                let row = sqlx::query(
                    "SELECT p.name AS plugin_name, pm.name AS method_name
                       FROM plugin_methods pm
                       JOIN plugins p ON p.id = pm.plugin_id
                      WHERE pm.id = $1",
                )
                .bind(pmid)
                .fetch_optional(self.db.pool())
                .await?;
                match row {
                    Some(r) => (Some(r.get("plugin_name")), Some(r.get("method_name"))),
                    None => (None, None),
                }
            } else {
                (None, None)
            };

            let sanitized_config = step.config.as_ref().map(sanitize_export_config);
            exported_steps.push(WorkflowShareExportStepDto {
                plugin_name,
                plugin_method_name,
                builtin_action: step.builtin_action,
                enabled: step.enabled,
                config: sanitized_config,
                step_order: step.step_order,
            });
        }

        Ok(WorkflowShareExportDto {
            schema_version: 1,
            trigger: wf.trigger,
            name: wf.name,
            description: wf.description,
            steps: exported_steps,
        })
    }

    pub fn list_triggers(&self) -> Vec<WorkflowTriggerInfo> {
        vec![
            WorkflowTriggerInfo {
                trigger: "AssetUpload".into(),
                description: "Triggered after a new asset upload completes".into(),
            },
            WorkflowTriggerInfo {
                trigger: "AssetCreate".into(),
                description: "Triggered when a new asset is ingested".into(),
            },
            WorkflowTriggerInfo {
                trigger: "AssetUpdate".into(),
                description: "Triggered when asset metadata or attributes change".into(),
            },
            WorkflowTriggerInfo {
                trigger: "AssetFavorite".into(),
                description: "Triggered when an asset is favorited".into(),
            },
            WorkflowTriggerInfo {
                trigger: "AssetTrash".into(),
                description: "Triggered when an asset is moved to trash".into(),
            },
            WorkflowTriggerInfo {
                trigger: "AlbumAssetAdd".into(),
                description: "Triggered when an asset is added to an album".into(),
            },
            WorkflowTriggerInfo {
                trigger: "PersonRecognized".into(),
                description: "Triggered when a person face match is assigned".into(),
            },
            WorkflowTriggerInfo {
                trigger: "Manual".into(),
                description: "Triggered manually on selected assets".into(),
            },
        ]
    }

    pub async fn get_logs(
        &self,
        owner_id: UserId,
        workflow_id: WorkflowId,
        limit: i64,
    ) -> ApiResult<Vec<WorkflowLogDto>> {
        // Verify ownership first
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM workflows WHERE id = $1 AND owner_id = $2)",
        )
        .bind(workflow_id.into_inner())
        .bind(owner_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;
        if !exists {
            return Err(ApiError::NotFound(format!("workflow {workflow_id} not found")));
        }

        let rows = sqlx::query(
            "SELECT id, workflow_id, workflow_step_id, run_id, trigger_data_id, result, message, created_at
               FROM workflow_logs
              WHERE workflow_id = $1
              ORDER BY created_at DESC, id DESC
              LIMIT $2",
        )
        .bind(workflow_id.into_inner())
        .bind(limit.clamp(1, 1000))
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| {
                let res_str: String = r.get("result");
                WorkflowLogDto {
                    id: r.get("id"),
                    workflow_id: WorkflowId::from_uuid(r.get("workflow_id")),
                    workflow_step_id: r.get("workflow_step_id"),
                    run_id: r.get("run_id"),
                    trigger_data_id: r.get("trigger_data_id"),
                    result: parse_workflow_result(&res_str),
                    message: r.get("message"),
                    created_at: r.get("created_at"),
                }
            })
            .collect())
    }

    /// Dispatch all enabled workflows owned by `owner_id` matching `trigger` for `asset_id`.
    pub async fn dispatch_asset_trigger(
        &self,
        owner_id: UserId,
        trigger: &str,
        asset_id: AssetId,
    ) -> ApiResult<Vec<WorkflowRunResult>> {
        let wf_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM workflows WHERE owner_id = $1 AND trigger = $2 AND enabled = true ORDER BY created_at ASC",
        )
        .bind(owner_id.into_inner())
        .bind(trigger)
        .fetch_all(self.db.pool())
        .await?;

        let mut runs = Vec::with_capacity(wf_ids.len());
        for id in wf_ids {
            let run = self
                .execute_workflow(WorkflowId::from_uuid(id), asset_id)
                .await?;
            runs.push(run);
        }
        Ok(runs)
    }

    /// Execute a single workflow on `asset_id` strictly as the workflow owner's non-elevated
    /// `Principal::service_for_user` + `AccessEvaluator` (locked assets are never accessible).
    pub async fn execute_workflow(
        &self,
        workflow_id: WorkflowId,
        asset_id: AssetId,
    ) -> ApiResult<WorkflowRunResult> {
        let wf_row = sqlx::query(
            "SELECT w.id, w.owner_id, w.trigger, w.enabled, w.logging, u.cluster_group_id
               FROM workflows w
               JOIN users u ON u.id = w.owner_id
              WHERE w.id = $1 AND u.status = 'active' AND u.deleted_at IS NULL",
        )
        .bind(workflow_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("workflow {workflow_id} not found")))?;

        let owner_id = UserId::from_uuid(wf_row.get("owner_id"));
        let cluster_group_id = immich_core::ClusterGroupId::from_uuid(wf_row.get("cluster_group_id"));
        let trigger: String = wf_row.get("trigger");
        let enabled: bool = wf_row.get("enabled");
        let logging: bool = wf_row.get("logging");

        let run_id = Uuid::now_v7();

        if !enabled {
            return Ok(WorkflowRunResult {
                workflow_id,
                run_id,
                final_result: WorkflowResult::Halted,
                steps: Vec::new(),
            });
        }

        // Execute strictly as non-elevated service principal (cannot bypass locked vault or grants)
        let principal = Principal::service_for_user(owner_id, cluster_group_id);
        let can_read = self
            .access
            .check_access(
                &principal,
                ResourceKind::Asset,
                Permission::AssetRead,
                asset_id.into_inner(),
            )
            .await?;

        if !can_read {
            if logging {
                self.record_log(
                    workflow_id,
                    None,
                    run_id,
                    Some(asset_id.into_inner()),
                    WorkflowResult::Halted,
                    Some("asset not accessible by non-elevated owner service principal"),
                )
                .await?;
            }
            return Ok(WorkflowRunResult {
                workflow_id,
                run_id,
                final_result: WorkflowResult::Halted,
                steps: Vec::new(),
            });
        }

        let steps = self.fetch_enabled_steps(workflow_id.into_inner()).await?;
        let mut outcomes = Vec::with_capacity(steps.len());
        let mut final_result = WorkflowResult::Completed;

        for step in steps {
            let exec_res = if let Some(ref action) = step.builtin_action {
                self.execute_builtin_step(&principal, action, asset_id, step.config.as_ref())
                    .await
            } else if let Some(method_id) = step.plugin_method_id {
                self.execute_plugin_step(&principal, method_id, &trigger, asset_id, step.config.as_ref())
                    .await
            } else {
                Err(ApiError::Internal("workflow step has neither action nor plugin method".into()))
            };

            match exec_res {
                Ok(StepOutcome::Completed(msg)) => {
                    if logging {
                        self.record_log(
                            workflow_id,
                            Some(step.id),
                            run_id,
                            Some(asset_id.into_inner()),
                            WorkflowResult::Completed,
                            msg.as_deref(),
                        )
                        .await?;
                    }
                    outcomes.push(WorkflowStepRunOutcome {
                        step_id: step.id,
                        result: WorkflowResult::Completed,
                        message: msg,
                    });
                }
                Ok(StepOutcome::Halted(msg)) => {
                    if logging {
                        self.record_log(
                            workflow_id,
                            Some(step.id),
                            run_id,
                            Some(asset_id.into_inner()),
                            WorkflowResult::Halted,
                            Some(&msg),
                        )
                        .await?;
                    }
                    outcomes.push(WorkflowStepRunOutcome {
                        step_id: step.id,
                        result: WorkflowResult::Halted,
                        message: Some(msg),
                    });
                    final_result = WorkflowResult::Halted;
                    break;
                }
                Err(err) => {
                    let msg = err.to_string();
                    if logging {
                        self.record_log(
                            workflow_id,
                            Some(step.id),
                            run_id,
                            Some(asset_id.into_inner()),
                            WorkflowResult::Error,
                            Some(&msg),
                        )
                        .await?;
                    }
                    outcomes.push(WorkflowStepRunOutcome {
                        step_id: step.id,
                        result: WorkflowResult::Error,
                        message: Some(msg),
                    });
                    final_result = WorkflowResult::Error;
                    break;
                }
            }
        }

        Ok(WorkflowRunResult {
            workflow_id,
            run_id,
            final_result,
            steps: outcomes,
        })
    }

    async fn execute_builtin_step(
        &self,
        principal: &Principal,
        action: &str,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        match action {
            BUILTIN_FILTER_SEARCH_AST => self.exec_filter_search_ast(principal, asset_id, config).await,
            BUILTIN_ACTION_ADD_TAG => self.exec_add_tag(principal, asset_id, config).await,
            BUILTIN_ACTION_ADD_TO_ALBUM => self.exec_add_to_album(principal, asset_id, config).await,
            BUILTIN_ACTION_SET_FAVORITE => self.exec_set_favorite(principal, asset_id, config).await,
            BUILTIN_ACTION_SET_ARCHIVED => self.exec_set_archived(principal, asset_id, config).await,
            BUILTIN_ACTION_NOTIFY_USER => self.exec_notify_user(principal, asset_id, config).await,
            BUILTIN_ACTION_ENQUEUE_JOB => self.exec_enqueue_job(asset_id, config).await,
            BUILTIN_ACTION_WEBHOOK => self.exec_webhook(principal, asset_id, config).await,
            other => Err(ApiError::BadRequest(format!(
                "unsupported builtin workflow action: {other}"
            ))),
        }
    }

    async fn execute_plugin_step(
        &self,
        principal: &Principal,
        plugin_method_id: Uuid,
        trigger: &str,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let input = serde_json::json!({
            "assetId": asset_id,
            "ownerId": principal.user_id,
            "trigger": trigger,
            "config": config.cloned().unwrap_or(serde_json::Value::Null),
        });
        let out = self
            .plugins
            .execute_method_by_id(plugin_method_id, &input)
            .await?;
        if out.get("halt").and_then(|v| v.as_bool()) == Some(true) {
            let reason = out
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("plugin requested halt")
                .to_string();
            return Ok(StepOutcome::Halted(reason));
        }
        Ok(StepOutcome::Completed(
            out.get("message")
                .and_then(|v| v.as_str())
                .map(str::to_string),
        ))
    }

    async fn exec_filter_search_ast(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let filter = parse_search_filter_config(config)?;
        let now = self.clock.now();
        let scope = AssetScope::resolve(&self.db, principal, &filter, now, false).await?;

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT a.id FROM assets a LEFT JOIN asset_exif e ON e.asset_id = a.id WHERE ",
        );
        compile_search_where(&filter, &scope, &mut qb)?;
        qb.push(" AND a.id = ");
        qb.push_bind(asset_id.into_inner());
        qb.push(" LIMIT 1");

        let matched: Option<Uuid> = qb
            .build_query_scalar()
            .fetch_optional(self.db.pool())
            .await?;

        if matched.is_some() {
            Ok(StepOutcome::Completed(Some(
                "asset matched Search v2 filter predicate".into(),
            )))
        } else {
            Ok(StepOutcome::Halted(
                "asset did not match filter.search_ast predicate".into(),
            ))
        }
    }

    async fn exec_add_tag(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let can_update = self
            .access
            .check_access(
                principal,
                ResourceKind::Asset,
                Permission::AssetUpdate,
                asset_id.into_inner(),
            )
            .await?;
        if !can_update {
            return Err(ApiError::Forbidden("no asset.update access".into()));
        }

        let cfg = config.ok_or_else(|| {
            ApiError::BadRequest("action.add_tag requires config with tagId, tagIds, or tagValue".into())
        })?;
        let owner_uuid = principal.user_id.into_inner();

        let mut tag_ids: Vec<Uuid> = Vec::new();
        if let Some(id_val) = cfg.get("tagId").or_else(|| cfg.get("tag_id"))
            && let Some(s) = id_val.as_str()
        {
            let tid = Uuid::parse_str(s)
                .map_err(|e| ApiError::BadRequest(format!("invalid tagId: {e}")))?;
            tag_ids.push(tid);
        }
        if let Some(arr) = cfg
            .get("tagIds")
            .or_else(|| cfg.get("tag_ids"))
            .and_then(|v| v.as_array())
        {
            for item in arr {
                let s = item
                    .as_str()
                    .ok_or_else(|| ApiError::BadRequest("tagIds entries must be UUID strings".into()))?;
                let tid = Uuid::parse_str(s)
                    .map_err(|e| ApiError::BadRequest(format!("invalid tagIds entry: {e}")))?;
                tag_ids.push(tid);
            }
        }

        let mut tx = self.db.begin().await?;

        if !tag_ids.is_empty() {
            let unique: HashSet<Uuid> = tag_ids.iter().copied().collect();
            let unique_vec: Vec<Uuid> = unique.iter().copied().collect();
            let owned_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM tags WHERE id = ANY($1) AND user_id = $2",
            )
            .bind(&unique_vec)
            .bind(owner_uuid)
            .fetch_one(tx.as_conn())
            .await?;
            if owned_count as usize != unique.len() {
                return Err(ApiError::NotFound("one or more tags not found for owner".into()));
            }
        }

        if let Some(val) = cfg
            .get("tagValue")
            .or_else(|| cfg.get("tag_value"))
            .and_then(|v| v.as_str())
        {
            let trimmed = val.trim();
            if trimmed.is_empty() {
                return Err(ApiError::BadRequest("tagValue must not be empty".into()));
            }
            let tid: Uuid = sqlx::query_scalar(
                "INSERT INTO tags (user_id, value)
                 VALUES ($1, $2)
                 ON CONFLICT (user_id, value) DO UPDATE SET value = EXCLUDED.value
                 RETURNING id",
            )
            .bind(owner_uuid)
            .bind(trimmed)
            .fetch_one(tx.as_conn())
            .await?;

            sqlx::query(
                "INSERT INTO tag_closure (ancestor_id, descendant_id, depth)
                 VALUES ($1, $1, 0)
                 ON CONFLICT DO NOTHING",
            )
            .bind(tid)
            .execute(tx.as_conn())
            .await?;

            tag_ids.push(tid);
        }

        if tag_ids.is_empty() {
            return Err(ApiError::BadRequest(
                "action.add_tag requires tagId, tagIds, or tagValue".into(),
            ));
        }

        for tid in &tag_ids {
            sqlx::query(
                "INSERT INTO tag_assets (tag_id, asset_id)
                 VALUES ($1, $2)
                 ON CONFLICT DO NOTHING",
            )
            .bind(tid)
            .bind(asset_id.into_inner())
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        Ok(StepOutcome::Completed(Some(format!(
            "added {} tag(s) to asset",
            tag_ids.len()
        ))))
    }

    async fn exec_add_to_album(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let cfg = config.ok_or_else(|| {
            ApiError::BadRequest("action.add_to_album requires config with albumId".into())
        })?;
        let album_str = cfg
            .get("albumId")
            .or_else(|| cfg.get("album_id"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| ApiError::BadRequest("action.add_to_album requires albumId".into()))?;
        let album_id = Uuid::parse_str(album_str)
            .map_err(|e| ApiError::BadRequest(format!("invalid albumId: {e}")))?;

        let can_album = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumAssetCreate,
                album_id,
            )
            .await?;
        if !can_album {
            return Err(ApiError::Forbidden("no albumAsset.create access".into()));
        }

        // Enforce write role on album (viewer cannot mutate album contents)
        let is_writer: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM v_album_users
                 WHERE album_id = $1 AND user_id = $2 AND role IN ('owner','editor')
             )",
        )
        .bind(album_id)
        .bind(principal.user_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;
        if !is_writer {
            return Err(ApiError::Forbidden(
                "album role does not allow adding assets".into(),
            ));
        }

        // Never allow adding locked or deleted assets into albums
        let asset_eligible: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM assets
                 WHERE id = $1 AND status <> 'deleted' AND visibility <> 'locked'
             )",
        )
        .bind(asset_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;
        if !asset_eligible {
            return Err(ApiError::Forbidden(
                "locked or deleted assets cannot be added to albums".into(),
            ));
        }

        sqlx::query(
            "INSERT INTO album_assets (album_id, asset_id, added_by_user_id)
             VALUES ($1, $2, $3)
             ON CONFLICT DO NOTHING",
        )
        .bind(album_id)
        .bind(asset_id.into_inner())
        .bind(principal.user_id.into_inner())
        .execute(self.db.pool())
        .await?;

        Ok(StepOutcome::Completed(Some(format!(
            "added asset to album {album_id}"
        ))))
    }

    async fn exec_set_favorite(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let can_update = self
            .access
            .check_access(
                principal,
                ResourceKind::Asset,
                Permission::AssetUpdate,
                asset_id.into_inner(),
            )
            .await?;
        if !can_update {
            return Err(ApiError::Forbidden("no asset.update access".into()));
        }

        let is_favorite = config
            .and_then(|c| c.get("isFavorite").or_else(|| c.get("favorite")))
            .and_then(|v| v.as_bool())
            .unwrap_or(true);

        let res = sqlx::query(
            "UPDATE assets
                SET is_favorite = $2
              WHERE id = $1 AND owner_id = $3 AND status <> 'deleted' AND visibility <> 'locked'",
        )
        .bind(asset_id.into_inner())
        .bind(is_favorite)
        .bind(principal.user_id.into_inner())
        .execute(self.db.pool())
        .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::Forbidden(
                "asset cannot be updated (not owned or locked)".into(),
            ));
        }

        Ok(StepOutcome::Completed(Some(format!(
            "set is_favorite = {is_favorite}"
        ))))
    }

    async fn exec_set_archived(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let can_update = self
            .access
            .check_access(
                principal,
                ResourceKind::Asset,
                Permission::AssetUpdate,
                asset_id.into_inner(),
            )
            .await?;
        if !can_update {
            return Err(ApiError::Forbidden("no asset.update access".into()));
        }

        let is_archived = config
            .and_then(|c| c.get("isArchived").or_else(|| c.get("archived")))
            .and_then(|v| v.as_bool())
            .unwrap_or(true);
        let visibility = if is_archived { "archive" } else { "timeline" };

        let res = sqlx::query(
            "UPDATE assets
                SET visibility = $2
              WHERE id = $1 AND owner_id = $3 AND status <> 'deleted' AND visibility <> 'locked'",
        )
        .bind(asset_id.into_inner())
        .bind(visibility)
        .bind(principal.user_id.into_inner())
        .execute(self.db.pool())
        .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::Forbidden(
                "asset cannot be updated (not owned or locked)".into(),
            ));
        }

        Ok(StepOutcome::Completed(Some(format!(
            "set visibility = {visibility}"
        ))))
    }

    async fn exec_notify_user(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let title = config
            .and_then(|c| c.get("title"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Workflow notification")
            .to_string();
        let description = config
            .and_then(|c| c.get("description"))
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let level = config
            .and_then(|c| c.get("level"))
            .and_then(|v| v.as_str())
            .map(level_from_str)
            .unwrap_or(immich_core::NotificationLevel::Info);
        let notification_type = config
            .and_then(|c| c.get("type"))
            .and_then(|v| v.as_str())
            .map(type_from_str)
            .unwrap_or(immich_core::NotificationType::Custom);

        let mut data_obj = config
            .and_then(|c| c.get("data"))
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default();
        data_obj.insert(
            "assetId".into(),
            serde_json::json!(asset_id.into_inner().to_string()),
        );

        let created = self
            .notifications
            .create(CreateNotificationInput {
                user_id: Some(principal.user_id),
                level,
                notification_type,
                title,
                description,
                data: Some(serde_json::Value::Object(data_obj)),
            })
            .await?;

        Ok(StepOutcome::Completed(Some(format!(
            "created notification {}",
            created.id
        ))))
    }

    async fn exec_enqueue_job(
        &self,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let cfg = config.ok_or_else(|| {
            ApiError::BadRequest("action.enqueue_job requires config with job name".into())
        })?;
        let job_kind = cfg
            .get("job")
            .and_then(|v| v.as_str())
            .ok_or_else(|| ApiError::BadRequest("action.enqueue_job requires config.job".into()))?;
        let force = cfg
            .get("force")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);

        let job = match job_kind {
            "GenerateThumbnails" | "AssetGenerateThumbnails" => {
                Job::GenerateThumbnails { asset_id, force }
            }
            "ExtractMetadata" | "AssetExtractMetadata" => Job::ExtractMetadata { asset_id, force },
            "EncodeVideo" | "AssetEncodeVideo" => Job::EncodeVideo { asset_id, force },
            "DetectFaces" | "AssetDetectFaces" => Job::DetectFaces { asset_id, force },
            "SmartSearchEmbed" | "SmartSearch" => Job::SmartSearchEmbed {
                asset_id,
                space_id: cfg
                    .get("spaceId")
                    .and_then(|v| v.as_str())
                    .and_then(|s| Uuid::parse_str(s).ok())
                    .map(EmbeddingSpaceId::from_uuid),
                force,
            },
            "OcrExtract" | "Ocr" => Job::OcrExtract { asset_id, force },
            "VlmCaption" => Job::VlmCaption { asset_id, force },
            other => {
                return Err(ApiError::BadRequest(format!(
                    "unsupported or restricted workflow job '{other}'"
                )));
            }
        };

        let job_id = self.jobs.enqueue_now(&job, 0, None).await?;
        Ok(StepOutcome::Completed(Some(format!(
            "enqueued job {job_id} ({job_kind})"
        ))))
    }

    async fn exec_webhook(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        config: Option<&serde_json::Value>,
    ) -> ApiResult<StepOutcome> {
        let cfg = config.ok_or_else(|| {
            ApiError::BadRequest("action.webhook requires config with url".into())
        })?;
        let url = cfg
            .get("url")
            .and_then(|v| v.as_str())
            .ok_or_else(|| ApiError::BadRequest("action.webhook requires config.url".into()))?;

        let method_str = cfg
            .get("method")
            .and_then(|v| v.as_str())
            .unwrap_or("POST");
        let method = Method::from_bytes(method_str.to_ascii_uppercase().as_bytes())
            .map_err(|e| ApiError::BadRequest(format!("invalid HTTP method '{method_str}': {e}")))?;

        let allowed_hosts: Vec<String> = if !self.webhook_allowed_hosts.is_empty() {
            self.webhook_allowed_hosts.clone()
        } else {
            cfg.get("allowedHosts")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|item| item.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default()
        };

        let mut headers = HeaderMap::new();
        if let Some(hdrs) = cfg.get("headers").and_then(|v| v.as_object()) {
            for (k, v) in hdrs {
                if let Some(val_str) = v.as_str() {
                    let name = HeaderName::from_bytes(k.as_bytes()).map_err(|e| {
                        ApiError::BadRequest(format!("invalid webhook header '{k}': {e}"))
                    })?;
                    let val = HeaderValue::from_str(val_str).map_err(|e| {
                        ApiError::BadRequest(format!("invalid webhook header value for '{k}': {e}"))
                    })?;
                    headers.insert(name, val);
                }
            }
        }

        let body_bytes = if let Some(body_val) = cfg.get("body") {
            match body_val {
                serde_json::Value::String(s) => Some(s.as_bytes().to_vec()),
                other => {
                    if !headers.contains_key(CONTENT_TYPE) {
                        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
                    }
                    Some(
                        serde_json::to_vec(other)
                            .map_err(|e| ApiError::Internal(format!("serialize webhook body: {e}")))?,
                    )
                }
            }
        } else if method == Method::POST || method == Method::PUT || method == Method::PATCH {
            if !headers.contains_key(CONTENT_TYPE) {
                headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
            }
            let default_payload = serde_json::json!({
                "assetId": asset_id,
                "ownerId": principal.user_id,
            });
            Some(
                serde_json::to_vec(&default_payload)
                    .map_err(|e| ApiError::Internal(format!("serialize webhook body: {e}")))?,
            )
        } else {
            None
        };

        let guard = SsrfGuard::new(allowed_hosts, self.timeouts.clone());
        let resp = guard
            .send_request(method, url, Some(&headers), body_bytes)
            .await?;

        if resp.status >= 400 {
            return Err(ApiError::BadRequest(format!(
                "webhook returned HTTP status {}",
                resp.status
            )));
        }

        Ok(StepOutcome::Completed(Some(format!(
            "webhook HTTP {} ({} bytes)",
            resp.status,
            resp.body.len()
        ))))
    }

    async fn fetch_steps(&self, workflow_uuid: Uuid) -> ApiResult<Vec<WorkflowStepDto>> {
        let rows = sqlx::query(
            "SELECT id, workflow_id, plugin_method_id, builtin_action, enabled, config, step_order
               FROM workflow_steps
              WHERE workflow_id = $1
              ORDER BY step_order ASC, id ASC",
        )
        .bind(workflow_uuid)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(row_to_step_dto).collect())
    }

    async fn fetch_enabled_steps(&self, workflow_uuid: Uuid) -> ApiResult<Vec<WorkflowStepDto>> {
        let rows = sqlx::query(
            "SELECT id, workflow_id, plugin_method_id, builtin_action, enabled, config, step_order
               FROM workflow_steps
              WHERE workflow_id = $1 AND enabled = true
              ORDER BY step_order ASC, id ASC",
        )
        .bind(workflow_uuid)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(row_to_step_dto).collect())
    }

    async fn record_log(
        &self,
        workflow_id: WorkflowId,
        workflow_step_id: Option<Uuid>,
        run_id: Uuid,
        trigger_data_id: Option<Uuid>,
        result: WorkflowResult,
        message: Option<&str>,
    ) -> ApiResult<()> {
        sqlx::query(
            "INSERT INTO workflow_logs (workflow_id, workflow_step_id, run_id, trigger_data_id, result, message)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(workflow_id.into_inner())
        .bind(workflow_step_id)
        .bind(run_id)
        .bind(trigger_data_id)
        .bind(workflow_result_to_str(result))
        .bind(message)
        .execute(self.db.pool())
        .await?;
        Ok(())
    }
}

fn validate_steps(steps: &[WorkflowStepInput]) -> ApiResult<()> {
    for (idx, step) in steps.iter().enumerate() {
        match (&step.plugin_method_id, &step.builtin_action) {
            (Some(_), None) => {}
            (None, Some(action)) => {
                if !ALL_BUILTIN_ACTIONS.contains(&action.as_str()) {
                    return Err(ApiError::BadRequest(format!(
                        "step {idx}: unknown builtin_action '{action}'"
                    )));
                }
                if action == BUILTIN_FILTER_SEARCH_AST {
                    let filter = parse_search_filter_config(step.config.as_ref())?;
                    filter.validate()?;
                }
            }
            _ => {
                return Err(ApiError::BadRequest(format!(
                    "step {idx}: must specify exactly one of plugin_method_id or builtin_action"
                )));
            }
        }
    }
    Ok(())
}

async fn insert_steps(
    tx: &mut immich_db::Tx<'_>,
    workflow_uuid: Uuid,
    steps: &[WorkflowStepInput],
) -> ApiResult<Vec<WorkflowStepDto>> {
    let mut out = Vec::with_capacity(steps.len());
    for (idx, step) in steps.iter().enumerate() {
        let order = step.step_order.unwrap_or(idx as i32);
        if order < 0 {
            return Err(ApiError::BadRequest("step_order must be >= 0".into()));
        }
        let row = sqlx::query(
            "INSERT INTO workflow_steps (workflow_id, plugin_method_id, builtin_action, enabled, config, step_order)
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING id, workflow_id, plugin_method_id, builtin_action, enabled, config, step_order",
        )
        .bind(workflow_uuid)
        .bind(step.plugin_method_id)
        .bind(step.builtin_action.as_deref())
        .bind(step.enabled)
        .bind(&step.config)
        .bind(order)
        .fetch_one(tx.as_conn())
        .await?;

        out.push(row_to_step_dto(&row));
    }
    Ok(out)
}

fn parse_search_filter_config(config: Option<&serde_json::Value>) -> ApiResult<SearchFilter> {
    let cfg = config.ok_or_else(|| {
        ApiError::BadRequest("filter.search_ast step requires config with SearchFilter AST".into())
    })?;
    let target = cfg.get("filter").unwrap_or(cfg);
    serde_json::from_value::<SearchFilter>(target.clone())
        .map_err(|e| ApiError::BadRequest(format!("invalid filter.search_ast config: {e}")))
}

fn row_to_step_dto(row: &sqlx::postgres::PgRow) -> WorkflowStepDto {
    WorkflowStepDto {
        id: row.get("id"),
        workflow_id: WorkflowId::from_uuid(row.get("workflow_id")),
        plugin_method_id: row.get("plugin_method_id"),
        builtin_action: row.get("builtin_action"),
        enabled: row.get("enabled"),
        config: row.get("config"),
        step_order: row.get("step_order"),
    }
}

fn workflow_result_to_str(res: WorkflowResult) -> &'static str {
    match res {
        WorkflowResult::Completed => "completed",
        WorkflowResult::Halted => "halted",
        WorkflowResult::Error => "error",
    }
}

fn parse_workflow_result(s: &str) -> WorkflowResult {
    match s {
        "completed" => WorkflowResult::Completed,
        "halted" => WorkflowResult::Halted,
        _ => WorkflowResult::Error,
    }
}

/// Recursively strip internal IDs and secret values from workflow step config for safe sharing.
pub fn sanitize_export_config(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut clean = serde_json::Map::new();
            for (k, v) in map {
                let lower = k.to_ascii_lowercase();
                if is_secret_key(&lower) {
                    clean.insert(k.clone(), serde_json::Value::String("[REDACTED]".into()));
                } else if is_id_key(&lower) {
                    // Strip internal entity UUIDs from share exports
                    continue;
                } else {
                    clean.insert(k.clone(), sanitize_export_config(v));
                }
            }
            serde_json::Value::Object(clean)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(sanitize_export_config).collect())
        }
        other => other.clone(),
    }
}

fn is_secret_key(lower: &str) -> bool {
    lower.contains("secret")
        || lower.contains("token")
        || lower.contains("password")
        || lower.contains("apikey")
        || lower.contains("api_key")
        || lower.contains("authorization")
        || lower.contains("bearer")
        || lower.contains("credential")
        || lower.contains("private_key")
        || lower.contains("privatekey")
        || lower == "x-api-key"
}

fn is_id_key(lower: &str) -> bool {
    lower == "id"
        || lower.ends_with("_id")
        || lower.ends_with("_ids")
        || (lower.ends_with("id") && lower.len() > 2 && !lower.ends_with("valid") && !lower.ends_with("grid"))
        || (lower.ends_with("ids") && lower.len() > 3)
}
