use crate::ssrf::SsrfGuard;
use chrono::{DateTime, Utc};
use extism::{Manifest, PluginBuilder, Wasm};
use immich_core::{ApiError, ApiResult, PluginId, TimeoutPolicy};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::collections::HashMap;
use std::time::Duration;
use uuid::Uuid;

const WASM_MAGIC: &[u8; 4] = b"\0asm";
const WASM_PAGE_BYTES: usize = 65_536;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginMethodDto {
    pub id: Uuid,
    pub plugin_id: PluginId,
    pub name: String,
    pub title: String,
    pub description: String,
    pub types: Vec<String>,
    pub host_functions: bool,
    pub allowed_hosts: Vec<String>,
    pub schema: Option<serde_json::Value>,
    pub ui_hints: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginDto {
    pub id: PluginId,
    pub enabled: bool,
    pub name: String,
    pub version: String,
    pub title: String,
    pub description: String,
    pub author: String,
    pub sha256_hash: String,
    pub templates: serde_json::Value,
    pub methods: Vec<PluginMethodDto>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginTemplateDto {
    pub plugin_id: PluginId,
    pub plugin_name: String,
    pub plugin_title: String,
    pub template: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterPluginMethodInput {
    pub name: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_method_types")]
    pub types: Vec<String>,
    #[serde(default)]
    pub host_functions: bool,
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    pub schema: Option<serde_json::Value>,
    #[serde(default)]
    pub ui_hints: Vec<String>,
}

fn default_method_types() -> Vec<String> {
    vec!["AssetV1".to_string()]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RegisterPluginInput {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub name: String,
    pub version: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub author: String,
    pub wasm_bytes: Vec<u8>,
    #[serde(default = "default_templates_json")]
    pub templates: serde_json::Value,
    #[serde(default)]
    pub methods: Vec<RegisterPluginMethodInput>,
}

fn default_true() -> bool {
    true
}

fn default_templates_json() -> serde_json::Value {
    serde_json::Value::Array(Vec::new())
}

#[derive(Clone)]
pub struct ExtismPluginRuntime {
    db: Db,
    timeouts: TimeoutPolicy,
}

impl ExtismPluginRuntime {
    pub fn new(db: Db, timeouts: TimeoutPolicy) -> Self {
        Self { db, timeouts }
    }

    pub fn timeouts(&self) -> &TimeoutPolicy {
        &self.timeouts
    }

    pub async fn register_plugin(&self, input: RegisterPluginInput) -> ApiResult<PluginDto> {
        if input.name.trim().is_empty() {
            return Err(ApiError::BadRequest("plugin name must not be empty".into()));
        }
        if input.version.trim().is_empty() {
            return Err(ApiError::BadRequest("plugin version must not be empty".into()));
        }
        validate_wasm_magic(&input.wasm_bytes)?;

        // Validate every method's allowed_hosts before persisting
        let mut sanitized_methods = Vec::with_capacity(input.methods.len());
        for m in input.methods {
            if m.name.trim().is_empty() {
                return Err(ApiError::BadRequest("plugin method name must not be empty".into()));
            }
            let validated_hosts =
                SsrfGuard::validate_allowed_hosts_list(&m.allowed_hosts, &self.timeouts).await?;
            sanitized_methods.push((m, validated_hosts));
        }

        let sha256_bytes = Sha256::digest(&input.wasm_bytes).to_vec();
        let sha256_hex = hex_encode(&sha256_bytes);

        let mut tx = self.db.begin().await?;
        let row = sqlx::query(
            "INSERT INTO plugins (enabled, name, version, title, description, author, wasm_bytes, templates, sha256_hash)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
             RETURNING id, enabled, name, version, title, description, author, templates, created_at, updated_at",
        )
        .bind(input.enabled)
        .bind(input.name.trim())
        .bind(input.version.trim())
        .bind(input.title.trim())
        .bind(&input.description)
        .bind(&input.author)
        .bind(&input.wasm_bytes)
        .bind(&input.templates)
        .bind(&sha256_bytes)
        .fetch_one(tx.as_conn())
        .await?;

        let plugin_uuid: Uuid = row.get("id");
        let plugin_id = PluginId::from_uuid(plugin_uuid);

        let mut methods = Vec::with_capacity(sanitized_methods.len());
        for (m, validated_hosts) in sanitized_methods {
            let m_row = sqlx::query(
                "INSERT INTO plugin_methods (plugin_id, name, title, description, types, host_functions, allowed_hosts, schema, ui_hints)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 RETURNING id, plugin_id, name, title, description, types, host_functions, allowed_hosts, schema, ui_hints",
            )
            .bind(plugin_uuid)
            .bind(m.name.trim())
            .bind(m.title.trim())
            .bind(&m.description)
            .bind(&m.types)
            .bind(m.host_functions)
            .bind(&validated_hosts)
            .bind(&m.schema)
            .bind(&m.ui_hints)
            .fetch_one(tx.as_conn())
            .await?;

            methods.push(row_to_method_dto(&m_row));
        }

        tx.commit().await?;

        Ok(PluginDto {
            id: plugin_id,
            enabled: row.get("enabled"),
            name: row.get("name"),
            version: row.get("version"),
            title: row.get("title"),
            description: row.get("description"),
            author: row.get("author"),
            sha256_hash: sha256_hex,
            templates: row.get("templates"),
            methods,
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn list_plugins(&self) -> ApiResult<Vec<PluginDto>> {
        let rows = sqlx::query(
            "SELECT id, enabled, name, version, title, description, author, templates, sha256_hash, created_at, updated_at
               FROM plugins
              ORDER BY created_at ASC",
        )
        .fetch_all(self.db.pool())
        .await?;

        let method_rows = sqlx::query(
            "SELECT id, plugin_id, name, title, description, types, host_functions, allowed_hosts, schema, ui_hints
               FROM plugin_methods
              ORDER BY name ASC",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut methods_by_plugin: HashMap<Uuid, Vec<PluginMethodDto>> = HashMap::new();
        for mr in method_rows {
            let pid: Uuid = mr.get("plugin_id");
            methods_by_plugin
                .entry(pid)
                .or_default()
                .push(row_to_method_dto(&mr));
        }

        Ok(rows
            .into_iter()
            .map(|r| {
                let id: Uuid = r.get("id");
                let hash_bytes: Vec<u8> = r.get("sha256_hash");
                PluginDto {
                    id: PluginId::from_uuid(id),
                    enabled: r.get("enabled"),
                    name: r.get("name"),
                    version: r.get("version"),
                    title: r.get("title"),
                    description: r.get("description"),
                    author: r.get("author"),
                    sha256_hash: hex_encode(&hash_bytes),
                    templates: r.get("templates"),
                    methods: methods_by_plugin.remove(&id).unwrap_or_default(),
                    created_at: r.get("created_at"),
                    updated_at: r.get("updated_at"),
                }
            })
            .collect())
    }

    pub async fn get_plugin(&self, plugin_id: PluginId) -> ApiResult<PluginDto> {
        let row = sqlx::query(
            "SELECT id, enabled, name, version, title, description, author, templates, sha256_hash, created_at, updated_at
               FROM plugins
              WHERE id = $1",
        )
        .bind(plugin_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("plugin {plugin_id} not found")))?;

        let method_rows = sqlx::query(
            "SELECT id, plugin_id, name, title, description, types, host_functions, allowed_hosts, schema, ui_hints
               FROM plugin_methods
              WHERE plugin_id = $1
              ORDER BY name ASC",
        )
        .bind(plugin_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let hash_bytes: Vec<u8> = row.get("sha256_hash");
        Ok(PluginDto {
            id: plugin_id,
            enabled: row.get("enabled"),
            name: row.get("name"),
            version: row.get("version"),
            title: row.get("title"),
            description: row.get("description"),
            author: row.get("author"),
            sha256_hash: hex_encode(&hash_bytes),
            templates: row.get("templates"),
            methods: method_rows.iter().map(row_to_method_dto).collect(),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn list_methods(&self, plugin_id: Option<PluginId>) -> ApiResult<Vec<PluginMethodDto>> {
        let rows = match plugin_id {
            Some(pid) => {
                sqlx::query(
                    "SELECT id, plugin_id, name, title, description, types, host_functions, allowed_hosts, schema, ui_hints
                       FROM plugin_methods
                      WHERE plugin_id = $1
                      ORDER BY name ASC",
                )
                .bind(pid.into_inner())
                .fetch_all(self.db.pool())
                .await?
            }
            None => {
                sqlx::query(
                    "SELECT pm.id, pm.plugin_id, pm.name, pm.title, pm.description, pm.types, pm.host_functions, pm.allowed_hosts, pm.schema, pm.ui_hints
                       FROM plugin_methods pm
                       JOIN plugins p ON p.id = pm.plugin_id
                      WHERE p.enabled = true
                      ORDER BY pm.name ASC",
                )
                .fetch_all(self.db.pool())
                .await?
            }
        };

        Ok(rows.iter().map(row_to_method_dto).collect())
    }

    pub async fn list_templates(&self) -> ApiResult<Vec<PluginTemplateDto>> {
        let rows = sqlx::query(
            "SELECT id, name, title, templates
               FROM plugins
              WHERE enabled = true
              ORDER BY created_at ASC",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut out = Vec::new();
        for r in rows {
            let plugin_id = PluginId::from_uuid(r.get("id"));
            let plugin_name: String = r.get("name");
            let plugin_title: String = r.get("title");
            let templates: serde_json::Value = r.get("templates");
            if let Some(arr) = templates.as_array() {
                for tpl in arr {
                    out.push(PluginTemplateDto {
                        plugin_id,
                        plugin_name: plugin_name.clone(),
                        plugin_title: plugin_title.clone(),
                        template: tpl.clone(),
                    });
                }
            }
        }
        Ok(out)
    }

    pub async fn delete_plugin(&self, plugin_id: PluginId) -> ApiResult<()> {
        let res = sqlx::query("DELETE FROM plugins WHERE id = $1")
            .bind(plugin_id.into_inner())
            .execute(self.db.pool())
            .await?;
        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound(format!("plugin {plugin_id} not found")));
        }
        Ok(())
    }

    pub async fn execute_method_by_id(
        &self,
        plugin_method_id: Uuid,
        input_json: &serde_json::Value,
    ) -> ApiResult<serde_json::Value> {
        let row = sqlx::query(
            "SELECT p.enabled, p.wasm_bytes, pm.name AS method_name, pm.allowed_hosts
               FROM plugin_methods pm
               JOIN plugins p ON p.id = pm.plugin_id
              WHERE pm.id = $1",
        )
        .bind(plugin_method_id)
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("plugin method {plugin_method_id} not found")))?;

        let enabled: bool = row.get("enabled");
        if !enabled {
            return Err(ApiError::Forbidden("plugin is disabled".into()));
        }

        let wasm_bytes: Vec<u8> = row.get("wasm_bytes");
        let method_name: String = row.get("method_name");
        let allowed_hosts: Vec<String> = row.get("allowed_hosts");

        Self::execute_plugin_method(
            wasm_bytes,
            &method_name,
            input_json,
            &allowed_hosts,
            &self.timeouts,
        )
        .await
    }

    /// Execute an Extism WASM plugin method inside a strictly sandboxed runtime:
    /// - Wall-clock timeout via `Manifest::with_timeout` + async outer `tokio::time::timeout`
    /// - Memory limit via `Manifest::with_memory_max` aligned with `timeouts.wasm_max_memory_bytes`
    /// - Compute limit via `PluginBuilder::with_fuel_limit(timeouts.wasm_fuel)`
    /// - WASI disabled (`with_wasi(false)`)
    /// - Empty `allowed_hosts` unless every host entry passes `SsrfGuard` validation
    /// - Runs inside `tokio::task::spawn_blocking` so worker threads never block
    pub async fn execute_plugin_method(
        plugin_bytes: Vec<u8>,
        method_name: &str,
        input_json: &serde_json::Value,
        allowed_hosts: &[String],
        timeouts: &TimeoutPolicy,
    ) -> ApiResult<serde_json::Value> {
        validate_wasm_magic(&plugin_bytes)?;
        if method_name.trim().is_empty() {
            return Err(ApiError::BadRequest("plugin method name must not be empty".into()));
        }

        let validated_hosts = if allowed_hosts.is_empty() {
            Vec::new()
        } else {
            SsrfGuard::validate_allowed_hosts_list(allowed_hosts, timeouts).await?
        };

        let wall_timeout = Duration::from_millis(timeouts.wasm_wall_ms.max(1));
        let max_pages = timeouts
            .wasm_max_memory_bytes
            .div_ceil(WASM_PAGE_BYTES)
            .max(1) as u32;
        let fuel_limit = timeouts.wasm_fuel.max(1);

        let mut manifest = Manifest::new([Wasm::data(plugin_bytes)])
            .with_timeout(wall_timeout)
            .with_memory_max(max_pages);
        manifest.memory.max_http_response_bytes =
            Some(crate::ssrf::DEFAULT_MAX_RESPONSE_BYTES as u64);
        manifest.memory.max_var_bytes = Some(1024 * 1024);

        if validated_hosts.is_empty() {
            manifest = manifest.disallow_all_hosts();
        } else {
            manifest = manifest.with_allowed_hosts(validated_hosts.into_iter());
        }

        let input_bytes = serde_json::to_vec(input_json)
            .map_err(|e| ApiError::Internal(format!("serialize plugin input: {e}")))?;
        let method = method_name.to_string();

        // Outer hard async deadline ensures compilation/instantiation cannot hang forever.
        let hard_deadline = wall_timeout + Duration::from_millis(2000);
        let join = tokio::task::spawn_blocking(move || -> ApiResult<Vec<u8>> {
            let mut plugin = PluginBuilder::new(manifest)
                .with_wasi(false)
                .with_fuel_limit(fuel_limit)
                .with_cache_disabled()
                .build()
                .map_err(|e| ApiError::BadRequest(format!("failed to load WASM plugin: {e}")))?;

            if !plugin.function_exists(&method) {
                return Err(ApiError::NotFound(format!(
                    "plugin method '{method}' does not exist or has invalid signature"
                )));
            }

            let out = plugin
                .call::<&[u8], Vec<u8>>(&method, &input_bytes)
                .map_err(|e| map_extism_error(&method, e))?;
            Ok(out)
        });

        let raw_out = tokio::time::timeout(hard_deadline, join)
            .await
            .map_err(|_| {
                ApiError::Timeout(format!(
                    "WASM plugin method '{method_name}' exceeded wall-clock timeout ({}ms)",
                    wall_timeout.as_millis()
                ))
            })?
            .map_err(|e| ApiError::Internal(format!("plugin blocking task panicked: {e}")))??;

        if raw_out.is_empty() {
            return Ok(serde_json::Value::Null);
        }

        serde_json::from_slice(&raw_out).map_err(|e| {
            ApiError::BadRequest(format!(
                "plugin method '{method_name}' returned non-JSON output: {e}"
            ))
        })
    }
}

fn validate_wasm_magic(bytes: &[u8]) -> ApiResult<()> {
    if bytes.len() < 8 || &bytes[..4] != WASM_MAGIC {
        return Err(ApiError::BadRequest(
            "invalid WASM binary: missing \\0asm magic header".into(),
        ));
    }
    Ok(())
}

fn map_extism_error(method: &str, err: extism::Error) -> ApiError {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("timeout") || lower.contains("interrupt") {
        ApiError::Timeout(format!("WASM plugin '{method}' timed out: {msg}"))
    } else if lower.contains("fuel") || lower.contains("oom") || lower.contains("memory") {
        ApiError::BadRequest(format!("WASM plugin '{method}' resource limit exceeded: {msg}"))
    } else {
        ApiError::BadRequest(format!("WASM plugin '{method}' failed: {msg}"))
    }
}

fn row_to_method_dto(row: &sqlx::postgres::PgRow) -> PluginMethodDto {
    PluginMethodDto {
        id: row.get("id"),
        plugin_id: PluginId::from_uuid(row.get("plugin_id")),
        name: row.get("name"),
        title: row.get("title"),
        description: row.get("description"),
        types: row.get("types"),
        host_functions: row.get("host_functions"),
        allowed_hosts: row.get("allowed_hosts"),
        schema: row.get("schema"),
        ui_hints: row.get("ui_hints"),
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}
