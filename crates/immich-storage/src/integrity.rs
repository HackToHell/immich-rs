use crate::hashing::compute_backend_sha256;
use chrono::{DateTime, Utc};
use immich_core::{
    ApiResult, AssetFileId, AssetId, IntegrityReportType, StorageBackend, StorageKey,
};
use immich_db::{advisory_xact_lock, str_lock_key, Db, LockNamespace};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntegrityReportDto {
    pub id: Uuid,
    #[serde(rename = "type")]
    pub report_type: IntegrityReportType,
    pub path: String,
    pub asset_id: Option<AssetId>,
    pub file_asset_id: Option<AssetFileId>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntegritySummary {
    pub missing_file: u64,
    pub untracked_file: u64,
    pub checksum_mismatch: u64,
    pub total: u64,
}

struct PendingFinding {
    report_type: IntegrityReportType,
    path: String,
    asset_id: Option<Uuid>,
    file_asset_id: Option<Uuid>,
}

/// Scans storage vs PostgreSQL (`assets` + `asset_files`) for `missing_file`,
/// `untracked_file`, and `checksum_mismatch`, refreshing `integrity_reports` and
/// providing summary counts + CSV export.
#[derive(Clone)]
pub struct IntegrityScanner {
    db: Db,
    storage: Arc<dyn StorageBackend>,
}

impl IntegrityScanner {
    pub fn new(db: Db, storage: Arc<dyn StorageBackend>) -> Self {
        Self { db, storage }
    }

    pub async fn scan(&self, verify_checksums: bool) -> ApiResult<IntegritySummary> {
        let asset_rows = sqlx::query(
            "SELECT id, original_path, checksum_sha256
               FROM assets
              WHERE status IN ('active', 'trashed')
                AND is_external = false",
        )
        .fetch_all(self.db.pool())
        .await?;

        let partial_paths: Vec<String> = sqlx::query_scalar(
            "SELECT original_path FROM assets WHERE status = 'partial'",
        )
        .fetch_all(self.db.pool())
        .await?;

        let file_rows = sqlx::query(
            "SELECT id, asset_id, path, checksum_sha256
               FROM asset_files",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut tracked_paths = HashSet::with_capacity(
            asset_rows.len() + file_rows.len() + partial_paths.len(),
        );
        for p in partial_paths {
            tracked_paths.insert(p);
        }

        let mut findings = Vec::new();
        let mut summary = IntegritySummary::default();

        for row in asset_rows {
            let aid: Uuid = row.get("id");
            let path: String = row.get("original_path");
            let expected_sha256: Option<Vec<u8>> = row.get("checksum_sha256");
            tracked_paths.insert(path.clone());

            let Ok(key) = StorageKey::parse(&path) else {
                findings.push(PendingFinding {
                    report_type: IntegrityReportType::MissingFile,
                    path,
                    asset_id: Some(aid),
                    file_asset_id: None,
                });
                summary.missing_file += 1;
                continue;
            };

            match self.storage.head(&key).await? {
                None => {
                    findings.push(PendingFinding {
                        report_type: IntegrityReportType::MissingFile,
                        path,
                        asset_id: Some(aid),
                        file_asset_id: None,
                    });
                    summary.missing_file += 1;
                }
                Some(meta) => {
                    if verify_checksums
                        && let Some(expected) = expected_sha256
                    {
                        let actual = match meta.sha256 {
                            Some(h) => h,
                            None => {
                                compute_backend_sha256(
                                    &*self.storage,
                                    &key,
                                    Some(meta.size),
                                )
                                .await?
                            }
                        };
                        if actual != expected {
                            findings.push(PendingFinding {
                                report_type: IntegrityReportType::ChecksumMismatch,
                                path,
                                asset_id: Some(aid),
                                file_asset_id: None,
                            });
                            summary.checksum_mismatch += 1;
                        }
                    }
                }
            }
        }

        for row in file_rows {
            let fid: Uuid = row.get("id");
            let aid: Uuid = row.get("asset_id");
            let path: String = row.get("path");
            let expected_sha256: Option<Vec<u8>> = row.get("checksum_sha256");
            tracked_paths.insert(path.clone());

            let Ok(key) = StorageKey::parse(&path) else {
                findings.push(PendingFinding {
                    report_type: IntegrityReportType::MissingFile,
                    path,
                    asset_id: Some(aid),
                    file_asset_id: Some(fid),
                });
                summary.missing_file += 1;
                continue;
            };

            match self.storage.head(&key).await? {
                None => {
                    findings.push(PendingFinding {
                        report_type: IntegrityReportType::MissingFile,
                        path,
                        asset_id: Some(aid),
                        file_asset_id: Some(fid),
                    });
                    summary.missing_file += 1;
                }
                Some(meta) => {
                    if verify_checksums
                        && let Some(expected) = expected_sha256
                    {
                        let actual = match meta.sha256 {
                            Some(h) => h,
                            None => {
                                compute_backend_sha256(
                                    &*self.storage,
                                    &key,
                                    Some(meta.size),
                                )
                                .await?
                            }
                        };
                        if actual != expected {
                            findings.push(PendingFinding {
                                report_type: IntegrityReportType::ChecksumMismatch,
                                path,
                                asset_id: Some(aid),
                                file_asset_id: Some(fid),
                            });
                            summary.checksum_mismatch += 1;
                        }
                    }
                }
            }
        }

        // Scan storage for untracked files (excluding ephemeral chunk staging prefix)
        let stored = self.storage.list_prefix("").await?;
        for obj in stored {
            let p = obj.key.as_str();
            if p.starts_with("upload-chunks/") {
                continue;
            }
            if !tracked_paths.contains(p) {
                findings.push(PendingFinding {
                    report_type: IntegrityReportType::UntrackedFile,
                    path: p.to_string(),
                    asset_id: None,
                    file_asset_id: None,
                });
                summary.untracked_file += 1;
            }
        }

        summary.total = summary.missing_file + summary.untracked_file + summary.checksum_mismatch;

        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::IntegrityCheck,
            str_lock_key("integrity_check"),
        )
        .await?;

        sqlx::query("DELETE FROM integrity_reports")
            .execute(tx.as_conn())
            .await?;

        for f in findings {
            sqlx::query(
                "INSERT INTO integrity_reports (type, path, asset_id, file_asset_id)
                 VALUES ($1, $2, $3, $4)
                 ON CONFLICT (type, path) DO UPDATE
                    SET asset_id = EXCLUDED.asset_id,
                        file_asset_id = EXCLUDED.file_asset_id,
                        created_at = clock_timestamp()",
            )
            .bind(f.report_type.as_str())
            .bind(&f.path)
            .bind(f.asset_id)
            .bind(f.file_asset_id)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;

        Ok(summary)
    }

    pub async fn summary(&self) -> ApiResult<IntegritySummary> {
        let row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE type = 'missing_file') AS missing_file,
                COUNT(*) FILTER (WHERE type = 'untracked_file') AS untracked_file,
                COUNT(*) FILTER (WHERE type = 'checksum_mismatch') AS checksum_mismatch
               FROM integrity_reports",
        )
        .fetch_one(self.db.pool())
        .await?;

        let missing_file = row.get::<i64, _>("missing_file").max(0) as u64;
        let untracked_file = row.get::<i64, _>("untracked_file").max(0) as u64;
        let checksum_mismatch = row.get::<i64, _>("checksum_mismatch").max(0) as u64;

        Ok(IntegritySummary {
            missing_file,
            untracked_file,
            checksum_mismatch,
            total: missing_file + untracked_file + checksum_mismatch,
        })
    }

    pub async fn list_reports(
        &self,
        report_type: Option<IntegrityReportType>,
    ) -> ApiResult<Vec<IntegrityReportDto>> {
        let type_filter = report_type.map(|t| t.as_str());
        let rows = sqlx::query(
            "SELECT id, type, path, asset_id, file_asset_id, created_at
               FROM integrity_reports
              WHERE ($1::text IS NULL OR type = $1)
              ORDER BY type ASC, path ASC",
        )
        .bind(type_filter)
        .fetch_all(self.db.pool())
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let t_str: String = row.get("type");
            let report_type = match t_str.as_str() {
                "missing_file" => IntegrityReportType::MissingFile,
                "untracked_file" => IntegrityReportType::UntrackedFile,
                _ => IntegrityReportType::ChecksumMismatch,
            };
            out.push(IntegrityReportDto {
                id: row.get("id"),
                report_type,
                path: row.get("path"),
                asset_id: row.get::<Option<Uuid>, _>("asset_id").map(AssetId::from_uuid),
                file_asset_id: row
                    .get::<Option<Uuid>, _>("file_asset_id")
                    .map(AssetFileId::from_uuid),
                created_at: row.get("created_at"),
            });
        }
        Ok(out)
    }

    pub async fn export_csv(
        &self,
        report_type: Option<IntegrityReportType>,
    ) -> ApiResult<String> {
        let reports = self.list_reports(report_type).await?;
        let mut csv = String::from("id,type,path,assetId,fileAssetId,createdAt\n");
        for r in reports {
            let asset_id = r.asset_id.map(|id| id.to_string()).unwrap_or_default();
            let file_asset_id = r.file_asset_id.map(|id| id.to_string()).unwrap_or_default();
            let _ = writeln!(
                csv,
                "{},{},{},{},{},{}",
                csv_escape(&r.id.to_string()),
                csv_escape(r.report_type.as_str()),
                csv_escape(&r.path),
                csv_escape(&asset_id),
                csv_escape(&file_asset_id),
                csv_escape(&r.created_at.to_rfc3339()),
            );
        }
        Ok(csv)
    }
}

fn csv_escape(val: &str) -> String {
    if val.contains(',') || val.contains('"') || val.contains('\n') || val.contains('\r') {
        let escaped = val.replace('"', "\"\"");
        format!("\"{escaped}\"")
    } else {
        val.to_string()
    }
}
