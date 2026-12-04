use crate::error::{ApiError, ApiResult};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::time::Duration;

/// Deterministic clock abstraction so tests can advance/freeze time via FakeClock.
pub trait Clock: Send + Sync + 'static {
    fn now(&self) -> DateTime<Utc>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

/// Centralized timeout policy enforced across every sync & async boundary.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimeoutPolicy {
    pub http_default_ms: u64,
    pub http_fast_ms: u64,
    pub http_stream_idle_ms: u64,
    pub db_acquire_ms: u64,
    pub db_statement_ms: u64,
    pub db_lock_ms: u64,
    pub db_idle_in_tx_ms: u64,
    pub db_long_op_ms: u64,
    pub ml_connect_ms: u64,
    pub ml_request_ms: u64,
    pub ffmpeg_probe_ms: u64,
    pub ffmpeg_hls_segment_ms: u64,
    pub ffmpeg_transcode_idle_ms: u64,
    pub storage_op_ms: u64,
    pub outbound_http_ms: u64,
    pub wasm_wall_ms: u64,
    pub wasm_fuel: u64,
    pub wasm_max_memory_bytes: usize,
}

impl Default for TimeoutPolicy {
    fn default() -> Self {
        Self {
            http_default_ms: 30_000,
            http_fast_ms: 15_000,
            http_stream_idle_ms: 30_000,
            db_acquire_ms: 5_000,
            db_statement_ms: 15_000,
            db_lock_ms: 5_000,
            db_idle_in_tx_ms: 30_000,
            db_long_op_ms: 60_000,
            ml_connect_ms: 5_000,
            ml_request_ms: 60_000,
            ffmpeg_probe_ms: 15_000,
            ffmpeg_hls_segment_ms: 30_000,
            ffmpeg_transcode_idle_ms: 120_000,
            storage_op_ms: 30_000,
            outbound_http_ms: 15_000,
            wasm_wall_ms: 5_000,
            // ~5s of compute budget aligned with wasm_wall_ms (not 10M!)
            wasm_fuel: 500_000_000,
            wasm_max_memory_bytes: 64 * 1024 * 1024,
        }
    }
}

impl TimeoutPolicy {
    pub fn http_default(&self) -> Duration { Duration::from_millis(self.http_default_ms) }
    pub fn http_fast(&self) -> Duration { Duration::from_millis(self.http_fast_ms) }
    pub fn http_stream_idle(&self) -> Duration { Duration::from_millis(self.http_stream_idle_ms) }
    pub fn db_acquire(&self) -> Duration { Duration::from_millis(self.db_acquire_ms) }
    pub fn db_statement(&self) -> Duration { Duration::from_millis(self.db_statement_ms) }
    pub fn ml_connect(&self) -> Duration { Duration::from_millis(self.ml_connect_ms) }
    pub fn ml_request(&self) -> Duration { Duration::from_millis(self.ml_request_ms) }
    pub fn storage_op(&self) -> Duration { Duration::from_millis(self.storage_op_ms) }
    pub fn outbound_http(&self) -> Duration { Duration::from_millis(self.outbound_http_ms) }
    pub fn ffmpeg_probe(&self) -> Duration { Duration::from_millis(self.ffmpeg_probe_ms) }
    pub fn ffmpeg_hls_segment(&self) -> Duration { Duration::from_millis(self.ffmpeg_hls_segment_ms) }
}

/// Run any fallible async operation with an explicit hard timeout returning `ApiError::Timeout`.
pub async fn with_timeout<T, F>(duration: Duration, label: &str, fut: F) -> ApiResult<T>
where
    F: Future<Output = ApiResult<T>>,
{
    tokio::time::timeout(duration, fut)
        .await
        .map_err(|_| ApiError::Timeout(format!("{label} timed out after {}ms", duration.as_millis())))?
}
