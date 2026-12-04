use governor::clock::DefaultClock;
use governor::state::keyed::DashMapStateStore;
use governor::{Quota, RateLimiter};
use immich_config::RateLimitConfig;
use immich_core::{ApiError, ApiResult};
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

type KeyedLimiter = RateLimiter<String, DashMapStateStore<String>, DefaultClock>;

/// Keyed token-bucket rate limiters protecting brute-forceable security endpoints.
#[derive(Clone)]
pub struct RateLimiters {
    login: Arc<KeyedLimiter>,
    pin_unlock: Arc<KeyedLimiter>,
    shared_link_auth: Arc<KeyedLimiter>,
    ops: Arc<AtomicU64>,
}

impl RateLimiters {
    pub fn new(cfg: &RateLimitConfig) -> Self {
        let make = |per_min: u32| {
            let nz = NonZeroU32::new(per_min.max(1)).expect("non-zero");
            Arc::new(RateLimiter::keyed(Quota::per_minute(nz)))
        };
        Self {
            login: make(cfg.login_per_minute),
            pin_unlock: make(cfg.pin_unlock_per_minute),
            shared_link_auth: make(cfg.shared_link_auth_per_minute),
            ops: Arc::new(AtomicU64::new(0)),
        }
    }

    fn maybe_gc(&self) {
        if self.ops.fetch_add(1, Ordering::Relaxed).is_multiple_of(256) {
            self.login.retain_recent();
            self.pin_unlock.retain_recent();
            self.shared_link_auth.retain_recent();
        }
    }

    pub fn check_login(&self, key: &str) -> ApiResult<()> {
        self.maybe_gc();
        self.login
            .check_key(&key.to_string())
            .map_err(|_| ApiError::TooManyRequests("too many login attempts; try again shortly".into()))
    }

    pub fn check_pin_unlock(&self, key: &str) -> ApiResult<()> {
        self.maybe_gc();
        self.pin_unlock
            .check_key(&key.to_string())
            .map_err(|_| ApiError::TooManyRequests("too many PIN unlock attempts; locked temporarily".into()))
    }

    pub fn check_shared_link_auth(&self, key: &str) -> ApiResult<()> {
        self.maybe_gc();
        self.shared_link_auth
            .check_key(&key.to_string())
            .map_err(|_| ApiError::TooManyRequests("too many shared link attempts; try again shortly".into()))
    }
}
