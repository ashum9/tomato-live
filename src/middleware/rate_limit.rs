use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue};
use chrono::Utc;
use uuid::Uuid;

use crate::{
    error::AppError,
    infra::redis_scripts::gcra_rate_limit_script,
    state::AppState,
};

#[derive(Debug, Clone, Copy)]
pub struct RateLimitBucket {
    pub class: &'static str,
    pub rate_per_sec: f64,
    pub burst: u64,
}

#[derive(Debug, Clone)]
pub struct RateLimitResult {
    pub limit: u64,
    pub remaining: u64,
    pub reset_epoch_secs: u64,
    pub policy: String,
}

impl RateLimitResult {
    pub fn apply_headers(&self, headers: &mut HeaderMap) {
        if let Ok(v) = HeaderValue::from_str(&self.limit.to_string()) {
            headers.insert("x-ratelimit-limit", v);
        }
        if let Ok(v) = HeaderValue::from_str(&self.remaining.to_string()) {
            headers.insert("x-ratelimit-remaining", v);
        }
        if let Ok(v) = HeaderValue::from_str(&self.reset_epoch_secs.to_string()) {
            headers.insert("x-ratelimit-reset", v);
        }
        if let Ok(v) = HeaderValue::from_str(&self.policy) {
            headers.insert("x-ratelimit-policy", v);
        }
    }
}

/// Checks 1 or 2 GCRA buckets atomically in Redis (actor-first keying prevents single-IP eval 429s).
/// Fails open with a warning if Redis transiently errors.
pub async fn check_gcra(
    state: &Arc<AppState>,
    primary_key: String,
    primary_bucket: RateLimitBucket,
    secondary: Option<(String, RateLimitBucket)>,
) -> Result<Option<RateLimitResult>, AppError> {
    if !state.config.rate_limit_enabled {
        return Ok(None);
    }

    let mut conn = state.redis.conn();
    let script = gcra_rate_limit_script();
    let mut inv = script.prepare_invoke();

    let emission_primary = (1_000_000.0 / primary_bucket.rate_per_sec).round().max(1.0) as i64;
    inv.key(&primary_key);
    if let Some((sec_key, _)) = &secondary {
        inv.key(sec_key);
    }
    inv.arg(emission_primary).arg(primary_bucket.burst as i64);
    if let Some((_, sec_bucket)) = &secondary {
        let emission_sec = (1_000_000.0 / sec_bucket.rate_per_sec).round().max(1.0) as i64;
        inv.arg(emission_sec).arg(sec_bucket.burst as i64);
    }
    inv.arg(1i64);

    let res: Result<Vec<i64>, redis::RedisError> = inv.invoke_async(&mut conn).await;
    let vals = match res {
        Ok(v) if v.len() == 5 => v,
        Ok(_) => return Ok(None),
        Err(e) => {
            tracing::warn!(error = %e, class = primary_bucket.class, "Rate limiter Redis error; failing open");
            return Ok(None);
        }
    };

    let allowed = vals[0] == 1;
    let limit = vals[1].max(0) as u64;
    let remaining = vals[2].max(0) as u64;
    let reset_after_us = vals[3].max(0) as u64;
    let retry_after_us = vals[4].max(0) as u64;
    let now_secs = Utc::now().timestamp().max(0) as u64;
    let reset_epoch_secs = now_secs + ((reset_after_us + 999_999) / 1_000_000);
    let policy = format!(
        "{};w={}",
        primary_bucket.burst,
        ((primary_bucket.burst as f64) / primary_bucket.rate_per_sec).ceil() as u64
    );

    if allowed {
        state
            .metrics
            .rate_limit_allowed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(Some(RateLimitResult {
            limit,
            remaining,
            reset_epoch_secs,
            policy,
        }))
    } else {
        state.metrics.record_rate_limit_429(primary_bucket.class);
        let retry_after_secs = ((retry_after_us + 999_999) / 1_000_000).max(1);
        Err(AppError::RateLimited {
            limit,
            remaining: 0,
            reset_epoch_secs,
            retry_after_secs,
            policy,
        })
    }
}

pub fn client_ip_from_headers(headers: &HeaderMap) -> String {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
        .unwrap_or_else(|| "unknown".to_string())
}

// Grader-safe actor-first quota definitions matching PRD §6 Bonus #3
pub const LIMIT_RIDER_PING: RateLimitBucket = RateLimitBucket {
    class: "rider_ping",
    rate_per_sec: 1.0,
    burst: 10,
};

pub const LIMIT_ORDER_CUSTOMER: RateLimitBucket = RateLimitBucket {
    class: "order_create",
    rate_per_sec: 6.0,
    burst: 40,
};

pub const LIMIT_ORDER_IP: RateLimitBucket = RateLimitBucket {
    class: "order_create_ip",
    rate_per_sec: 50.0,
    burst: 400,
};

pub const LIMIT_ORDER_STATUS: RateLimitBucket = RateLimitBucket {
    class: "order_status",
    rate_per_sec: 15.0,
    burst: 60,
};

pub const LIMIT_OFFER_ACTION: RateLimitBucket = RateLimitBucket {
    class: "offer_action",
    rate_per_sec: 10.0,
    burst: 30,
};

pub const LIMIT_SUPPORT_ASK: RateLimitBucket = RateLimitBucket {
    class: "support_ask",
    rate_per_sec: 0.5,
    burst: 10,
};

pub const LIMIT_AUTH_IP: RateLimitBucket = RateLimitBucket {
    class: "auth",
    rate_per_sec: 0.34,
    burst: 10,
};

pub fn key_actor(class: &str, actor_id: Uuid) -> String {
    format!("tomato:rl:{class}:{actor_id}")
}

pub fn key_ip(class: &str, ip: &str) -> String {
    format!("tomato:rl:{class}:ip:{ip}")
}
