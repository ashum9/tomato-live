use std::collections::HashMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Instant;

use arc_swap::ArcSwap;
use reqwest::Client as HttpClient;
use sqlx::PgPool;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{
    config::Config,
    domain::surge::SurgeSnapshot,
    infra::{event_hub::EventHub, redis_client::RedisClients},
};

#[derive(Default)]
pub struct AppMetrics {
    pub orders_created: AtomicU64,
    pub orders_delivered: AtomicU64,
    pub offers_created: AtomicU64,
    pub offers_accepted: AtomicU64,
    pub offers_declined: AtomicU64,
    pub offers_timed_out: AtomicU64,
    pub batched_assignments: AtomicU64,
    pub batch_meters_saved: AtomicU64,
    pub rate_limit_allowed: AtomicU64,
    pub rate_limit_rejected: AtomicU64,
    pub webhook_processed: AtomicU64,
    pub webhook_duplicates: AtomicU64,
    pub webhook_rejected: AtomicU64,
    pub rider_pings: AtomicU64,
    pub riders_marked_offline: AtomicU64,
    pub support_queries: AtomicU64,
    pub peak_surge_bps: AtomicU64, // multiplier * 10000
    pub dispatch_latency_sum_us: AtomicU64,
    pub dispatch_latency_count: AtomicU64,
    pub eta_error_abs_sum_secs: AtomicU64,
    pub eta_error_count: AtomicU64,
    pub worker_heartbeat_epoch_ms: AtomicU64,
    pub rate_limit_429_by_class: dashmap::DashMap<String, u64>,
    pub dispatch_latencies_us: parking_lot_lite::RingBuffer,
}

pub mod parking_lot_lite {
    use std::sync::Mutex;

    pub struct RingBuffer {
        inner: Mutex<(Vec<u64>, usize)>,
        cap: usize,
    }

    impl Default for RingBuffer {
        fn default() -> Self {
            Self {
                inner: Mutex::new((Vec::with_capacity(2048), 0)),
                cap: 2048,
            }
        }
    }

    impl RingBuffer {
        pub fn push(&self, value: u64) {
            if let Ok(mut guard) = self.inner.lock() {
                if guard.0.len() < self.cap {
                    guard.0.push(value);
                } else {
                    let idx = guard.1;
                    guard.0[idx] = value;
                    guard.1 = (idx + 1) % self.cap;
                }
            }
        }

        pub fn percentiles(&self) -> (u64, u64, u64) {
            let mut vals = match self.inner.lock() {
                Ok(guard) => guard.0.clone(),
                Err(_) => return (0, 0, 0),
            };
            if vals.is_empty() {
                return (0, 0, 0);
            }
            vals.sort_unstable();
            let pct = |p: f64| -> u64 {
                let idx = ((vals.len() - 1) as f64 * p).round() as usize;
                vals[idx.min(vals.len() - 1)]
            };
            (pct(0.50), pct(0.95), pct(0.99))
        }
    }
}

impl AppMetrics {
    pub fn record_dispatch_latency_us(&self, us: u64) {
        self.dispatch_latency_sum_us
            .fetch_add(us, Ordering::Relaxed);
        self.dispatch_latency_count.fetch_add(1, Ordering::Relaxed);
        self.dispatch_latencies_us.push(us);
    }

    pub fn record_rate_limit_429(&self, class: &str) {
        self.rate_limit_rejected.fetch_add(1, Ordering::Relaxed);
        self.rate_limit_429_by_class
            .entry(class.to_string())
            .and_modify(|v| *v += 1)
            .or_insert(1);
    }

    pub fn set_peak_surge(&self, mult: f64) {
        let bps = (mult * 10_000.0).round() as u64;
        self.peak_surge_bps.store(bps, Ordering::Relaxed);
    }

    pub fn get_peak_surge(&self) -> f64 {
        let bps = self.peak_surge_bps.load(Ordering::Relaxed);
        if bps == 0 {
            1.0
        } else {
            bps as f64 / 10_000.0
        }
    }
}

pub struct AppState {
    pub config: Config,
    pub db: PgPool,
    pub redis: RedisClients,
    pub events: EventHub,
    pub surge: ArcSwap<SurgeSnapshot>,
    pub metrics: AppMetrics,
    pub capacity_notify: Notify,
    pub dispatch_notify: Notify,
    pub offer_notify: Notify,
    pub pending_offers_live: AtomicU64,
    pub waiting_orders_live: AtomicU64,
    pub online_riders_live: dashmap::DashMap<uuid::Uuid, i64>,
    pub http_client: HttpClient,
    pub shutdown: CancellationToken,
    pub started_at: Instant,
    pub recent_decisions: dashmap::DashMap<uuid::Uuid, serde_json::Value>,
}

impl AppState {
    pub fn new(
        config: Config,
        db: PgPool,
        redis: RedisClients,
        events: EventHub,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        let http_client = HttpClient::builder()
            .timeout(std::time::Duration::from_secs(config.llm_timeout_seconds))
            .build()
            .unwrap_or_else(|_| HttpClient::new());
        Arc::new(Self {
            config,
            db,
            redis,
            events,
            surge: ArcSwap::from_pointee(SurgeSnapshot::default()),
            metrics: AppMetrics::default(),
            capacity_notify: Notify::new(),
            dispatch_notify: Notify::new(),
            offer_notify: Notify::new(),
            pending_offers_live: AtomicU64::new(0),
            waiting_orders_live: AtomicU64::new(0),
            online_riders_live: dashmap::DashMap::new(),
            http_client,
            shutdown,
            started_at: Instant::now(),
            recent_decisions: dashmap::DashMap::new(),
        })
    }

    pub fn cell_multiplier(&self, h3_cell: i64) -> f64 {
        if !self.config.surge_enabled || h3_cell == 0 {
            return 1.0;
        }
        let snap = self.surge.load();
        snap.cells
            .get(&h3_cell)
            .map(|c| c.multiplier)
            .unwrap_or(1.0)
    }

    pub fn surge_map(&self) -> HashMap<i64, f64> {
        let snap = self.surge.load();
        snap.cells.iter().map(|(k, v)| (*k, v.multiplier)).collect()
    }
}
