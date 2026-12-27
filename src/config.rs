use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub port: u16,
    pub database_url: String,
    pub redis_url: String,
    pub jwt_secret: String,
    pub jwt_ttl_seconds: i64,
    pub payment_webhook_secret: String,
    pub webhook_tolerance_seconds: i64,
    pub enable_eval_hooks: bool,
    pub rider_offline_seconds: i64,
    pub offer_timeout_seconds: i64,
    pub dispatch_workers: usize,
    pub dispatch_radii_km: Vec<f64>,
    pub exhausted_reoffer_delay_ms: u64,
    pub batching_enabled: bool,
    pub surge_enabled: bool,
    pub rate_limit_enabled: bool,
    pub llm_api_key: Option<String>,
    pub llm_base_url: String,
    pub llm_model: String,
    pub llm_timeout_seconds: u64,
    pub default_city_lat: f64,
    pub default_city_lng: f64,
}

impl Config {
    pub fn from_env() -> Self {
        let port = env_parse("PORT", 8080u16);
        let database_url = env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://localhost:5432/tomato_live".to_string());
        let redis_url =
            env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
        let jwt_secret = env::var("JWT_SECRET")
            .unwrap_or_else(|_| "tomato-live-dev-jwt-secret-change-in-production".to_string());
        let jwt_ttl_seconds = env_parse("JWT_TTL_SECONDS", 86400i64);
        let payment_webhook_secret = env::var("PAYMENT_WEBHOOK_SECRET")
            .unwrap_or_else(|_| "whsec_aiopen_r2_test".to_string());
        let webhook_tolerance_seconds = env_parse("WEBHOOK_TOLERANCE_SECONDS", 300i64);
        let enable_eval_hooks = env_bool("ENABLE_EVAL_HOOKS", true);
        let rider_offline_seconds = env_parse("RIDER_OFFLINE_SECONDS", 60i64).max(1);
        let offer_timeout_seconds = env_parse("OFFER_TIMEOUT_SECONDS", 30i64).max(1);
        let dispatch_workers = env_parse("DISPATCH_WORKERS", 4usize).clamp(1, 32);
        let dispatch_radii_km = env::var("DISPATCH_RADIUS_KM")
            .unwrap_or_else(|_| "3,8,25".to_string())
            .split(',')
            .filter_map(|s| s.trim().parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .collect::<Vec<_>>();
        let dispatch_radii_km = if dispatch_radii_km.is_empty() {
            vec![3.0, 8.0, 25.0]
        } else {
            dispatch_radii_km
        };
        let exhausted_reoffer_delay_ms = env_parse("EXHAUSTED_REOFFER_DELAY_MS", 2000u64);
        let batching_enabled = env_bool("BATCHING_ENABLED", true);
        let surge_enabled = env_bool("SURGE_ENABLED", true);
        let rate_limit_enabled = env_bool("RATE_LIMIT_ENABLED", true);
        let llm_api_key = env::var("LLM_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let llm_base_url = env::var("LLM_BASE_URL")
            .unwrap_or_else(|_| "https://api.openai.com/v1".to_string())
            .trim_end_matches('/')
            .to_string();
        let llm_model = env::var("LLM_MODEL").unwrap_or_else(|_| "gpt-4o-mini".to_string());
        let llm_timeout_seconds = env_parse("LLM_TIMEOUT_SECONDS", 8u64).clamp(1, 30);

        Self {
            port,
            database_url,
            redis_url,
            jwt_secret,
            jwt_ttl_seconds,
            payment_webhook_secret,
            webhook_tolerance_seconds,
            enable_eval_hooks,
            rider_offline_seconds,
            offer_timeout_seconds,
            dispatch_workers,
            dispatch_radii_km,
            exhausted_reoffer_delay_ms,
            batching_enabled,
            surge_enabled,
            rate_limit_enabled,
            llm_api_key,
            llm_base_url,
            llm_model,
            llm_timeout_seconds,
            default_city_lat: 12.9716,
            default_city_lng: 77.5946,
        }
    }
}

fn env_parse<T: std::str::FromStr>(key: &str, default: T) -> T {
    env::var(key)
        .ok()
        .and_then(|v| v.trim().parse::<T>().ok())
        .unwrap_or(default)
}

fn env_bool(key: &str, default: bool) -> bool {
    match env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}
