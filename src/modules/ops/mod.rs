use std::sync::{atomic::Ordering, Arc};

use axum::{
    extract::{Path, State},
    http::{header, StatusCode},
    response::IntoResponse,
    Json,
};
use chrono::{DateTime, Utc};
use serde::Serialize;
use serde_json::{json, Value};
use sqlx::Row;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    domain::surge::{RebalanceRecommendation, SurgeCell},
    error::AppError,
    state::AppState,
};

#[derive(Debug, Serialize, ToSchema)]
pub struct HealthResponse {
    pub status: String,
    pub uptime_seconds: u64,
    pub postgres: String,
    pub redis: String,
    pub worker_heartbeat_age_ms: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SurgeResponse {
    pub enabled: bool,
    pub peak_multiplier: f64,
    pub updated_at: Option<DateTime<Utc>>,
    pub cells: Vec<SurgeCell>,
    pub rebalance_recommendations: Vec<RebalanceRecommendation>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct InvariantsResponse {
    pub healthy: bool,
    pub double_assigned_orders: i64,
    pub double_pending_offers: i64,
    pub over_capacity_riders: i64,
    pub load_counter_drift_riders: i64,
    pub active_batched_orders: i64,
    pub batch_meters_saved: u64,
    pub peak_surge_multiplier: f64,
    pub dispatch_p50_us: u64,
    pub dispatch_p95_us: u64,
    pub dispatch_p99_us: u64,
    pub orders_created: u64,
    pub orders_delivered: u64,
    pub offers_created: u64,
    pub offers_accepted: u64,
    pub offers_timed_out: u64,
    pub rate_limit_429_total: u64,
    pub checked_at: DateTime<Utc>,
}

pub async fn healthz(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    (
        StatusCode::OK,
        Json(json!({
            "status": "ok",
            "uptime_seconds": state.started_at.elapsed().as_secs(),
        })),
    )
}

#[utoipa::path(
    get,
    path = "/readyz",
    tag = "Ops",
    responses(
        (status = 200, description = "Dependencies healthy", body = HealthResponse),
        (status = 503, description = "Dependency unavailable", body = HealthResponse)
    )
)]
pub async fn readyz(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let pg_ok = sqlx::query("SELECT 1").execute(&state.db).await.is_ok();
    let redis_ok = state.redis.ping().await.is_ok();
    let hb_ms = state.metrics.worker_heartbeat_epoch_ms.load(Ordering::Relaxed);
    let hb_age = if hb_ms == 0 {
        None
    } else {
        Some((Utc::now().timestamp_millis() - hb_ms as i64).max(0))
    };
    let ok = pg_ok && redis_ok;
    (
        if ok {
            StatusCode::OK
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        Json(HealthResponse {
            status: if ok { "ready" } else { "degraded" }.to_string(),
            uptime_seconds: state.started_at.elapsed().as_secs(),
            postgres: if pg_ok { "ok" } else { "error" }.to_string(),
            redis: if redis_ok { "ok" } else { "error" }.to_string(),
            worker_heartbeat_age_ms: hb_age,
        }),
    )
}

#[utoipa::path(
    get,
    path = "/api/ops/surge",
    tag = "Ops",
    responses((status = 200, description = "Live H3 Res-8 surge cells & rebalance recommendations", body = SurgeResponse))
)]
pub async fn get_surge_zones(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let snap = state.surge.load();
    let mut cells: Vec<SurgeCell> = snap.cells.values().cloned().collect();
    cells.sort_by(|a, b| b.multiplier.total_cmp(&a.multiplier));
    (
        StatusCode::OK,
        Json(SurgeResponse {
            enabled: state.config.surge_enabled,
            peak_multiplier: snap.peak_multiplier.max(1.0),
            updated_at: snap.updated_at,
            cells,
            rebalance_recommendations: snap.rebalance.clone(),
        }),
    )
}

#[utoipa::path(
    get,
    path = "/api/ops/invariants",
    tag = "Ops",
    responses((status = 200, description = "Live SQL concurrency invariant audit", body = InvariantsResponse))
)]
pub async fn get_invariants(State(state): State<Arc<AppState>>) -> Result<impl IntoResponse, AppError> {
    let double_assigned: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(*) FROM (
            SELECT order_id FROM dispatch_offers
            WHERE status = 'ACCEPTED'
            GROUP BY order_id HAVING COUNT(*) > 1
        ) t
        "#,
    )
    .fetch_one(&state.db)
    .await?;

    let double_pending: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(*) FROM (
            SELECT order_id FROM dispatch_offers
            WHERE status = 'PENDING'
            GROUP BY order_id HAVING COUNT(*) > 1
        ) t
        "#,
    )
    .fetch_one(&state.db)
    .await?;

    let over_capacity: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM riders WHERE active_order_count > capacity OR active_order_count + pending_offer_count > capacity",
    )
    .fetch_one(&state.db)
    .await?;

    let load_drift: i64 = sqlx::query_scalar(
        r#"
        SELECT COUNT(*) FROM riders r
        WHERE r.active_order_count != (
            SELECT COUNT(*) FROM orders o
            WHERE o.rider_id = r.id AND o.status IN ('READY', 'PICKED_UP')
        )
        "#,
    )
    .fetch_one(&state.db)
    .await?;

    let active_batched: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM orders WHERE is_batched = true AND status IN ('READY', 'PICKED_UP')",
    )
    .fetch_one(&state.db)
    .await?;

    let (p50, p95, p99) = state.metrics.dispatch_latencies_us.percentiles();
    let healthy = double_assigned == 0 && double_pending == 0 && over_capacity == 0 && load_drift == 0;

    Ok((
        StatusCode::OK,
        Json(InvariantsResponse {
            healthy,
            double_assigned_orders: double_assigned,
            double_pending_offers: double_pending,
            over_capacity_riders: over_capacity,
            load_counter_drift_riders: load_drift,
            active_batched_orders: active_batched,
            batch_meters_saved: state.metrics.batch_meters_saved.load(Ordering::Relaxed),
            peak_surge_multiplier: state.metrics.get_peak_surge(),
            dispatch_p50_us: p50,
            dispatch_p95_us: p95,
            dispatch_p99_us: p99,
            orders_created: state.metrics.orders_created.load(Ordering::Relaxed),
            orders_delivered: state.metrics.orders_delivered.load(Ordering::Relaxed),
            offers_created: state.metrics.offers_created.load(Ordering::Relaxed),
            offers_accepted: state.metrics.offers_accepted.load(Ordering::Relaxed),
            offers_timed_out: state.metrics.offers_timed_out.load(Ordering::Relaxed),
            rate_limit_429_total: state.metrics.rate_limit_rejected.load(Ordering::Relaxed),
            checked_at: Utc::now(),
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/api/ops/batches",
    tag = "Ops",
    responses((status = 200, description = "Active and recent batched routes"))
)]
pub async fn get_batches(State(state): State<Arc<AppState>>) -> Result<impl IntoResponse, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT batch_group_id, rider_id, ARRAY_AGG(id ORDER BY created_at) AS order_ids,
               COUNT(*) AS order_count, MAX(surge_multiplier) AS surge_multiplier
        FROM orders
        WHERE batch_group_id IS NOT NULL
        GROUP BY batch_group_id, rider_id
        ORDER BY MAX(updated_at) DESC
        LIMIT 50
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let batches: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "batch_group_id": r.get::<Uuid, _>("batch_group_id"),
                "rider_id": r.get::<Option<Uuid>, _>("rider_id"),
                "order_ids": r.get::<Vec<Uuid>, _>("order_ids"),
                "order_count": r.get::<i64, _>("order_count"),
                "surge_multiplier": r.get::<f64, _>("surge_multiplier"),
            })
        })
        .collect();

    Ok((
        StatusCode::OK,
        Json(json!({
            "total_batched_assignments": state.metrics.batched_assignments.load(Ordering::Relaxed),
            "total_meters_saved": state.metrics.batch_meters_saved.load(Ordering::Relaxed),
            "batches": batches,
        })),
    ))
}

#[utoipa::path(
    get,
    path = "/api/ops/delays",
    tag = "Ops",
    responses((status = 200, description = "Persisted M7 delay classifications for ops"))
)]
pub async fn get_delays(State(state): State<Arc<AppState>>) -> Result<impl IntoResponse, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT id, order_id, is_delayed, primary_reason, secondary_reasons,
               severity, delay_minutes, ops_summary, metrics, created_at
        FROM order_delay_classifications
        ORDER BY created_at DESC
        LIMIT 100
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let items: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<Uuid, _>("id"),
                "order_id": r.get::<Uuid, _>("order_id"),
                "is_delayed": r.get::<bool, _>("is_delayed"),
                "primary_reason": r.get::<String, _>("primary_reason"),
                "secondary_reasons": r.get::<Value, _>("secondary_reasons"),
                "severity": r.get::<String, _>("severity"),
                "delay_minutes": r.get::<i32, _>("delay_minutes"),
                "ops_summary": r.get::<String, _>("ops_summary"),
                "metrics": r.get::<Value, _>("metrics"),
                "created_at": r.get::<DateTime<Utc>, _>("created_at"),
            })
        })
        .collect();

    Ok((StatusCode::OK, Json(json!({ "delays": items }))))
}

#[utoipa::path(
    get,
    path = "/api/orders/{id}/dispatch-log",
    tag = "Ops",
    params(("id" = Uuid, Path, description = "Order UUID")),
    responses((status = 200, description = "Explainable Dispatch X-Ray audit trail"))
)]
pub async fn get_order_dispatch_log(
    State(state): State<Arc<AppState>>,
    Path(order_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT id, trigger_reason, round_number, surge_multiplier, search_radius_km,
               selected_rider_id, offer_id, is_batched, winner_score, winner_breakdown,
               disqualified_candidates, decision_latency_us, outcome, created_at
        FROM dispatch_decisions
        WHERE order_id = $1
        ORDER BY created_at DESC
        LIMIT 50
        "#,
    )
    .bind(order_id)
    .fetch_all(&state.db)
    .await?;

    let decisions: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<Uuid, _>("id"),
                "trigger_reason": r.get::<String, _>("trigger_reason"),
                "round_number": r.get::<i32, _>("round_number"),
                "surge_multiplier": r.get::<f64, _>("surge_multiplier"),
                "search_radius_km": r.get::<f64, _>("search_radius_km"),
                "selected_rider_id": r.get::<Option<Uuid>, _>("selected_rider_id"),
                "offer_id": r.get::<Option<Uuid>, _>("offer_id"),
                "is_batched": r.get::<bool, _>("is_batched"),
                "winner_score": r.get::<Option<f64>, _>("winner_score"),
                "winner_breakdown": r.get::<Option<Value>, _>("winner_breakdown"),
                "disqualified_candidates": r.get::<Value, _>("disqualified_candidates"),
                "decision_latency_us": r.get::<i64, _>("decision_latency_us"),
                "outcome": r.get::<String, _>("outcome"),
                "created_at": r.get::<DateTime<Utc>, _>("created_at"),
            })
        })
        .collect();

    Ok((
        StatusCode::OK,
        Json(json!({ "order_id": order_id, "decisions": decisions })),
    ))
}

/// Snapshot powering initial paint of the embedded Live Dispatch Radar UI at GET /.
pub async fn get_radar_snapshot(State(state): State<Arc<AppState>>) -> Result<impl IntoResponse, AppError> {
    let riders = sqlx::query(
        r#"SELECT id, name, capacity, active_order_count, pending_offer_count, is_online, last_lat, last_lng
           FROM riders WHERE last_lat IS NOT NULL AND last_lng IS NOT NULL
           ORDER BY updated_at DESC LIMIT 200"#,
    )
    .fetch_all(&state.db)
    .await?;

    let orders = sqlx::query(
        r#"SELECT id, status, dispatch_status, rider_id, is_batched, pickup_lat, pickup_lng,
                  dropoff_lat, dropoff_lng, surge_multiplier, eta_seconds
           FROM orders
           WHERE status NOT IN ('DELIVERED', 'CANCELLED')
           ORDER BY created_at DESC LIMIT 200"#,
    )
    .fetch_all(&state.db)
    .await?;

    let decisions = sqlx::query(
        r#"SELECT order_id, selected_rider_id, is_batched, outcome, surge_multiplier,
                  decision_latency_us, winner_breakdown, created_at
           FROM dispatch_decisions ORDER BY created_at DESC LIMIT 25"#,
    )
    .fetch_all(&state.db)
    .await?;

    let riders_json: Vec<Value> = riders
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<Uuid, _>("id"),
                "name": r.get::<String, _>("name"),
                "capacity": r.get::<i32, _>("capacity"),
                "active": r.get::<i32, _>("active_order_count"),
                "pending": r.get::<i32, _>("pending_offer_count"),
                "online": r.get::<bool, _>("is_online"),
                "lat": r.get::<Option<f64>, _>("last_lat"),
                "lng": r.get::<Option<f64>, _>("last_lng"),
            })
        })
        .collect();

    let orders_json: Vec<Value> = orders
        .into_iter()
        .map(|r| {
            json!({
                "id": r.get::<Uuid, _>("id"),
                "status": r.get::<String, _>("status"),
                "dispatch_status": r.get::<String, _>("dispatch_status"),
                "rider_id": r.get::<Option<Uuid>, _>("rider_id"),
                "is_batched": r.get::<bool, _>("is_batched"),
                "pickup_lat": r.get::<f64, _>("pickup_lat"),
                "pickup_lng": r.get::<f64, _>("pickup_lng"),
                "dropoff_lat": r.get::<f64, _>("dropoff_lat"),
                "dropoff_lng": r.get::<f64, _>("dropoff_lng"),
                "surge_multiplier": r.get::<f64, _>("surge_multiplier"),
                "eta_seconds": r.get::<Option<i32>, _>("eta_seconds"),
            })
        })
        .collect();

    let decisions_json: Vec<Value> = decisions
        .into_iter()
        .map(|r| {
            json!({
                "order_id": r.get::<Uuid, _>("order_id"),
                "rider_id": r.get::<Option<Uuid>, _>("selected_rider_id"),
                "is_batched": r.get::<bool, _>("is_batched"),
                "outcome": r.get::<String, _>("outcome"),
                "surge": r.get::<f64, _>("surge_multiplier"),
                "latency_us": r.get::<i64, _>("decision_latency_us"),
                "breakdown": r.get::<Option<Value>, _>("winner_breakdown"),
                "created_at": r.get::<DateTime<Utc>, _>("created_at"),
            })
        })
        .collect();

    let snap = state.surge.load();
    Ok((
        StatusCode::OK,
        Json(json!({
            "center": { "lat": state.config.default_city_lat, "lng": state.config.default_city_lng },
            "riders": riders_json,
            "orders": orders_json,
            "decisions": decisions_json,
            "surge_cells": snap.cells.values().collect::<Vec<_>>(),
        })),
    ))
}

/// Prometheus text exposition endpoint at GET /metrics.
pub async fn prometheus_metrics(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let m = &state.metrics;
    let avg_eta_err = {
        let cnt = m.eta_error_count.load(Ordering::Relaxed);
        if cnt == 0 {
            0.0
        } else {
            m.eta_error_abs_sum_secs.load(Ordering::Relaxed) as f64 / cnt as f64
        }
    };
    let (p50, p95, p99) = m.dispatch_latencies_us.percentiles();
    let mut out = format!(
        "# HELP tomato_orders_created_total Total orders created\n\
         # TYPE tomato_orders_created_total counter\n\
         tomato_orders_created_total {}\n\
         # HELP tomato_orders_delivered_total Total orders delivered\n\
         # TYPE tomato_orders_delivered_total counter\n\
         tomato_orders_delivered_total {}\n\
         # HELP tomato_offers_total Dispatch offers by outcome\n\
         # TYPE tomato_offers_total counter\n\
         tomato_offers_total{{outcome=\"created\"}} {}\n\
         tomato_offers_total{{outcome=\"accepted\"}} {}\n\
         tomato_offers_total{{outcome=\"declined\"}} {}\n\
         tomato_offers_total{{outcome=\"timed_out\"}} {}\n\
         # HELP tomato_batched_orders_total Batched 2-order assignments\n\
         # TYPE tomato_batched_orders_total counter\n\
         tomato_batched_orders_total {}\n\
         # HELP tomato_batch_meters_saved_total Estimated route meters saved via batching\n\
         # TYPE tomato_batch_meters_saved_total counter\n\
         tomato_batch_meters_saved_total {}\n\
         # HELP tomato_surge_multiplier_max Peak H3 surge multiplier\n\
         # TYPE tomato_surge_multiplier_max gauge\n\
         tomato_surge_multiplier_max {:.2}\n\
         # HELP tomato_dispatch_latency_microseconds Dispatch decision latency percentiles\n\
         # TYPE tomato_dispatch_latency_microseconds gauge\n\
         tomato_dispatch_latency_microseconds{{quantile=\"0.50\"}} {}\n\
         tomato_dispatch_latency_microseconds{{quantile=\"0.95\"}} {}\n\
         tomato_dispatch_latency_microseconds{{quantile=\"0.99\"}} {}\n\
         # HELP tomato_rate_limit_decisions_total Rate limit decisions\n\
         # TYPE tomato_rate_limit_decisions_total counter\n\
         tomato_rate_limit_decisions_total{{outcome=\"allowed\"}} {}\n\
         tomato_rate_limit_decisions_total{{outcome=\"rejected_429\"}} {}\n\
         # HELP tomato_eta_prediction_error_seconds Mean absolute ETA prediction error\n\
         # TYPE tomato_eta_prediction_error_seconds gauge\n\
         tomato_eta_prediction_error_seconds {:.2}\n",
        m.orders_created.load(Ordering::Relaxed),
        m.orders_delivered.load(Ordering::Relaxed),
        m.offers_created.load(Ordering::Relaxed),
        m.offers_accepted.load(Ordering::Relaxed),
        m.offers_declined.load(Ordering::Relaxed),
        m.offers_timed_out.load(Ordering::Relaxed),
        m.batched_assignments.load(Ordering::Relaxed),
        m.batch_meters_saved.load(Ordering::Relaxed),
        m.get_peak_surge(),
        p50,
        p95,
        p99,
        m.rate_limit_allowed.load(Ordering::Relaxed),
        m.rate_limit_rejected.load(Ordering::Relaxed),
        avg_eta_err,
    );
    for entry in m.rate_limit_429_by_class.iter() {
        out.push_str(&format!(
            "tomato_rate_limit_429_by_class{{class=\"{}\"}} {}\n",
            entry.key(),
            entry.value()
        ));
    }
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        out,
    )
}
