pub mod config;
pub mod domain;
pub mod error;
pub mod infra;
pub mod middleware;
pub mod modules;
pub mod openapi;
pub mod state;

use std::sync::Arc;
use std::time::Duration;

use axum::{
    http::StatusCode,
    middleware as axum_mw,
    response::{Html, IntoResponse},
    routing::{get, post},
    Json, Router,
};
use tower_http::{
    catch_panic::CatchPanicLayer,
    cors::{Any, CorsLayer},
    timeout::TimeoutLayer,
    trace::TraceLayer,
};
use utoipa::OpenApi;
use utoipa_scalar::Scalar;

use crate::{
    error::AppError,
    middleware::request_id::request_id_middleware,
    modules::{auth, eval, ops, orders, payments, realtime, riders, support},
    openapi::ApiDoc,
    state::AppState,
};

async fn api_not_found() -> AppError {
    AppError::not_found("ROUTE_NOT_FOUND", "Endpoint not found")
}

pub fn build_router(state: Arc<AppState>) -> Router {
    let spec = ApiDoc::openapi();
    let spec_json = spec.clone();

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    // Isolated realtime sub-router: NO TimeoutLayer and NO CompressionLayer!
    let realtime_routes = Router::new()
        .route("/api/orders/{id}/track", get(realtime::track_order_sse))
        .route("/ws/orders/{id}/track", get(realtime::track_order_ws))
        .route("/api/ops/stream", get(realtime::ops_telemetry_sse));

    let api_routes = Router::new()
        // Health & Telemetry
        .route("/healthz", get(ops::healthz))
        .route("/readyz", get(ops::readyz))
        .route("/metrics", get(ops::prometheus_metrics))
        // Auth (M1)
        .route("/api/auth/register", post(auth::register))
        .route("/api/auth/login", post(auth::login))
        // Eval Test Hook #1 + Demo Burst
        .route("/api/eval/actors", post(eval::create_eval_actors))
        .route("/api/eval/demo-burst", post(eval::trigger_demo_burst))
        // Orders (M2 + Hook #4)
        .route("/api/orders", post(orders::create_order))
        .route("/api/orders/{id}", get(orders::get_order))
        .route("/api/orders/{id}/status", post(orders::update_order_status))
        .route(
            "/api/orders/{id}/dispatch-log",
            get(ops::get_order_dispatch_log),
        )
        // Riders (M3 + M4 + Hook #2 + Batching)
        .route(
            "/api/riders/{id}/location",
            post(riders::update_rider_location),
        )
        .route("/api/riders/{id}/offers", get(riders::get_rider_offers))
        .route(
            "/api/riders/{id}/offers/{offerId}/accept",
            post(riders::accept_offer),
        )
        .route(
            "/api/riders/{id}/offers/{offerId}/reject",
            post(riders::reject_offer),
        )
        .route("/api/riders/{id}/route", get(riders::get_rider_route))
        // Payments Webhook (M6 + Hook #3 — raw bytes verified before JSON parsing)
        .route("/api/payments/webhook", post(payments::payment_webhook))
        // AI Support (M7)
        .route("/api/support/ask", post(support::ask_support))
        // Ops / Bonus Observability
        .route("/api/ops/surge", get(ops::get_surge_zones))
        .route("/api/ops/batches", get(ops::get_batches))
        .route("/api/ops/delays", get(ops::get_delays))
        .route("/api/ops/invariants", get(ops::get_invariants))
        .route("/api/ops/snapshot", get(ops::get_radar_snapshot))
        // OpenAPI JSON + Scalar UI at /docs
        .route(
            "/openapi.json",
            get(move || async move { Json(spec_json.clone()) }),
        )
        .route(
            "/docs",
            get(move || async move { Html(Scalar::new(spec.clone()).to_html()) }),
        )
        // Embedded Live Dispatch Radar UI at GET /
        .route("/", get(realtime::serve_dashboard))
        .fallback(api_not_found)
        .layer(TimeoutLayer::with_status_code(
            StatusCode::REQUEST_TIMEOUT,
            Duration::from_secs(30),
        ));

    api_routes
        .merge(realtime_routes)
        .layer(CatchPanicLayer::custom(|_| {
            AppError::internal_msg("Unhandled server error").into_response()
        }))
        .layer(axum_mw::from_fn(request_id_middleware))
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state)
}
