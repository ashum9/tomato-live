use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Path, State,
    },
    http::{header, HeaderMap, HeaderValue},
    response::{
        sse::{Event, KeepAlive, Sse},
        Html, IntoResponse, Response,
    },
};
use chrono::Utc;
use futures_util::SinkExt;
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;

use crate::{
    domain::order_fsm::Role,
    error::AppError,
    middleware::auth::AuthUser,
    modules::orders::fetch_rider_live_location,
    state::AppState,
};

const DASHBOARD_HTML: &str = include_str!("../../../static/index.html");

pub async fn serve_dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn authorize_and_snapshot(
    state: &Arc<AppState>,
    user: &AuthUser,
    order_id: Uuid,
) -> Result<(Value, bool), AppError> {
    let row = sqlx::query(
        r#"
        SELECT id, customer_id, restaurant_id, rider_id, status, dispatch_status,
               eta_seconds, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
               is_batched, surge_multiplier, updated_at
        FROM orders WHERE id = $1
        "#,
    )
    .bind(order_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::not_found("ORDER_NOT_FOUND", "Order not found"))?;

    let customer_id: Uuid = row.get("customer_id");
    let restaurant_id: Uuid = row.get("restaurant_id");
    let rider_id: Option<Uuid> = row.get("rider_id");
    let status: String = row.get("status");

    let allowed = match user.role {
        Role::Admin => true,
        Role::Customer => user.id == customer_id,
        Role::Restaurant => user.id == restaurant_id,
        Role::Rider => rider_id == Some(user.id),
    };
    if !allowed {
        return Err(AppError::forbidden(
            "ORDER_ACCESS_DENIED",
            "You do not have access to track this order",
        ));
    }

    let rider_loc = match rider_id {
        Some(rid) => fetch_rider_live_location(state, rid).await,
        None => None,
    };
    let eta_s: Option<i32> = row.get("eta_seconds");
    let is_terminal = matches!(status.as_str(), "DELIVERED" | "CANCELLED");

    let snapshot = json!({
        "type": "snapshot",
        "order_id": order_id,
        "status": status,
        "dispatch_status": row.get::<String, _>("dispatch_status"),
        "rider_id": rider_id,
        "rider_location": rider_loc,
        "lat": rider_loc.as_ref().map(|p| p.lat),
        "lng": rider_loc.as_ref().map(|p| p.lng),
        "pickup_location": {
            "lat": row.get::<f64, _>("pickup_lat"),
            "lng": row.get::<f64, _>("pickup_lng"),
        },
        "delivery_location": {
            "lat": row.get::<f64, _>("dropoff_lat"),
            "lng": row.get::<f64, _>("dropoff_lng"),
        },
        "eta_seconds": eta_s,
        "eta_minutes": eta_s.map(|s| (s as f64 / 60.0 * 10.0).round() / 10.0),
        "eta": eta_s,
        "is_batched": row.get::<bool, _>("is_batched"),
        "surge_multiplier": row.get::<f64, _>("surge_multiplier"),
        "timestamp": Utc::now().to_rfc3339(),
    });

    Ok((snapshot, is_terminal))
}

fn apply_sse_headers(headers: &mut HeaderMap) {
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-cache, no-transform"),
    );
    headers.insert(
        header::HeaderName::from_static("x-accel-buffering"),
        HeaderValue::from_static("no"),
    );
}

/// GET /api/orders/:id/track — Live SSE stream with unnamed `data:` frames (universal parser support).
/// Isolated from TimeoutLayer & CompressionLayer; closes cleanly on DELIVERED/CANCELLED or SIGTERM.
#[utoipa::path(
    get,
    path = "/api/orders/{id}/track",
    tag = "Realtime",
    security(("bearer_auth" = [])),
    params(("id" = Uuid, Path, description = "Order UUID")),
    responses(
        (status = 200, description = "Server-Sent Events tracking stream (text/event-stream)"),
        (status = 403, description = "Forbidden", body = crate::error::ErrorEnvelope),
        (status = 404, description = "Order not found", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn track_order_sse(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(order_id): Path<Uuid>,
) -> Result<Response, AppError> {
    let (snapshot, is_terminal) = authorize_and_snapshot(&state, &user, order_id).await?;
    let mut rx = state.events.subscribe_order(order_id);
    let shutdown = state.shutdown.clone();

    let stream = async_stream::stream! {
            // Emit immediate snapshot on connect (no custom `event:` name for universal parser support!)
            yield Ok::<Event, Infallible>(Event::default().data(snapshot.to_string()));
            if is_terminal {
                return;
            }

            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        yield Ok::<Event, Infallible>(Event::default().data(json!({
                            "type": "shutdown",
                            "order_id": order_id,
                            "timestamp": Utc::now().to_rfc3339(),
                        }).to_string()));
                        break;
                    }
                    msg = rx.recv() => {
                        match msg {
                            Ok(payload) => {
                                let close = payload.contains("\"status\":\"DELIVERED\"")
                                    || payload.contains("\"status\":\"CANCELLED\"");
                                yield Ok::<Event, Infallible>(Event::default().data(payload));
                                if close {
                                    break;
                                }
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                continue;
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                break;
                            }
                        }
                    }
                }
            }
        };

    let mut resp = Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keepalive"))
        .into_response();
    apply_sse_headers(resp.headers_mut());
    Ok(resp)
}

/// GET /ws/orders/:id/track — Full WebSocket mirror emitting identical JSON payloads.
pub async fn track_order_ws(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(order_id): Path<Uuid>,
    ws: WebSocketUpgrade,
) -> Result<Response, AppError> {
    let (snapshot, is_terminal) = authorize_and_snapshot(&state, &user, order_id).await?;
    let rx = state.events.subscribe_order(order_id);
    let shutdown = state.shutdown.clone();

    Ok(ws.on_upgrade(move |socket| handle_order_ws(socket, snapshot, is_terminal, rx, shutdown)))
}

async fn handle_order_ws(
    mut socket: WebSocket,
    snapshot: Value,
    is_terminal: bool,
    mut rx: tokio::sync::broadcast::Receiver<String>,
    shutdown: tokio_util::sync::CancellationToken,
) {
    if socket.send(Message::Text(snapshot.to_string().into())).await.is_err() || is_terminal {
        return;
    }

    let mut ping_tick = tokio::time::interval(Duration::from_secs(20));
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                let _ = socket.close().await;
                break;
            }
            _ = ping_tick.tick() => {
                if socket.send(Message::Ping(vec![].into())).await.is_err() {
                    break;
                }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                    _ => {}
                }
            }
            msg = rx.recv() => {
                match msg {
                    Ok(payload) => {
                        let close = payload.contains("\"status\":\"DELIVERED\"")
                            || payload.contains("\"status\":\"CANCELLED\"");
                        if socket.send(Message::Text(payload.into())).await.is_err() || close {
                            break;
                        }
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                }
            }
        }
    }
}

/// GET /api/ops/stream — Live SSE telemetry stream powering the Dispatch Radar UI at GET /.
pub async fn ops_telemetry_sse(State(state): State<Arc<AppState>>) -> Response {
    let mut rx = state.events.subscribe_ops();
    let shutdown = state.shutdown.clone();

    let stream = async_stream::stream! {
            yield Ok::<Event, Infallible>(Event::default().data(json!({
                "type": "connected",
                "timestamp": Utc::now().to_rfc3339(),
            }).to_string()));
            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    msg = rx.recv() => {
                        match msg {
                            Ok(payload) => yield Ok::<Event, Infallible>(Event::default().data(payload)),
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                        }
                    }
                }
            }
        };

    let mut resp = Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)).text("keepalive"))
        .into_response();
    apply_sse_headers(resp.headers_mut());
    resp
}
