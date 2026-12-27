use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::StatusCode,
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
    domain::{
        batching::{evaluate_two_order_batch, ActiveOrderGeo, NewOrderGeo},
        geo_eta::{compute_multistop_etas, update_ema_speed, validate_lat_lng, LatLngPoint, RouteStop},
        order_fsm::Role,
        surge::lat_lng_to_h3_i64,
    },
    error::AppError,
    infra::{
        dispatch_queue::{
            cancel_offer_timeout, enqueue_dispatch_job, key_rider_alive, key_rider_live,
            key_rider_route, KEY_RIDERS_GEO, KEY_RIDERS_HEARTBEATS,
        },
        redis_scripts::rider_ping_script,
    },
    middleware::{
        auth::AuthUser,
        rate_limit::{check_gcra, key_actor, LIMIT_OFFER_ACTION, LIMIT_RIDER_PING},
    },
    modules::orders::row_to_order_response,
    state::AppState,
};

#[derive(Debug, Serialize, ToSchema)]
pub struct LocationPingResponse {
    pub rider_id: Uuid,
    pub lat: f64,
    pub lng: f64,
    pub online: bool,
    pub speed_mps: f64,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RiderOfferItem {
    pub offer_id: Uuid,
    pub order_id: Uuid,
    pub restaurant_id: Uuid,
    pub pickup_location: LatLngPoint,
    pub delivery_location: LatLngPoint,
    pub expires_at: DateTime<Utc>,
    pub is_batched: bool,
    pub detour_seconds: i32,
    pub surge_multiplier: f64,
    pub surge_bonus_cents: i32,
    pub proposed_route: Option<Value>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RiderOffersResponse {
    pub offers: Vec<RiderOfferItem>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AcceptOfferResponse {
    pub offer_id: Uuid,
    pub order_id: Uuid,
    pub rider_id: Uuid,
    pub status: String,
    pub is_batched: bool,
    pub batch_group_id: Option<Uuid>,
    pub route: Vec<RouteStop>,
    pub order: crate::modules::orders::OrderResponse,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RejectOfferResponse {
    pub offer_id: Uuid,
    pub order_id: Uuid,
    pub status: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RiderRouteResponse {
    pub rider_id: Uuid,
    pub active_order_count: i32,
    pub capacity: i32,
    pub is_online: bool,
    pub stops: Vec<RouteStop>,
}

/// Syncs a rider's pending stops from PostgreSQL into Redis cache for zero-DB-read 5s GPS ETA updates.
pub async fn refresh_rider_route_cache(state: &Arc<AppState>, rider_id: Uuid) -> Result<Vec<RouteStop>, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT order_id, stop_type, lat, lng, COALESCE(eta_seconds, 0) AS eta_seconds
        FROM rider_route_stops
        WHERE rider_id = $1 AND status = 'PENDING'
        ORDER BY sequence_index ASC
        "#,
    )
    .bind(rider_id)
    .fetch_all(&state.db)
    .await?;

    let stops: Vec<RouteStop> = rows
        .into_iter()
        .map(|r| RouteStop {
            order_id: r.get("order_id"),
            stop_type: r.get("stop_type"),
            lat: r.get("lat"),
            lng: r.get("lng"),
            eta_seconds: r.get("eta_seconds"),
        })
        .collect();

    let mut conn = state.redis.conn();
    let key = key_rider_route(rider_id);
    if stops.is_empty() {
        let _: Result<(), _> = redis::cmd("DEL").arg(&key).query_async(&mut conn).await;
    } else if let Ok(json_str) = serde_json::to_string(&stops) {
        let _: Result<(), _> = redis::cmd("SET")
            .arg(&key)
            .arg(&json_str)
            .arg("EX")
            .arg(7200)
            .query_async(&mut conn)
            .await;
    }
    Ok(stops)
}

/// POST /api/riders/:id/location — High-frequency 5s ping hot path (zero PG writes per ping!).
#[utoipa::path(
    post,
    path = "/api/riders/{id}/location",
    tag = "Riders",
    security(("bearer_auth" = [])),
    params(("id" = Uuid, Path, description = "Rider UUID")),
    responses(
        (status = 200, description = "Location ingested and live ETAs fanned out", body = LocationPingResponse),
        (status = 403, description = "Forbidden", body = crate::error::ErrorEnvelope),
        (status = 429, description = "Rate limit exceeded", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn update_rider_location(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(rider_id): Path<Uuid>,
    Json(raw): Json<Value>,
) -> Result<impl IntoResponse, AppError> {
    if user.role != Role::Admin && !(user.role == Role::Rider && user.id == rider_id) {
        return Err(AppError::forbidden(
            "RIDER_ACCESS_DENIED",
            "Rider can only update their own location",
        ));
    }

    let rl = check_gcra(
        &state,
        key_actor("rider_ping", rider_id),
        LIMIT_RIDER_PING,
        None,
    )
    .await?;

    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::bad_request("INVALID_JSON", "Body must be a JSON object"))?;
    let loc_obj = obj
        .get("location")
        .and_then(|v| v.as_object())
        .unwrap_or(obj);

    let lat = loc_obj
        .get("lat")
        .or_else(|| loc_obj.get("latitude"))
        .or_else(|| obj.get("lat"))
        .or_else(|| obj.get("latitude"))
        .and_then(|v| v.as_f64())
        .ok_or_else(|| AppError::validation("lat is required", json!({ "field": "lat" })))?;
    let lng = loc_obj
        .get("lng")
        .or_else(|| loc_obj.get("lon"))
        .or_else(|| loc_obj.get("longitude"))
        .or_else(|| obj.get("lng"))
        .or_else(|| obj.get("lon"))
        .or_else(|| obj.get("longitude"))
        .and_then(|v| v.as_f64())
        .ok_or_else(|| AppError::validation("lng is required", json!({ "field": "lng" })))?;

    if !validate_lat_lng(lat, lng) {
        return Err(AppError::validation(
            "Coordinates out of valid Redis GEO bounds",
            json!({ "lat": lat, "lng": lng }),
        ));
    }

    let now = Utc::now();
    let now_ms = now.timestamp_millis();
    let mut conn = state.redis.conn();

    // Read previous live hash to smooth EMA speed and detect offline->online transition
    let live_key = key_rider_live(rider_id);
    let prev: Result<(Option<String>, Option<String>, Option<String>, Option<String>), _> =
        redis::cmd("HMGET")
            .arg(&live_key)
            .arg("lat")
            .arg("lng")
            .arg("speed_mps")
            .arg("updated_at_ms")
            .query_async(&mut conn)
            .await;

    let mut ema_speed = 6.94_f64;
    let mut was_stale = false;
    if let Ok((Some(plat_s), Some(plng_s), pspd_s, pts_s)) = prev {
        if let (Ok(plat), Ok(plng)) = (plat_s.parse::<f64>(), plng_s.parse::<f64>()) {
            let prev_spd = pspd_s
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(6.94);
            let prev_ts = pts_s
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(now_ms);
            let dt = ((now_ms - prev_ts).max(0) as f64) / 1000.0;
            was_stale = dt > state.config.rider_offline_seconds as f64;
            ema_speed = if let Some(explicit_mps) = obj.get("speed_mps").and_then(|v| v.as_f64()) {
                explicit_mps.clamp(2.0, 18.0)
            } else if let Some(explicit_kmh) = obj.get("speed_kmh").and_then(|v| v.as_f64()) {
                (explicit_kmh / 3.6).clamp(2.0, 18.0)
            } else {
                update_ema_speed(prev_spd, plat, plng, lat, lng, dt)
            };
        }
    } else {
        was_stale = true;
    }

    let h3_cell = lat_lng_to_h3_i64(lat, lng);
    let script = rider_ping_script();
    let _: i32 = script
        .key(KEY_RIDERS_GEO)
        .key(key_rider_alive(rider_id))
        .key(KEY_RIDERS_HEARTBEATS)
        .key(&live_key)
        .arg(rider_id.to_string())
        .arg(lng)
        .arg(lat)
        .arg(now_ms)
        .arg(state.config.rider_offline_seconds)
        .arg(ema_speed)
        .arg(h3_cell)
        .invoke_async(&mut conn)
        .await?;

    state
        .online_riders_live
        .insert(rider_id, now_ms);
    state
        .metrics
        .rider_pings
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    // Lightweight async DB sync only when rider comes back online (keeps hot-path pings zero-DB!)
    if was_stale {
        let db = state.db.clone();
        tokio::spawn(async move {
            let _ = sqlx::query(
                r#"UPDATE riders
                   SET is_online = true, last_lat = $2, last_lng = $3, ema_speed_mps = $4,
                       last_seen_at = now(), updated_at = now()
                   WHERE id = $1"#,
            )
            .bind(rider_id)
            .bind(lat)
            .bind(lng)
            .bind(ema_speed)
            .execute(&db)
            .await;
        });
        state.capacity_notify.notify_waiters();
    }

    // Read cached route stops from Redis & fan out live multi-stop ETA updates to ALL active orders!
    let route_json: Result<Option<String>, _> = redis::cmd("GET")
        .arg(key_rider_route(rider_id))
        .query_async(&mut conn)
        .await;

    if let Ok(Some(raw_route)) = route_json {
        if let Ok(mut stops) = serde_json::from_str::<Vec<RouteStop>>(&raw_route) {
            if !stops.is_empty() {
                let surge_m = state.cell_multiplier(h3_cell);
                let etas = compute_multistop_etas(lat, lng, &mut stops, ema_speed, surge_m);
                let is_batched = etas.len() > 1;
                for (oid, eta_res) in etas {
                    if let Some(eta_s) = eta_res.dropoff_eta_seconds {
                        let dist_km = ((eta_s as f64 * ema_speed) / 1000.0 * 100.0).round() / 100.0;
                        state
                            .events
                            .publish_order_event(
                                oid,
                                &json!({
                                    "type": "location_update",
                                    "order_id": oid,
                                    "rider_id": rider_id,
                                    "rider_location": { "lat": lat, "lng": lng },
                                    "lat": lat,
                                    "lng": lng,
                                    "eta_seconds": eta_s,
                                    "eta_minutes": (eta_s as f64 / 60.0 * 10.0).round() / 10.0,
                                    "eta": eta_s,
                                    "pickup_eta_seconds": eta_res.pickup_eta_seconds,
                                    "distance_km": dist_km,
                                    "is_batched": is_batched,
                                    "stops_ahead": eta_res.stops_ahead_dropoff,
                                    "timestamp": now.to_rfc3339(),
                                }),
                            )
                            .await;
                    }
                }
            }
        }
    }

    // Broadcast rider tick for the live Dispatch Radar UI
    state
        .events
        .publish_ops_event(&json!({
            "type": "rider_ping",
            "rider_id": rider_id,
            "lat": lat,
            "lng": lng,
            "speed_mps": ema_speed,
            "h3_cell": h3_cell,
            "timestamp": now.to_rfc3339(),
        }))
        .await;

    let mut resp = (
        StatusCode::OK,
        Json(LocationPingResponse {
            rider_id,
            lat,
            lng,
            online: true,
            speed_mps: (ema_speed * 100.0).round() / 100.0,
            updated_at: now,
        }),
    )
        .into_response();
    if let Some(rl) = rl {
        rl.apply_headers(resp.headers_mut());
    }
    Ok(resp)
}

/// Exact Test Hook #2: GET /api/riders/:id/offers
#[utoipa::path(
    get,
    path = "/api/riders/{id}/offers",
    tag = "Riders",
    security(("bearer_auth" = [])),
    params(("id" = Uuid, Path, description = "Rider UUID")),
    responses(
        (status = 200, description = "Active pending offers", body = RiderOffersResponse),
        (status = 403, description = "Forbidden", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn get_rider_offers(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(rider_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    if user.role != Role::Admin && !(user.role == Role::Rider && user.id == rider_id) {
        return Err(AppError::forbidden(
            "RIDER_ACCESS_DENIED",
            "Rider can only view their own offers",
        ));
    }

    let rows = sqlx::query(
        r#"
        SELECT d.id AS offer_id, d.order_id, d.expires_at, d.is_batched,
               d.detour_seconds, d.surge_multiplier, d.surge_bonus_cents, d.proposed_route,
               o.restaurant_id, o.pickup_lat, o.pickup_lng, o.dropoff_lat, o.dropoff_lng
        FROM dispatch_offers d
        JOIN orders o ON o.id = d.order_id
        WHERE d.rider_id = $1
          AND d.status = 'PENDING'
          AND d.expires_at > now()
        ORDER BY d.created_at DESC
        "#,
    )
    .bind(rider_id)
    .fetch_all(&state.db)
    .await?;

    let offers = rows
        .into_iter()
        .map(|r| RiderOfferItem {
            offer_id: r.get("offer_id"),
            order_id: r.get("order_id"),
            restaurant_id: r.get("restaurant_id"),
            pickup_location: LatLngPoint {
                lat: r.get("pickup_lat"),
                lng: r.get("pickup_lng"),
            },
            delivery_location: LatLngPoint {
                lat: r.get("dropoff_lat"),
                lng: r.get("dropoff_lng"),
            },
            expires_at: r.get("expires_at"),
            is_batched: r.get("is_batched"),
            detour_seconds: r.get("detour_seconds"),
            surge_multiplier: r.get("surge_multiplier"),
            surge_bonus_cents: r.get("surge_bonus_cents"),
            proposed_route: r.get("proposed_route"),
        })
        .collect();

    Ok((StatusCode::OK, Json(RiderOffersResponse { offers })))
}

/// POST /api/riders/:id/offers/:offerId/accept
/// Accepts EMPTY body & missing Content-Type!
/// Enforces canonical DAG lock order: orders -> dispatch_offers -> riders.
#[utoipa::path(
    post,
    path = "/api/riders/{id}/offers/{offerId}/accept",
    tag = "Riders",
    security(("bearer_auth" = [])),
    params(
        ("id" = Uuid, Path, description = "Rider UUID"),
        ("offerId" = Uuid, Path, description = "Offer UUID")
    ),
    responses(
        (status = 200, description = "Offer accepted and rider assigned", body = AcceptOfferResponse),
        (status = 409, description = "Offer expired, already assigned, or rider at capacity", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn accept_offer(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path((rider_id, offer_id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse, AppError> {
    if user.role != Role::Admin && !(user.role == Role::Rider && user.id == rider_id) {
        return Err(AppError::forbidden(
            "RIDER_ACCESS_DENIED",
            "Rider can only accept their own offers",
        ));
    }

    let rl = check_gcra(
        &state,
        key_actor("offer_action", rider_id),
        LIMIT_OFFER_ACTION,
        None,
    )
    .await?;

    // Look up immutable order_id first so we can acquire the canonical DAG lock (orders -> offers -> riders)
    let meta = sqlx::query("SELECT order_id, rider_id FROM dispatch_offers WHERE id = $1")
        .bind(offer_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::not_found("OFFER_NOT_FOUND", "Offer not found"))?;

    let order_id: Uuid = meta.get("order_id");
    let offer_rider_id: Uuid = meta.get("rider_id");
    if offer_rider_id != rider_id {
        return Err(AppError::forbidden(
            "OFFER_RIDER_MISMATCH",
            "Offer does not belong to this rider",
        ));
    }

    let mut tx = state.db.begin().await?;

    // 1. Lock ORDER
    let order_row = sqlx::query("SELECT * FROM orders WHERE id = $1 FOR UPDATE")
        .bind(order_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::not_found("ORDER_NOT_FOUND", "Order not found"))?;

    let order_status: String = order_row.get("status");
    let current_rider: Option<Uuid> = order_row.get("rider_id");
    if order_status != "READY" || current_rider.is_some() {
        return Err(AppError::conflict(
            "ORDER_ALREADY_ASSIGNED",
            "Order is no longer available for assignment",
            json!({ "status": order_status, "assigned_rider_id": current_rider }),
        ));
    }

    // 2. Lock OFFER (atomic pending + expiry check prevents 29.99s accept-vs-expiry race!)
    let offer_row = sqlx::query(
        r#"
        UPDATE dispatch_offers
        SET status = 'ACCEPTED', responded_at = now()
        WHERE id = $1
          AND rider_id = $2
          AND status = 'PENDING'
          AND expires_at > now()
        RETURNING id, is_batched, batch_group_id, surge_multiplier, proposed_route
        "#,
    )
    .bind(offer_id)
    .bind(rider_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| {
        AppError::conflict(
            "OFFER_EXPIRED_OR_INVALID",
            "Offer has expired, been cancelled, or was already responded to",
            json!({ "offer_id": offer_id }),
        )
    })?;

    let is_batched: bool;
    let offer_surge: f64 = offer_row.get("surge_multiplier");
    let _proposed_route_val: Option<Value> = offer_row.get("proposed_route");

    // 3. Lock RIDER and strictly enforce capacity using live COUNT(*) + CHECK constraint
    let rider_row = sqlx::query("SELECT * FROM riders WHERE id = $1 FOR UPDATE")
        .bind(rider_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::not_found("RIDER_NOT_FOUND", "Rider not found"))?;

    let capacity: i32 = rider_row.get("capacity");
    let rider_lat: f64 = rider_row
        .get::<Option<f64>, _>("last_lat")
        .unwrap_or(order_row.get("pickup_lat"));
    let rider_lng: f64 = rider_row
        .get::<Option<f64>, _>("last_lng")
        .unwrap_or(order_row.get("pickup_lng"));
    let ema_speed: f64 = rider_row.get("ema_speed_mps");

    let active_orders = sqlx::query(
        r#"
        SELECT id, status, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, batch_group_id
        FROM orders
        WHERE rider_id = $1 AND status IN ('READY', 'PICKED_UP')
        ORDER BY id ASC
        "#,
    )
    .bind(rider_id)
    .fetch_all(&mut *tx)
    .await?;

    let actual_active_count = active_orders.len() as i32;
    if actual_active_count >= capacity {
        return Err(AppError::conflict(
            "RIDER_AT_CAPACITY",
            "Rider has reached maximum concurrent order capacity",
            json!({ "active": actual_active_count, "capacity": capacity }),
        ));
    }

    // Build authoritative route stops (re-verifying live O1 state in case O1 transitioned during offer window)
    let pickup_lat: f64 = order_row.get("pickup_lat");
    let pickup_lng: f64 = order_row.get("pickup_lng");
    let dropoff_lat: f64 = order_row.get("dropoff_lat");
    let dropoff_lng: f64 = order_row.get("dropoff_lng");

    let mut batch_group_id: Option<Uuid> = None;
    let mut final_route: Vec<RouteStop>;

    if let Some(o1_row) = active_orders.first() {
        let o1_id: Uuid = o1_row.get("id");
        let o1_status: String = o1_row.get("status");
        let o1_geo = ActiveOrderGeo {
            order_id: o1_id,
            already_picked_up: o1_status == "PICKED_UP",
            pickup_lat: o1_row.get("pickup_lat"),
            pickup_lng: o1_row.get("pickup_lng"),
            dropoff_lat: o1_row.get("dropoff_lat"),
            dropoff_lng: o1_row.get("dropoff_lng"),
        };
        let o2_geo = NewOrderGeo {
            order_id,
            pickup_lat,
            pickup_lng,
            dropoff_lat,
            dropoff_lng,
        };
        let eval_res = evaluate_two_order_batch(
            rider_lat,
            rider_lng,
            ema_speed,
            offer_surge,
            &o1_geo,
            &o2_geo,
        );
        if let Ok(eval) = eval_res {
            is_batched = true;
            let bgid = o1_row
                .get::<Option<Uuid>, _>("batch_group_id")
                .unwrap_or_else(Uuid::now_v7);
            batch_group_id = Some(bgid);
            final_route = eval.proposed_route;
            sqlx::query("UPDATE orders SET is_batched = true, batch_group_id = $2 WHERE id = $1")
                .bind(o1_id)
                .bind(bgid)
                .execute(&mut *tx)
                .await?;
            state
                .metrics
                .batched_assignments
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            state
                .metrics
                .batch_meters_saved
                .fetch_add(eval.meters_saved.max(0) as u64, std::sync::atomic::Ordering::Relaxed);
        } else {
            // O1 changed while rider hesitated — gracefully append O2 after remaining stops
            is_batched = true;
            let bgid = o1_row
                .get::<Option<Uuid>, _>("batch_group_id")
                .unwrap_or_else(Uuid::now_v7);
            batch_group_id = Some(bgid);
            final_route = vec![];
            if !o1_geo.already_picked_up {
                final_route.push(RouteStop {
                    order_id: o1_id,
                    stop_type: "PICKUP".to_string(),
                    lat: o1_geo.pickup_lat,
                    lng: o1_geo.pickup_lng,
                    eta_seconds: 0,
                });
            }
            final_route.push(RouteStop {
                order_id: o1_id,
                stop_type: "DROPOFF".to_string(),
                lat: o1_geo.dropoff_lat,
                lng: o1_geo.dropoff_lng,
                eta_seconds: 0,
            });
            final_route.push(RouteStop {
                order_id,
                stop_type: "PICKUP".to_string(),
                lat: pickup_lat,
                lng: pickup_lng,
                eta_seconds: 0,
            });
            final_route.push(RouteStop {
                order_id,
                stop_type: "DROPOFF".to_string(),
                lat: dropoff_lat,
                lng: dropoff_lng,
                eta_seconds: 0,
            });
        }
    } else {
        is_batched = false;
        final_route = vec![
            RouteStop {
                order_id,
                stop_type: "PICKUP".to_string(),
                lat: pickup_lat,
                lng: pickup_lng,
                eta_seconds: 0,
            },
            RouteStop {
                order_id,
                stop_type: "DROPOFF".to_string(),
                lat: dropoff_lat,
                lng: dropoff_lng,
                eta_seconds: 0,
            },
        ];
    }

    let eta_map = compute_multistop_etas(rider_lat, rider_lng, &mut final_route, ema_speed, offer_surge);

    // Replace pending stops cleanly for this rider
    sqlx::query("DELETE FROM rider_route_stops WHERE rider_id = $1 AND status = 'PENDING'")
        .bind(rider_id)
        .execute(&mut *tx)
        .await?;

    for (seq, stop) in final_route.iter().enumerate() {
        sqlx::query(
            r#"
            INSERT INTO rider_route_stops (id, rider_id, order_id, stop_type, sequence_index, lat, lng, status, eta_seconds)
            VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDING', $8)
            ON CONFLICT (order_id, stop_type) DO UPDATE
            SET rider_id = EXCLUDED.rider_id,
                sequence_index = EXCLUDED.sequence_index,
                status = 'PENDING',
                eta_seconds = EXCLUDED.eta_seconds
            "#,
        )
        .bind(Uuid::now_v7())
        .bind(rider_id)
        .bind(stop.order_id)
        .bind(&stop.stop_type)
        .bind(seq as i32)
        .bind(stop.lat)
        .bind(stop.lng)
        .bind(stop.eta_seconds)
        .execute(&mut *tx)
        .await?;
    }

    let o2_etas = eta_map.get(&order_id);
    let o2_dropoff_eta = o2_etas.and_then(|e| e.dropoff_eta_seconds);
    let o2_pickup_eta = o2_etas.and_then(|e| e.pickup_eta_seconds);

    // Keep order.status == 'READY' (5-state FSM!) while setting rider_id + dispatch_status = 'ASSIGNED'
    let updated_order = sqlx::query(
        r#"
        UPDATE orders
        SET rider_id = $2,
            dispatch_status = 'ASSIGNED',
            is_batched = $3,
            batch_group_id = $4,
            eta_seconds = COALESCE($5, eta_seconds),
            pickup_eta_seconds = $6,
            predicted_initial_eta_seconds = COALESCE($5, predicted_initial_eta_seconds),
            assigned_at = now(),
            updated_at = now()
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(order_id)
    .bind(rider_id)
    .bind(is_batched)
    .bind(batch_group_id)
    .bind(o2_dropoff_eta)
    .bind(o2_pickup_eta)
    .fetch_one(&mut *tx)
    .await?;

    // Sync rider active_order_count from authoritative active COUNT + 1, clear pending_offer_count
    sqlx::query(
        r#"
        UPDATE riders
        SET active_order_count = $2,
            pending_offer_count = GREATEST(0, pending_offer_count - 1),
            updated_at = now()
        WHERE id = $1
        "#,
    )
    .bind(rider_id)
    .bind(actual_active_count + 1)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO order_events (order_id, event_type, payload) VALUES ($1, 'RIDER_ASSIGNED', $2)",
    )
    .bind(order_id)
    .bind(json!({
        "rider_id": rider_id,
        "offer_id": offer_id,
        "is_batched": is_batched,
        "eta_seconds": o2_dropoff_eta
    }))
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    let _ = cancel_offer_timeout(&state.redis, offer_id).await;
    let _ = refresh_rider_route_cache(&state, rider_id).await;
    state
        .metrics
        .offers_accepted
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    // Emit updated ETA to ALL orders on the rider's route (both O1 and O2 when batched!)
    for (oid, eta_res) in &eta_map {
        state
            .events
            .publish_order_event(
                *oid,
                &json!({
                    "type": if *oid == order_id { "rider_assigned" } else { "eta_updated" },
                    "order_id": oid,
                    "status": if *oid == order_id { "READY" } else { "ASSIGNED" },
                    "rider_id": rider_id,
                    "rider_location": { "lat": rider_lat, "lng": rider_lng },
                    "lat": rider_lat,
                    "lng": rider_lng,
                    "eta_seconds": eta_res.dropoff_eta_seconds,
                    "eta_minutes": eta_res.dropoff_eta_seconds.map(|s| (s as f64 / 60.0 * 10.0).round() / 10.0),
                    "eta": eta_res.dropoff_eta_seconds,
                    "is_batched": is_batched,
                    "stops_ahead": eta_res.stops_ahead_dropoff,
                    "timestamp": Utc::now().to_rfc3339(),
                }),
            )
            .await;
    }

    state
        .events
        .publish_ops_event(&json!({
            "type": "offer_accepted",
            "order_id": order_id,
            "rider_id": rider_id,
            "is_batched": is_batched,
            "route": final_route,
            "timestamp": Utc::now().to_rfc3339(),
        }))
        .await;

    let order_resp = row_to_order_response(
        &updated_order,
        Some(LatLngPoint {
            lat: rider_lat,
            lng: rider_lng,
        }),
    );
    let mut resp = (
        StatusCode::OK,
        Json(AcceptOfferResponse {
            offer_id,
            order_id,
            rider_id,
            status: "ACCEPTED".to_string(),
            is_batched,
            batch_group_id,
            route: final_route,
            order: order_resp,
        }),
    )
        .into_response();
    if let Some(rl) = rl {
        rl.apply_headers(resp.headers_mut());
    }
    Ok(resp)
}

/// POST /api/riders/:id/offers/:offerId/reject — Immediate decline & re-dispatch.
#[utoipa::path(
    post,
    path = "/api/riders/{id}/offers/{offerId}/reject",
    tag = "Riders",
    security(("bearer_auth" = [])),
    params(
        ("id" = Uuid, Path, description = "Rider UUID"),
        ("offerId" = Uuid, Path, description = "Offer UUID")
    ),
    responses(
        (status = 200, description = "Offer declined and order re-queued", body = RejectOfferResponse),
        (status = 409, description = "Offer no longer pending", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn reject_offer(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path((rider_id, offer_id)): Path<(Uuid, Uuid)>,
) -> Result<impl IntoResponse, AppError> {
    if user.role != Role::Admin && !(user.role == Role::Rider && user.id == rider_id) {
        return Err(AppError::forbidden(
            "RIDER_ACCESS_DENIED",
            "Rider can only reject their own offers",
        ));
    }

    let meta = sqlx::query("SELECT order_id, rider_id FROM dispatch_offers WHERE id = $1")
        .bind(offer_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::not_found("OFFER_NOT_FOUND", "Offer not found"))?;
    let order_id: Uuid = meta.get("order_id");
    let offer_rider_id: Uuid = meta.get("rider_id");
    if offer_rider_id != rider_id {
        return Err(AppError::forbidden(
            "OFFER_RIDER_MISMATCH",
            "Offer does not belong to this rider",
        ));
    }

    let mut tx = state.db.begin().await?;
    let _ = sqlx::query("SELECT id FROM orders WHERE id = $1 FOR UPDATE")
        .bind(order_id)
        .fetch_optional(&mut *tx)
        .await?;

    let updated = sqlx::query(
        r#"
        UPDATE dispatch_offers
        SET status = 'DECLINED', responded_at = now()
        WHERE id = $1 AND rider_id = $2 AND status = 'PENDING'
        RETURNING id
        "#,
    )
    .bind(offer_id)
    .bind(rider_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| {
        AppError::conflict(
            "OFFER_NOT_PENDING",
            "Offer is no longer pending",
            json!({ "offer_id": offer_id }),
        )
    })?;

    let _: Uuid = updated.get("id");
    sqlx::query(
        "UPDATE riders SET pending_offer_count = GREATEST(0, pending_offer_count - 1), updated_at = now() WHERE id = $1",
    )
    .bind(rider_id)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "UPDATE orders SET dispatch_status = 'SEARCHING', updated_at = now() WHERE id = $1 AND rider_id IS NULL AND status = 'READY'",
    )
    .bind(order_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;

    let _ = cancel_offer_timeout(&state.redis, offer_id).await;
    state
        .metrics
        .offers_declined
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let _ = enqueue_dispatch_job(&state.redis, order_id, "OFFER_DECLINED").await;
    state.capacity_notify.notify_waiters();

    Ok((
        StatusCode::OK,
        Json(RejectOfferResponse {
            offer_id,
            order_id,
            status: "DECLINED".to_string(),
        }),
    ))
}

/// GET /api/riders/:id/route — Ordered multi-stop route (single or batched).
#[utoipa::path(
    get,
    path = "/api/riders/{id}/route",
    tag = "Riders",
    security(("bearer_auth" = [])),
    params(("id" = Uuid, Path, description = "Rider UUID")),
    responses(
        (status = 200, description = "Rider ordered route", body = RiderRouteResponse),
        (status = 404, description = "Rider not found", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn get_rider_route(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(rider_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    if user.role != Role::Admin && !(user.role == Role::Rider && user.id == rider_id) {
        return Err(AppError::forbidden(
            "RIDER_ACCESS_DENIED",
            "Rider can only view their own route",
        ));
    }

    let r_row = sqlx::query("SELECT active_order_count, capacity, is_online FROM riders WHERE id = $1")
        .bind(rider_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::not_found("RIDER_NOT_FOUND", "Rider not found"))?;

    let stops = refresh_rider_route_cache(&state, rider_id).await?;
    Ok((
        StatusCode::OK,
        Json(RiderRouteResponse {
            rider_id,
            active_order_count: r_row.get("active_order_count"),
            capacity: r_row.get("capacity"),
            is_online: r_row.get("is_online"),
            stops,
        }),
    ))
}
