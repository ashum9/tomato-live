use std::sync::Arc;

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::Row;
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    domain::{
        geo_eta::{single_order_eta_seconds, validate_lat_lng, LatLngPoint},
        order_fsm::{
            validate_transition, OrderStatus, Role, TransitionContext, TransitionError,
            TransitionOutcome,
        },
        surge::lat_lng_to_h3_i64,
    },
    error::AppError,
    infra::dispatch_queue::{
        cancel_offer_timeout, enqueue_dispatch_job, remove_waiting_order,
    },
    middleware::{
        auth::AuthUser,
        rate_limit::{
            check_gcra, client_ip_from_headers, key_actor, key_ip, LIMIT_ORDER_CUSTOMER,
            LIMIT_ORDER_IP, LIMIT_ORDER_STATUS,
        },
    },
    modules::riders::refresh_rider_route_cache,
    state::AppState,
};

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct OrderResponse {
    pub id: Uuid,
    pub status: String,
    pub total: f64,
    pub customer_id: Uuid,
    pub restaurant_id: Uuid,
    pub rider_id: Option<Uuid>,
    pub payment_status: String,
    pub dispatch_status: String,
    pub items: Value,
    pub pickup_location: LatLngPoint,
    pub delivery_location: LatLngPoint,
    pub rider_location: Option<LatLngPoint>,
    pub eta_seconds: Option<i32>,
    pub surge_multiplier: f64,
    pub is_batched: bool,
    pub batch_group_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UpdateStatusRequest {
    #[serde(alias = "state")]
    pub status: String,
    pub reason: Option<String>,
}

pub fn row_to_order_response(row: &sqlx::postgres::PgRow, rider_loc: Option<LatLngPoint>) -> OrderResponse {
    let pickup_lat: f64 = row.get("pickup_lat");
    let pickup_lng: f64 = row.get("pickup_lng");
    let dropoff_lat: f64 = row.get("dropoff_lat");
    let dropoff_lng: f64 = row.get("dropoff_lng");
    OrderResponse {
        id: row.get("id"),
        status: row.get("status"),
        total: row.get("total"),
        customer_id: row.get("customer_id"),
        restaurant_id: row.get("restaurant_id"),
        rider_id: row.get("rider_id"),
        payment_status: row.get("payment_status"),
        dispatch_status: row.get("dispatch_status"),
        items: row.get("items"),
        pickup_location: LatLngPoint {
            lat: pickup_lat,
            lng: pickup_lng,
        },
        delivery_location: LatLngPoint {
            lat: dropoff_lat,
            lng: dropoff_lng,
        },
        rider_location: rider_loc,
        eta_seconds: row.get("eta_seconds"),
        surge_multiplier: row.get("surge_multiplier"),
        is_batched: row.get("is_batched"),
        batch_group_id: row.get("batch_group_id"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

pub async fn fetch_rider_live_location(state: &Arc<AppState>, rider_id: Uuid) -> Option<LatLngPoint> {
    let mut conn = state.redis.conn();
    let key = crate::infra::dispatch_queue::key_rider_live(rider_id);
    let coords: Result<(Option<String>, Option<String>), _> = redis::cmd("HMGET")
        .arg(&key)
        .arg("lat")
        .arg("lng")
        .query_async(&mut conn)
        .await;
    if let Ok((Some(lat_s), Some(lng_s))) = coords {
        if let (Ok(lat), Ok(lng)) = (lat_s.parse::<f64>(), lng_s.parse::<f64>()) {
            return Some(LatLngPoint { lat, lng });
        }
    }
    None
}

fn extract_point_from_value(v: &Value) -> Option<(f64, f64)> {
    if let Some(obj) = v.as_object() {
        let lat = obj
            .get("lat")
            .or_else(|| obj.get("latitude"))
            .and_then(|x| x.as_f64())?;
        let lng = obj
            .get("lng")
            .or_else(|| obj.get("lon"))
            .or_else(|| obj.get("longitude"))
            .and_then(|x| x.as_f64())?;
        return Some((lat, lng));
    }
    None
}

fn extract_idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .or_else(|| headers.get("x-idempotency-key"))
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn canonical_payload_hash(
    restaurant_id: Uuid,
    customer_id: Uuid,
    total: f64,
    items: &Value,
    dropoff_lat: f64,
    dropoff_lng: f64,
) -> String {
    let canonical = format!(
        "{restaurant_id}|{customer_id}|{total:.4}|{}|{dropoff_lat:.6}|{dropoff_lng:.6}",
        items
    );
    let mut hasher = Sha256::new();
    hasher.update(canonical.as_bytes());
    hex::encode(hasher.finalize())
}

/// POST /api/orders (with optional/enforced Idempotency-Key header & liberal field aliases).
#[utoipa::path(
    post,
    path = "/api/orders",
    tag = "Orders",
    security(("bearer_auth" = [])),
    responses(
        (status = 201, description = "Order created", body = OrderResponse),
        (status = 409, description = "Idempotency key payload mismatch", body = crate::error::ErrorEnvelope),
        (status = 429, description = "Rate limit exceeded", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn create_order(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    headers: HeaderMap,
    Json(raw): Json<Value>,
) -> Result<impl IntoResponse, AppError> {
    user.require_roles(&[Role::Customer, Role::Admin])?;

    let ip = client_ip_from_headers(&headers);
    let rl = check_gcra(
        &state,
        key_actor("order_create", user.id),
        LIMIT_ORDER_CUSTOMER,
        Some((key_ip("order_create_ip", &ip), LIMIT_ORDER_IP)),
    )
    .await?;

    let obj = raw
        .as_object()
        .ok_or_else(|| AppError::bad_request("INVALID_JSON", "Request body must be a JSON object"))?;

    // Flexible restaurant_id alias
    let rest_str = obj
        .get("restaurant_id")
        .or_else(|| obj.get("restaurantId"))
        .and_then(|v| v.as_str())
        .ok_or_else(|| {
            AppError::validation(
                "restaurant_id is required",
                json!({ "field": "restaurant_id" }),
            )
        })?;
    let restaurant_id = Uuid::parse_str(rest_str).map_err(|_| {
        AppError::validation(
            "restaurant_id must be a valid UUID",
            json!({ "field": "restaurant_id" }),
        )
    })?;

    // Resolve customer_id (prevent customer spoofing another customer)
    let customer_id = if let Some(cid_val) = obj.get("customer_id").or_else(|| obj.get("customerId")) {
        let cid_str = cid_val.as_str().ok_or_else(|| {
            AppError::validation("customer_id must be a UUID string", json!({ "field": "customer_id" }))
        })?;
        let cid = Uuid::parse_str(cid_str).map_err(|_| {
            AppError::validation("customer_id must be a valid UUID", json!({ "field": "customer_id" }))
        })?;
        if user.role == Role::Customer && cid != user.id {
            return Err(AppError::forbidden(
                "CUSTOMER_MISMATCH",
                "Customer cannot place an order on behalf of another customer",
            ));
        }
        cid
    } else {
        user.id
    };

    // Fetch restaurant defaults
    let rest_row = sqlx::query(
        "SELECT id, default_lat, default_lng FROM actors WHERE id = $1 AND role = 'restaurant'",
    )
    .bind(restaurant_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::not_found("RESTAURANT_NOT_FOUND", "Restaurant not found"))?;

    let cust_row = sqlx::query("SELECT default_lat, default_lng FROM actors WHERE id = $1")
        .bind(customer_id)
        .fetch_optional(&state.db)
        .await?;

    let rest_lat: f64 = rest_row
        .get::<Option<f64>, _>("default_lat")
        .unwrap_or(state.config.default_city_lat);
    let rest_lng: f64 = rest_row
        .get::<Option<f64>, _>("default_lng")
        .unwrap_or(state.config.default_city_lng);

    // Pickup coords (aliases -> fallback restaurant stored coords)
    let (pickup_lat, pickup_lng) = obj
        .get("pickup")
        .or_else(|| obj.get("pickup_location"))
        .and_then(extract_point_from_value)
        .or_else(|| {
            match (
                obj.get("pickup_lat").and_then(|v| v.as_f64()),
                obj.get("pickup_lng").or_else(|| obj.get("pickup_lon")).and_then(|v| v.as_f64()),
            ) {
                (Some(la), Some(ln)) => Some((la, ln)),
                _ => None,
            }
        })
        .unwrap_or((rest_lat, rest_lng));

    if !validate_lat_lng(pickup_lat, pickup_lng) {
        return Err(AppError::validation(
            "Invalid pickup latitude/longitude",
            json!({ "lat": pickup_lat, "lng": pickup_lng }),
        ));
    }

    // Dropoff coords (aliases -> fallback customer default coords -> ~1km deterministic offset)
    let default_drop_lat = cust_row
        .as_ref()
        .and_then(|r| r.get::<Option<f64>, _>("default_lat"))
        .unwrap_or(pickup_lat + 0.009);
    let default_drop_lng = cust_row
        .as_ref()
        .and_then(|r| r.get::<Option<f64>, _>("default_lng"))
        .unwrap_or(pickup_lng + 0.009);

    let (dropoff_lat, dropoff_lng) = obj
        .get("delivery_location")
        .or_else(|| obj.get("dropoff_location"))
        .or_else(|| obj.get("dropoff"))
        .or_else(|| obj.get("destination"))
        .or_else(|| obj.get("delivery_address"))
        .or_else(|| obj.get("address"))
        .and_then(extract_point_from_value)
        .or_else(|| {
            let la = obj
                .get("delivery_lat")
                .or_else(|| obj.get("dropoff_lat"))
                .or_else(|| obj.get("lat"))
                .and_then(|v| v.as_f64());
            let ln = obj
                .get("delivery_lng")
                .or_else(|| obj.get("dropoff_lng"))
                .or_else(|| obj.get("lng"))
                .or_else(|| obj.get("lon"))
                .and_then(|v| v.as_f64());
            match (la, ln) {
                (Some(la), Some(ln)) => Some((la, ln)),
                _ => None,
            }
        })
        .unwrap_or((default_drop_lat, default_drop_lng));

    if !validate_lat_lng(dropoff_lat, dropoff_lng) {
        return Err(AppError::validation(
            "Invalid delivery latitude/longitude",
            json!({ "lat": dropoff_lat, "lng": dropoff_lng }),
        ));
    }

    // Items & total — keep caller units untouched so webhook amount == order.total!
    let items_val = obj.get("items").cloned().unwrap_or_else(|| json!([]));
    let mut computed_items_total = 0.0f64;
    let mut items_have_price = false;
    if let Some(arr) = items_val.as_array() {
        for item in arr {
            if let Some(io) = item.as_object() {
                let qty = io
                    .get("quantity")
                    .or_else(|| io.get("qty"))
                    .or_else(|| io.get("count"))
                    .and_then(|v| v.as_f64())
                    .unwrap_or(1.0);
                if qty <= 0.0 || !qty.is_finite() {
                    return Err(AppError::validation(
                        "Item quantity must be greater than zero",
                        json!({ "item": item }),
                    ));
                }
                if let Some(price) = io
                    .get("price")
                    .or_else(|| io.get("unit_price"))
                    .or_else(|| io.get("unitPrice"))
                    .or_else(|| io.get("amount"))
                    .or_else(|| io.get("price_cents"))
                    .and_then(|v| v.as_f64())
                {
                    if price < 0.0 || !price.is_finite() {
                        return Err(AppError::validation(
                            "Item price cannot be negative",
                            json!({ "item": item }),
                        ));
                    }
                    computed_items_total += qty * price;
                    items_have_price = true;
                }
            }
        }
    }

    let explicit_total = obj
        .get("total")
        .or_else(|| obj.get("total_amount"))
        .or_else(|| obj.get("amount"))
        .and_then(|v| v.as_f64());

    let total = match explicit_total {
        Some(t) if t.is_finite() && t > 0.0 => t,
        Some(_) => {
            return Err(AppError::validation(
                "Order total must be a positive number",
                json!({ "field": "total" }),
            ));
        }
        None if items_have_price && computed_items_total > 0.0 => computed_items_total,
        None => {
            return Err(AppError::validation(
                "Order must include either a positive total or priced items",
                json!({ "field": "total" }),
            ));
        }
    };

    let idem_key = extract_idempotency_key(&headers);
    let req_hash = canonical_payload_hash(
        restaurant_id,
        customer_id,
        total,
        &items_val,
        dropoff_lat,
        dropoff_lng,
    );

    let h3_cell = lat_lng_to_h3_i64(pickup_lat, pickup_lng);
    let surge_multiplier = state.cell_multiplier(h3_cell);
    let (_, initial_eta) = single_order_eta_seconds(
        pickup_lat,
        pickup_lng,
        pickup_lat,
        pickup_lng,
        dropoff_lat,
        dropoff_lng,
        false,
        6.94,
        surge_multiplier,
    );

    let mut tx = state.db.begin().await?;

    // Race-safe idempotency claim using INSERT ... ON CONFLICT DO NOTHING
    if let Some(key) = &idem_key {
        let inserted = sqlx::query(
            r#"
            INSERT INTO idempotency_keys (customer_id, idempotency_key, request_hash)
            VALUES ($1, $2, $3)
            ON CONFLICT (customer_id, idempotency_key) DO NOTHING
            "#,
        )
        .bind(customer_id)
        .bind(key)
        .bind(&req_hash)
        .execute(&mut *tx)
        .await?;

        if inserted.rows_affected() == 0 {
            tx.rollback().await?;
            // Wait briefly for in-flight winner to commit response_body (concurrent duplicate race)
            for _ in 0..40 {
                let row = sqlx::query(
                    r#"
                    SELECT request_hash, response_status, response_body
                    FROM idempotency_keys
                    WHERE customer_id = $1 AND idempotency_key = $2
                    "#,
                )
                .bind(customer_id)
                .bind(key)
                .fetch_optional(&state.db)
                .await?;

                if let Some(r) = row {
                    let stored_hash: String = r.get("request_hash");
                    if stored_hash != req_hash {
                        return Err(AppError::conflict(
                            "IDEMPOTENCY_KEY_CONFLICT",
                            "Idempotency-Key was already used with a different order payload",
                            json!({ "idempotency_key": key }),
                        ));
                    }
                    if let Some(body) = r.get::<Option<Value>, _>("response_body") {
                        let status_code = r
                            .get::<Option<i32>, _>("response_status")
                            .and_then(|s| StatusCode::from_u16(s as u16).ok())
                            .unwrap_or(StatusCode::CREATED);
                        let mut resp = (status_code, Json(body)).into_response();
                        resp.headers_mut().insert(
                            "x-idempotent-replay",
                            axum::http::HeaderValue::from_static("true"),
                        );
                        if let Some(rl) = rl {
                            rl.apply_headers(resp.headers_mut());
                        }
                        return Ok(resp);
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
            return Err(AppError::conflict(
                "IDEMPOTENCY_IN_PROGRESS",
                "Another request with this Idempotency-Key is still processing",
                json!({}),
            ));
        }
    }

    let order_id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO orders (
            id, customer_id, restaurant_id, status, dispatch_status, payment_status,
            items, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
            pickup_h3_cell, surge_multiplier, eta_seconds, predicted_initial_eta_seconds
        ) VALUES (
            $1, $2, $3, 'PLACED', 'NONE', 'PENDING',
            $4, $5, $6, $7, $8, $9,
            $10, $11, $12, $12
        )
        RETURNING *
        "#,
    )
    .bind(order_id)
    .bind(customer_id)
    .bind(restaurant_id)
    .bind(&items_val)
    .bind(total)
    .bind(pickup_lat)
    .bind(pickup_lng)
    .bind(dropoff_lat)
    .bind(dropoff_lng)
    .bind(h3_cell)
    .bind(surge_multiplier)
    .bind(initial_eta)
    .fetch_one(&mut *tx)
    .await?;

    let order_resp = row_to_order_response(&row, None);
    let resp_json = serde_json::to_value(&order_resp)
        .map_err(|e| AppError::internal_msg(format!("Serialize order failed: {e}")))?;

    if let Some(key) = &idem_key {
        sqlx::query(
            r#"
            UPDATE idempotency_keys
            SET order_id = $3, response_status = 201, response_body = $4
            WHERE customer_id = $1 AND idempotency_key = $2
            "#,
        )
        .bind(customer_id)
        .bind(key)
        .bind(order_id)
        .bind(&resp_json)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        "INSERT INTO order_events (order_id, event_type, payload) VALUES ($1, 'ORDER_PLACED', $2)",
    )
    .bind(order_id)
    .bind(&resp_json)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    state
        .metrics
        .orders_created
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    state
        .events
        .publish_order_event(
            order_id,
            &json!({
                "type": "status_update",
                "order_id": order_id,
                "status": "PLACED",
                "rider_id": null,
                "eta_seconds": initial_eta,
                "eta_minutes": (initial_eta as f64 / 60.0 * 10.0).round() / 10.0,
                "timestamp": Utc::now().to_rfc3339(),
            }),
        )
        .await;

    let mut resp = (StatusCode::CREATED, Json(order_resp)).into_response();
    if let Some(rl) = rl {
        rl.apply_headers(resp.headers_mut());
    }
    Ok(resp)
}

/// GET /api/orders/:id — Exact Hook #4 (includes top-level id, status, total).
#[utoipa::path(
    get,
    path = "/api/orders/{id}",
    tag = "Orders",
    security(("bearer_auth" = [])),
    params(("id" = Uuid, Path, description = "Order UUID")),
    responses(
        (status = 200, description = "Order details", body = OrderResponse),
        (status = 403, description = "Forbidden", body = crate::error::ErrorEnvelope),
        (status = 404, description = "Order not found", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn get_order(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(order_id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let row = sqlx::query("SELECT * FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_optional(&state.db)
        .await?
        .ok_or_else(|| AppError::not_found("ORDER_NOT_FOUND", "Order not found"))?;

    let customer_id: Uuid = row.get("customer_id");
    let restaurant_id: Uuid = row.get("restaurant_id");
    let rider_id: Option<Uuid> = row.get("rider_id");

    let allowed = match user.role {
        Role::Admin => true,
        Role::Customer => user.id == customer_id,
        Role::Restaurant => user.id == restaurant_id,
        Role::Rider => rider_id == Some(user.id),
    };
    if !allowed {
        return Err(AppError::forbidden(
            "ORDER_ACCESS_DENIED",
            "You do not have access to this order",
        ));
    }

    let rider_loc = match rider_id {
        Some(rid) => fetch_rider_live_location(&state, rid).await,
        None => None,
    };
    Ok((StatusCode::OK, Json(row_to_order_response(&row, rider_loc))))
}

/// POST /api/orders/:id/status — Strict 5-state FSM + payment gate + async Redis Stream enqueue on READY.
#[utoipa::path(
    post,
    path = "/api/orders/{id}/status",
    tag = "Orders",
    security(("bearer_auth" = [])),
    params(("id" = Uuid, Path, description = "Order UUID")),
    request_body = UpdateStatusRequest,
    responses(
        (status = 200, description = "Order status updated", body = OrderResponse),
        (status = 409, description = "Illegal transition or payment required", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn update_order_status(
    State(state): State<Arc<AppState>>,
    user: AuthUser,
    Path(order_id): Path<Uuid>,
    Json(req): Json<UpdateStatusRequest>,
) -> Result<impl IntoResponse, AppError> {
    let rl = check_gcra(
        &state,
        key_actor("order_status", user.id),
        LIMIT_ORDER_STATUS,
        None,
    )
    .await?;

    let target_status = OrderStatus::parse_normalized(&req.status).ok_or_else(|| {
        AppError::validation(
            format!("Unknown order status '{}'", req.status),
            json!({ "allowed": ["PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED"] }),
        )
    })?;

    let mut tx = state.db.begin().await?;
    // Canonical DAG lock order: orders -> dispatch_offers -> riders
    let row = sqlx::query("SELECT * FROM orders WHERE id = $1 FOR UPDATE")
        .bind(order_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| AppError::not_found("ORDER_NOT_FOUND", "Order not found"))?;

    let from_str: String = row.get("status");
    let from_status = OrderStatus::parse_normalized(&from_str)
        .ok_or_else(|| AppError::internal_msg("Corrupt order status in database"))?;
    let customer_id: Uuid = row.get("customer_id");
    let restaurant_id: Uuid = row.get("restaurant_id");
    let rider_id: Option<Uuid> = row.get("rider_id");
    let payment_status: String = row.get("payment_status");
    let restaurant_accepted_at: Option<DateTime<Utc>> = row.get("restaurant_accepted_at");

    let is_owner = match user.role {
        Role::Admin => true,
        Role::Customer => user.id == customer_id,
        Role::Restaurant => user.id == restaurant_id,
        Role::Rider => rider_id == Some(user.id),
    };

    let outcome = validate_transition(TransitionContext {
        from: from_status,
        to: target_status,
        role: user.role,
        payment_succeeded: payment_status == "SUCCEEDED",
        restaurant_already_accepted: restaurant_accepted_at.is_some(),
        has_assigned_rider: rider_id.is_some(),
        is_owner,
    })
    .map_err(|e| match e {
        TransitionError::Forbidden(msg) => AppError::forbidden("FORBIDDEN_TRANSITION", msg),
        TransitionError::PaymentRequired => AppError::conflict(
            "PAYMENT_REQUIRED",
            "Order cannot be accepted before payment succeeds",
            json!({ "payment_status": payment_status }),
        ),
        TransitionError::NoRiderAssigned => AppError::conflict(
            "NO_RIDER_ASSIGNED",
            "Order cannot be marked PICKED_UP before a rider is assigned",
            json!({}),
        ),
        TransitionError::InvalidTransition(msg) => AppError::conflict(
            "INVALID_TRANSITION",
            msg,
            json!({ "from": from_status.as_str(), "to": target_status.as_str() }),
        ),
    })?;

    let mut enqueue_dispatch = false;
    let mut wake_capacity = false;
    let mut cancelled_offer_ids: Vec<Uuid> = Vec::new();
    let mut refresh_rider: Option<Uuid> = None;

    let updated_row = match (outcome, target_status) {
        (TransitionOutcome::IdempotentAcceptAfterPayment, OrderStatus::Accepted) => {
            sqlx::query(
                r#"UPDATE orders SET restaurant_accepted_at = now(), updated_at = now()
                   WHERE id = $1 RETURNING *"#,
            )
            .bind(order_id)
            .fetch_one(&mut *tx)
            .await?
        }
        (TransitionOutcome::Advance, OrderStatus::Accepted) => {
            sqlx::query(
                r#"UPDATE orders
                   SET status = 'ACCEPTED', accepted_at = COALESCE(accepted_at, now()),
                       restaurant_accepted_at = now(), updated_at = now()
                   WHERE id = $1 RETURNING *"#,
            )
            .bind(order_id)
            .fetch_one(&mut *tx)
            .await?
        }
        (TransitionOutcome::Advance, OrderStatus::Ready) => {
            enqueue_dispatch = true;
            sqlx::query(
                r#"UPDATE orders
                   SET status = 'READY', dispatch_status = 'SEARCHING',
                       ready_at = now(), updated_at = now()
                   WHERE id = $1 RETURNING *"#,
            )
            .bind(order_id)
            .fetch_one(&mut *tx)
            .await?
        }
        (TransitionOutcome::Advance, OrderStatus::PickedUp) => {
            sqlx::query(
                r#"UPDATE rider_route_stops
                   SET status = 'COMPLETED', completed_at = now()
                   WHERE order_id = $1 AND stop_type = 'PICKUP' AND status = 'PENDING'"#,
            )
            .bind(order_id)
            .execute(&mut *tx)
            .await?;
            refresh_rider = rider_id;
            sqlx::query(
                r#"UPDATE orders
                   SET status = 'PICKED_UP', picked_up_at = now(), updated_at = now()
                   WHERE id = $1 RETURNING *"#,
            )
            .bind(order_id)
            .fetch_one(&mut *tx)
            .await?
        }
        (TransitionOutcome::Advance, OrderStatus::Delivered) => {
            sqlx::query(
                r#"UPDATE rider_route_stops
                   SET status = 'COMPLETED', completed_at = now()
                   WHERE order_id = $1 AND status = 'PENDING'"#,
            )
            .bind(order_id)
            .execute(&mut *tx)
            .await?;
            if let Some(rid) = rider_id {
                sqlx::query(
                    r#"UPDATE riders
                       SET active_order_count = GREATEST(0, active_order_count - 1), updated_at = now()
                       WHERE id = $1"#,
                )
                .bind(rid)
                .execute(&mut *tx)
                .await?;
                wake_capacity = true;
                refresh_rider = Some(rid);
            }
            let r = sqlx::query(
                r#"UPDATE orders
                   SET status = 'DELIVERED', dispatch_status = 'COMPLETED',
                       delivered_at = now(), eta_seconds = 0, updated_at = now()
                   WHERE id = $1 RETURNING *"#,
            )
            .bind(order_id)
            .fetch_one(&mut *tx)
            .await?;
            // Track closed-loop ETA accuracy metric
            if let (Some(pred), Some(assigned_at)) = (
                r.get::<Option<i32>, _>("predicted_initial_eta_seconds"),
                r.get::<Option<DateTime<Utc>>, _>("assigned_at"),
            ) {
                let actual = (Utc::now() - assigned_at).num_seconds().max(0);
                let err_abs = (actual - pred as i64).unsigned_abs();
                state
                    .metrics
                    .eta_error_abs_sum_secs
                    .fetch_add(err_abs, std::sync::atomic::Ordering::Relaxed);
                state
                    .metrics
                    .eta_error_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            r
        }
        (TransitionOutcome::Advance, OrderStatus::Cancelled) => {
            // Cancel any pending offers and release reserved rider slot
            let pending_rows = sqlx::query(
                r#"UPDATE dispatch_offers
                   SET status = 'CANCELLED', responded_at = now()
                   WHERE order_id = $1 AND status = 'PENDING'
                   RETURNING id, rider_id"#,
            )
            .bind(order_id)
            .fetch_all(&mut *tx)
            .await?;
            for pr in pending_rows {
                let oid: Uuid = pr.get("id");
                let offer_rider: Uuid = pr.get("rider_id");
                cancelled_offer_ids.push(oid);
                sqlx::query(
                    r#"UPDATE riders
                       SET pending_offer_count = GREATEST(0, pending_offer_count - 1), updated_at = now()
                       WHERE id = $1"#,
                )
                .bind(offer_rider)
                .execute(&mut *tx)
                .await?;
                wake_capacity = true;
            }
            if let Some(rid) = rider_id {
                sqlx::query(
                    r#"UPDATE rider_route_stops SET status = 'CANCELLED'
                       WHERE order_id = $1 AND status = 'PENDING'"#,
                )
                .bind(order_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query(
                    r#"UPDATE riders
                       SET active_order_count = GREATEST(0, active_order_count - 1), updated_at = now()
                       WHERE id = $1"#,
                )
                .bind(rid)
                .execute(&mut *tx)
                .await?;
                wake_capacity = true;
                refresh_rider = Some(rid);
            }
            sqlx::query(
                r#"UPDATE orders
                   SET status = 'CANCELLED', dispatch_status = 'CANCELLED',
                       cancellation_reason = $2, cancelled_at = now(), updated_at = now()
                   WHERE id = $1 RETURNING *"#,
            )
            .bind(order_id)
            .bind(&req.reason)
            .fetch_one(&mut *tx)
            .await?
        }
        _ => unreachable!(),
    };

    sqlx::query(
        "INSERT INTO order_events (order_id, event_type, payload) VALUES ($1, $2, $3)",
    )
    .bind(order_id)
    .bind(format!("ORDER_{}", target_status.as_str()))
    .bind(json!({ "from": from_status.as_str(), "to": target_status.as_str(), "by_role": user.role.as_str() }))
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    // Post-commit async side effects (NEVER dispatch inside HTTP handler!)
    for offer_id in cancelled_offer_ids {
        let _ = cancel_offer_timeout(&state.redis, offer_id).await;
    }
    if target_status == OrderStatus::Cancelled {
        let _ = remove_waiting_order(&state.redis, order_id).await;
    }
    if target_status == OrderStatus::Delivered {
        state
            .metrics
            .orders_delivered
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
    if let Some(rid) = refresh_rider {
        let _ = refresh_rider_route_cache(&state, rid).await;
    }
    if enqueue_dispatch {
        if let Err(e) = enqueue_dispatch_job(&state.redis, order_id, "ORDER_READY").await {
            tracing::error!(order_id = %order_id, error = %e, "Failed to enqueue dispatch job (PG reconciler will recover)");
        }
    }
    if wake_capacity {
        state.capacity_notify.notify_waiters();
    }

    let rider_loc = match rider_id {
        Some(rid) => fetch_rider_live_location(&state, rid).await,
        None => None,
    };
    let order_resp = row_to_order_response(&updated_row, rider_loc.clone());

    let eta = order_resp.eta_seconds;
    state
        .events
        .publish_order_event(
            order_id,
            &json!({
                "type": "status_update",
                "order_id": order_id,
                "status": order_resp.status,
                "rider_id": order_resp.rider_id,
                "rider_location": rider_loc,
                "lat": rider_loc.as_ref().map(|p| p.lat),
                "lng": rider_loc.as_ref().map(|p| p.lng),
                "eta_seconds": eta,
                "eta_minutes": eta.map(|s| (s as f64 / 60.0 * 10.0).round() / 10.0),
                "eta": eta,
                "timestamp": Utc::now().to_rfc3339(),
            }),
        )
        .await;

    let mut resp = (StatusCode::OK, Json(order_resp)).into_response();
    if let Some(rl) = rl {
        rl.apply_headers(resp.headers_mut());
    }
    Ok(resp)
}
