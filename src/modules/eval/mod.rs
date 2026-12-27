use std::sync::Arc;

use axum::{extract::State, http::StatusCode, response::IntoResponse, Json};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use uuid::Uuid;

use crate::{
    domain::{
        geo_eta::validate_lat_lng,
        order_fsm::Role,
        surge::lat_lng_to_h3_i64,
        webhook_crypto::compute_signature_hex,
    },
    error::AppError,
    infra::{
        dispatch_queue::{
            enqueue_dispatch_job, key_rider_alive, key_rider_live, KEY_RIDERS_GEO,
            KEY_RIDERS_HEARTBEATS,
        },
        redis_scripts::rider_ping_script,
    },
    middleware::auth::mint_jwt,
    state::AppState,
};

#[derive(Debug, Deserialize, ToSchema)]
pub struct NearCoords {
    #[serde(alias = "latitude")]
    pub lat: f64,
    #[serde(alias = "lon", alias = "longitude")]
    pub lng: f64,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct EvalActorsRequest {
    #[serde(default)]
    pub riders: usize,
    #[serde(default)]
    pub restaurants: usize,
    #[serde(default)]
    pub customers: usize,
    pub near: Option<NearCoords>,
    #[serde(alias = "riderCapacity", alias = "capacity")]
    pub rider_capacity: Option<i32>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EvalRiderActor {
    pub id: Uuid,
    pub token: String,
    pub capacity: i32,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EvalBasicActor {
    pub id: Uuid,
    pub token: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct EvalActorsResponse {
    pub riders: Vec<EvalRiderActor>,
    pub restaurants: Vec<EvalBasicActor>,
    pub customers: Vec<EvalBasicActor>,
}

fn jitter_coords(base_lat: f64, base_lng: f64, min_m: f64, max_m: f64, idx: usize) -> (f64, f64) {
    let angle = (idx as f64 * 2.399_963_2) + (rand::random::<f64>() * 0.4);
    let dist_m = min_m + rand::random::<f64>() * (max_m - min_m).max(0.0);
    let dlat = (dist_m * angle.sin()) / 111_320.0;
    let dlng = (dist_m * angle.cos()) / (111_320.0 * base_lat.to_radians().cos().max(0.1));
    (base_lat + dlat, base_lng + dlng)
}

/// Exact Test Hook #1: POST /api/eval/actors
/// Fast bulk-seeding (no bcrypt!), seeds riders ONLINE in Redis GEO with fresh 60s TTL.
#[utoipa::path(
    post,
    path = "/api/eval/actors",
    tag = "Eval",
    request_body = EvalActorsRequest,
    responses(
        (status = 200, description = "Actors seeded and tokens minted", body = EvalActorsResponse),
        (status = 404, description = "Eval hooks disabled", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn create_eval_actors(
    State(state): State<Arc<AppState>>,
    Json(req): Json<EvalActorsRequest>,
) -> Result<impl IntoResponse, AppError> {
    if !state.config.enable_eval_hooks {
        return Err(AppError::not_found(
            "EVAL_HOOKS_DISABLED",
            "Eval actor seeding endpoint is disabled",
        ));
    }

    let max_per_kind = 2000usize;
    if req.riders > max_per_kind || req.restaurants > max_per_kind || req.customers > max_per_kind {
        return Err(AppError::validation(
            "Actor count exceeds maximum limit of 2000 per kind",
            serde_json::json!({ "max": max_per_kind }),
        ));
    }

    let near_lat = req
        .near
        .as_ref()
        .map(|n| n.lat)
        .unwrap_or(state.config.default_city_lat);
    let near_lng = req
        .near
        .as_ref()
        .map(|n| n.lng)
        .unwrap_or(state.config.default_city_lng);
    if !validate_lat_lng(near_lat, near_lng) {
        return Err(AppError::validation(
            "Invalid near coordinates",
            serde_json::json!({ "lat": near_lat, "lng": near_lng }),
        ));
    }
    let rider_capacity = req.rider_capacity.unwrap_or(2).max(1);

    let mut actor_ids = Vec::with_capacity(req.riders + req.restaurants + req.customers);
    let mut actor_roles = Vec::with_capacity(actor_ids.capacity());
    let mut actor_names = Vec::with_capacity(actor_ids.capacity());
    let mut actor_lats = Vec::with_capacity(actor_ids.capacity());
    let mut actor_lngs = Vec::with_capacity(actor_ids.capacity());

    let mut rider_ids = Vec::with_capacity(req.riders);
    let mut rider_names = Vec::with_capacity(req.riders);
    let mut rider_lats = Vec::with_capacity(req.riders);
    let mut rider_lngs = Vec::with_capacity(req.riders);
    let mut riders_out = Vec::with_capacity(req.riders);

    for i in 0..req.riders {
        let id = Uuid::now_v7();
        let name = format!("eval-rider-{}", i + 1);
        let (lat, lng) = jitter_coords(near_lat, near_lng, 300.0, 800.0, i);
        actor_ids.push(id);
        actor_roles.push("rider".to_string());
        actor_names.push(name.clone());
        actor_lats.push(lat);
        actor_lngs.push(lng);

        rider_ids.push(id);
        rider_names.push(name);
        rider_lats.push(lat);
        rider_lngs.push(lng);

        let token = mint_jwt(
            &state.config.jwt_secret,
            id,
            Role::Rider,
            state.config.jwt_ttl_seconds,
        )?;
        riders_out.push(EvalRiderActor {
            id,
            token,
            capacity: rider_capacity,
        });
    }

    let mut restaurants_out = Vec::with_capacity(req.restaurants);
    for i in 0..req.restaurants {
        let id = Uuid::now_v7();
        let name = format!("eval-restaurant-{}", i + 1);
        let (lat, lng) = jitter_coords(near_lat, near_lng, 10.0, 50.0, i + 100);
        actor_ids.push(id);
        actor_roles.push("restaurant".to_string());
        actor_names.push(name);
        actor_lats.push(lat);
        actor_lngs.push(lng);

        let token = mint_jwt(
            &state.config.jwt_secret,
            id,
            Role::Restaurant,
            state.config.jwt_ttl_seconds,
        )?;
        restaurants_out.push(EvalBasicActor { id, token });
    }

    let mut customers_out = Vec::with_capacity(req.customers);
    for i in 0..req.customers {
        let id = Uuid::now_v7();
        let name = format!("eval-customer-{}", i + 1);
        let (lat, lng) = jitter_coords(near_lat, near_lng, 800.0, 1500.0, i + 200);
        actor_ids.push(id);
        actor_roles.push("customer".to_string());
        actor_names.push(name);
        actor_lats.push(lat);
        actor_lngs.push(lng);

        let token = mint_jwt(
            &state.config.jwt_secret,
            id,
            Role::Customer,
            state.config.jwt_ttl_seconds,
        )?;
        customers_out.push(EvalBasicActor { id, token });
    }

    // Single bulk SQL transaction (<50ms for hundreds of actors)
    let mut tx = state.db.begin().await?;
    if !actor_ids.is_empty() {
        sqlx::query(
            r#"
            INSERT INTO actors (id, role, name, default_lat, default_lng)
            SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::float8[], $5::float8[])
            "#,
        )
        .bind(&actor_ids)
        .bind(&actor_roles)
        .bind(&actor_names)
        .bind(&actor_lats)
        .bind(&actor_lngs)
        .execute(&mut *tx)
        .await?;
    }

    if !rider_ids.is_empty() {
        let caps = vec![rider_capacity; rider_ids.len()];
        sqlx::query(
            r#"
            INSERT INTO riders (id, name, capacity, active_order_count, pending_offer_count, is_online, last_lat, last_lng, last_seen_at)
            SELECT id, name, cap, 0, 0, true, lat, lng, now()
            FROM UNNEST($1::uuid[], $2::text[], $3::int[], $4::float8[], $5::float8[])
                AS t(id, name, cap, lat, lng)
            "#,
        )
        .bind(&rider_ids)
        .bind(&rider_names)
        .bind(&caps)
        .bind(&rider_lats)
        .bind(&rider_lngs)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;

    // Seed all riders online in Redis GEO with fresh 60s TTL
    if !rider_ids.is_empty() {
        let mut conn = state.redis.conn();
        let now_ms = Utc::now().timestamp_millis();
        let ttl = state.config.rider_offline_seconds;
        let script = rider_ping_script();
        for i in 0..rider_ids.len() {
            let rid = rider_ids[i];
            let lat = rider_lats[i];
            let lng = rider_lngs[i];
            let h3_cell = lat_lng_to_h3_i64(lat, lng);
            let _: Result<i32, _> = script
                .key(KEY_RIDERS_GEO)
                .key(key_rider_alive(rid))
                .key(KEY_RIDERS_HEARTBEATS)
                .key(key_rider_live(rid))
                .arg(rid.to_string())
                .arg(lng)
                .arg(lat)
                .arg(now_ms)
                .arg(ttl)
                .arg(6.94_f64)
                .arg(h3_cell)
                .invoke_async(&mut conn)
                .await;
            state.online_riders_live.insert(rid, now_ms);
        }
        state.capacity_notify.notify_waiters();
    }

    Ok((
        StatusCode::OK,
        Json(EvalActorsResponse {
            riders: riders_out,
            restaurants: restaurants_out,
            customers: customers_out,
        }),
    ))
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DemoBurstResponse {
    pub spawned_riders: usize,
    pub spawned_orders: usize,
    pub sample_order_id: Option<Uuid>,
    pub message: String,
}

/// One-click demo burst powering the embedded Dispatch Radar UI at GET /.
#[utoipa::path(
    post,
    path = "/api/eval/demo-burst",
    tag = "Eval",
    responses(
        (status = 200, description = "Live demo burst launched", body = DemoBurstResponse),
        (status = 404, description = "Eval hooks disabled", body = crate::error::ErrorEnvelope)
    )
)]
#[axum::debug_handler]
pub async fn trigger_demo_burst(
    State(state): State<Arc<AppState>>,
) -> Result<impl IntoResponse, AppError> {
    if !state.config.enable_eval_hooks {
        return Err(AppError::not_found(
            "EVAL_HOOKS_DISABLED",
            "Demo burst is disabled when ENABLE_EVAL_HOOKS=false",
        ));
    }

    let base_lat = state.config.default_city_lat;
    let base_lng = state.config.default_city_lng;
    let num_riders = 16usize;
    let num_orders = 24usize;
    let num_rests = 4usize;

    let mut actor_ids = Vec::new();
    let mut actor_roles = Vec::new();
    let mut actor_names = Vec::new();
    let mut actor_lats = Vec::new();
    let mut actor_lngs = Vec::new();

    let mut rest_coords = Vec::new();
    for i in 0..num_rests {
        let id = Uuid::now_v7();
        let (lat, lng) = jitter_coords(base_lat, base_lng, 150.0, 900.0, i * 7);
        actor_ids.push(id);
        actor_roles.push("restaurant".to_string());
        actor_names.push(format!("demo-kitchen-{}", i + 1));
        actor_lats.push(lat);
        actor_lngs.push(lng);
        rest_coords.push((id, lat, lng));
    }

    let mut cust_ids = Vec::new();
    for i in 0..num_orders {
        let id = Uuid::now_v7();
        let (lat, lng) = jitter_coords(base_lat, base_lng, 600.0, 2200.0, i * 3 + 50);
        actor_ids.push(id);
        actor_roles.push("customer".to_string());
        actor_names.push(format!("demo-customer-{}", i + 1));
        actor_lats.push(lat);
        actor_lngs.push(lng);
        cust_ids.push((id, lat, lng));
    }

    let mut rider_ids = Vec::new();
    let mut rider_names = Vec::new();
    let mut rider_lats = Vec::new();
    let mut rider_lngs = Vec::new();
    for i in 0..num_riders {
        let id = Uuid::now_v7();
        let (lat, lng) = jitter_coords(base_lat, base_lng, 200.0, 1800.0, i * 5 + 10);
        actor_ids.push(id);
        actor_roles.push("rider".to_string());
        actor_names.push(format!("demo-rider-{}", i + 1));
        actor_lats.push(lat);
        actor_lngs.push(lng);
        rider_ids.push(id);
        rider_names.push(format!("demo-rider-{}", i + 1));
        rider_lats.push(lat);
        rider_lngs.push(lng);
    }

    let mut tx = state.db.begin().await?;
    sqlx::query(
        r#"INSERT INTO actors (id, role, name, default_lat, default_lng)
           SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::float8[], $5::float8[])"#,
    )
    .bind(&actor_ids)
    .bind(&actor_roles)
    .bind(&actor_names)
    .bind(&actor_lats)
    .bind(&actor_lngs)
    .execute(&mut *tx)
    .await?;

    let caps = vec![2i32; rider_ids.len()];
    sqlx::query(
        r#"INSERT INTO riders (id, name, capacity, active_order_count, pending_offer_count, is_online, last_lat, last_lng, last_seen_at)
           SELECT id, name, cap, 0, 0, true, lat, lng, now()
           FROM UNNEST($1::uuid[], $2::text[], $3::int[], $4::float8[], $5::float8[])
           AS t(id, name, cap, lat, lng)"#,
    )
    .bind(&rider_ids)
    .bind(&rider_names)
    .bind(&caps)
    .bind(&rider_lats)
    .bind(&rider_lngs)
    .execute(&mut *tx)
    .await?;

    let mut sample_order_id = None;
    let mut created_order_ids = Vec::with_capacity(num_orders);
    for (i, (cid, dlat, dlng)) in cust_ids.iter().enumerate() {
        // Cluster first 12 orders on restaurant 0 to trigger H3 surge & batching live!
        let rest_idx = if i < 12 { 0 } else { i % num_rests };
        let (rid, plat, plng) = rest_coords[rest_idx];
        let oid = Uuid::now_v7();
        if sample_order_id.is_none() {
            sample_order_id = Some(oid);
        }
        let h3_cell = lat_lng_to_h3_i64(plat, plng);
        let surge_m = state.cell_multiplier(h3_cell);
        sqlx::query(
            r#"INSERT INTO orders (
                id, customer_id, restaurant_id, status, dispatch_status, payment_status,
                items, total, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
                pickup_h3_cell, surge_multiplier, paid_at, accepted_at, ready_at
            ) VALUES (
                $1, $2, $3, 'READY', 'SEARCHING', 'SUCCEEDED',
                '[{"name":"Tomato Margherita","quantity":1,"price":299}]'::jsonb, 299.0,
                $4, $5, $6, $7, $8, $9, now(), now(), now()
            )"#,
        )
        .bind(oid)
        .bind(cid)
        .bind(rid)
        .bind(plat)
        .bind(plng)
        .bind(dlat)
        .bind(dlng)
        .bind(h3_cell)
        .bind(surge_m)
        .execute(&mut *tx)
        .await?;
        created_order_ids.push((oid, plat, plng, *dlat, *dlng));
    }
    tx.commit().await?;

    // Push riders online in Redis GEO
    let mut conn = state.redis.conn();
    let now_ms = Utc::now().timestamp_millis();
    let script = rider_ping_script();
    for i in 0..rider_ids.len() {
        let rid = rider_ids[i];
        let h3_cell = lat_lng_to_h3_i64(rider_lats[i], rider_lngs[i]);
        let _: Result<i32, _> = script
            .key(KEY_RIDERS_GEO)
            .key(key_rider_alive(rid))
            .key(KEY_RIDERS_HEARTBEATS)
            .key(key_rider_live(rid))
            .arg(rid.to_string())
            .arg(rider_lngs[i])
            .arg(rider_lats[i])
            .arg(now_ms)
            .arg(state.config.rider_offline_seconds)
            .arg(6.94_f64)
            .arg(h3_cell)
            .invoke_async(&mut conn)
            .await;
    }

    // Enqueue all orders to async Redis Streams dispatch queue
    for (oid, _, _, _, _) in &created_order_ids {
        let _ = enqueue_dispatch_job(&state.redis, *oid, "DEMO_BURST").await;
    }
    let _ = compute_signature_hex(&state.config.payment_webhook_secret, now_ms / 1000, b"{}");
    state.capacity_notify.notify_waiters();
    state
        .events
        .publish_ops_event(&serde_json::json!({
            "type": "demo_burst",
            "riders": num_riders,
            "orders": num_orders,
            "timestamp": Utc::now().to_rfc3339()
        }))
        .await;

    Ok((
        StatusCode::OK,
        Json(DemoBurstResponse {
            spawned_riders: num_riders,
            spawned_orders: num_orders,
            sample_order_id,
            message: "Demo burst queued into Redis Streams dispatch workers".to_string(),
        }),
    ))
}
