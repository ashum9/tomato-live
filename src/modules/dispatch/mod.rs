use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use redis::streams::{StreamReadOptions, StreamReadReply};
use redis::AsyncCommands;
use serde_json::{json, Value};
use sqlx::Row;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    domain::{
        batching::{evaluate_two_order_batch, ActiveOrderGeo, NewOrderGeo},
        geo_eta::{single_order_eta_seconds, RouteStop},
        surge::{
            compute_surge_snapshot, drain_penalty_secs, effective_search_radius_km,
            lat_lng_to_h3_i64, order_dispatch_priority, rider_effective_supply,
        },
    },
    infra::{
        dispatch_queue::{
            add_waiting_order, enqueue_dispatch_job, key_dispatch_lock, key_rider_alive,
            register_offer_timeout, remove_waiting_order, schedule_delayed_retry, DISPATCH_GROUP,
            KEY_DISPATCH_STREAM, KEY_OFFER_TIMEOUTS, KEY_RETRY_DELAYED, KEY_RIDERS_GEO,
            KEY_RIDERS_HEARTBEATS, KEY_SURGE_CELLS, KEY_WAITING_PRIORITY,
        },
        redis_scripts::pop_expired_zset_script,
    },
    state::AppState,
};

struct CandidateScore {
    rider_id: Uuid,
    rider_lat: f64,
    rider_lng: f64,
    score: f64,
    is_batched: bool,
    detour_secs: i32,
    detour_meters: i32,
    proposed_route: Option<Vec<RouteStop>>,
    breakdown: Value,
}

/// Dedicated Redis Streams worker task (NEVER shares ConnectionManager with blocking XREADGROUP!).
pub async fn run_dispatch_worker(
    worker_idx: usize,
    state: Arc<AppState>,
    shutdown: CancellationToken,
) {
    let consumer_name = format!("worker-{worker_idx}");
    loop {
        if shutdown.is_cancelled() {
            break;
        }
        let mut conn = match state.redis.dedicated_blocking_conn().await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(worker = worker_idx, error = %e, "Worker Redis connect failed, retrying");
                tokio::select! {
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                }
            }
        };

        tracing::info!(consumer = %consumer_name, "Dispatch worker started");
        let opts = StreamReadOptions::default()
            .group(DISPATCH_GROUP, &consumer_name)
            .count(16)
            .block(55_000);

        let mut err_backoff_secs = 2u64;
        loop {
            state.metrics.worker_heartbeat_epoch_ms.store(
                Utc::now().timestamp_millis() as u64,
                std::sync::atomic::Ordering::Relaxed,
            );

            let read_fut = conn.xread_options::<_, _, StreamReadReply>(
                &[KEY_DISPATCH_STREAM],
                &[">"],
                &opts,
            );

            let reply = tokio::select! {
                _ = shutdown.cancelled() => return,
                res = read_fut => match res {
                    Ok(r) => {
                        err_backoff_secs = 2;
                        r
                    }
                    Err(e) => {
                        tracing::warn!(consumer = %consumer_name, backoff_secs = err_backoff_secs, error = %e, "XREADGROUP error, backing off");
                        tokio::select! {
                            _ = shutdown.cancelled() => return,
                            _ = tokio::time::sleep(Duration::from_secs(err_backoff_secs)) => {}
                        }
                        err_backoff_secs = (err_backoff_secs * 2).min(30);
                        break;
                    }
                }
            };

            for stream_key in reply.keys {
                for entry in stream_key.ids {
                    let msg_id = entry.id.clone();
                    let order_id_str = entry.map.get("order_id").and_then(redis_value_to_string);
                    let reason = entry
                        .map
                        .get("reason")
                        .and_then(redis_value_to_string)
                        .unwrap_or_else(|| "STREAM".to_string());

                    if let Some(oid_s) = order_id_str {
                        if let Ok(order_id) = Uuid::parse_str(&oid_s) {
                            if let Err(e) = dispatch_single_order(&state, order_id, &reason).await {
                                tracing::error!(order_id = %order_id, error = %e, "Dispatch worker error");
                            }
                        }
                    }

                    let mut ack_conn = state.redis.conn();
                    let _: Result<i64, _> = ack_conn
                        .xack(KEY_DISPATCH_STREAM, DISPATCH_GROUP, &[&msg_id])
                        .await;
                }
            }
        }
    }
}

fn redis_value_to_string(v: &redis::Value) -> Option<String> {
    match v {
        redis::Value::BulkString(b) => String::from_utf8(b.clone()).ok(),
        redis::Value::SimpleString(s) => Some(s.clone()),
        _ => None,
    }
}

/// Core async dispatch algorithm with:
/// - Per-order Redis dedup lock
/// - Surge-expanded progressive GEOSEARCH (filtering live 60s TTL riders)
/// - Non-repeating exclusion rounds
/// - Unified idle + 2-order route-batching permutation scoring
/// - Canonical DAG lock order (orders -> dispatch_offers -> riders)
/// - Full explainable Dispatch X-Ray audit log
pub async fn dispatch_single_order(
    state: &Arc<AppState>,
    order_id: Uuid,
    trigger_reason: &str,
) -> Result<(), anyhow::Error> {
    let started = Instant::now();

    // Short per-order dedup lock to prevent duplicate concurrent evaluation of the same order
    let mut rconn = state.redis.conn();
    let lock_key = key_dispatch_lock(order_id);
    let acquired: Result<Option<String>, _> = redis::cmd("SET")
        .arg(&lock_key)
        .arg("1")
        .arg("NX")
        .arg("PX")
        .arg(4000)
        .query_async(&mut rconn)
        .await;
    if !matches!(acquired, Ok(Some(_))) {
        return Ok(());
    }

    let result = dispatch_single_order_locked(state, order_id, trigger_reason, started).await;
    let _: Result<(), _> = redis::cmd("DEL").arg(&lock_key).query_async(&mut rconn).await;
    result
}

async fn dispatch_single_order_locked(
    state: &Arc<AppState>,
    order_id: Uuid,
    trigger_reason: &str,
    started: Instant,
) -> Result<(), anyhow::Error> {
    // 1. Snapshot order eligibility outside TX
    let order_opt = sqlx::query(
        r#"
        SELECT id, status, rider_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
               pickup_h3_cell, surge_multiplier, dispatch_round, dispatch_attempts, ready_at
        FROM orders WHERE id = $1
        "#,
    )
    .bind(order_id)
    .fetch_optional(&state.db)
    .await?;

    let Some(order_row) = order_opt else {
        return Ok(());
    };
    let status: String = order_row.get("status");
    let assigned_rider: Option<Uuid> = order_row.get("rider_id");
    if status != "READY" || assigned_rider.is_some() {
        let _ = remove_waiting_order(&state.redis, order_id).await;
        return Ok(());
    }

    // Check if order already has a live PENDING offer
    let existing_pending: Option<(Uuid,)> = sqlx::query_as(
        "SELECT id FROM dispatch_offers WHERE order_id = $1 AND status = 'PENDING' AND expires_at > now() LIMIT 1",
    )
    .bind(order_id)
    .fetch_optional(&state.db)
    .await?;
    if existing_pending.is_some() {
        return Ok(());
    }

    let pickup_lat: f64 = order_row.get("pickup_lat");
    let pickup_lng: f64 = order_row.get("pickup_lng");
    let dropoff_lat: f64 = order_row.get("dropoff_lat");
    let dropoff_lng: f64 = order_row.get("dropoff_lng");
    let h3_cell: i64 = order_row.get("pickup_h3_cell");
    let mut dispatch_round: i32 = order_row.get("dispatch_round");
    let dispatch_attempts: i32 = order_row.get("dispatch_attempts");
    let ready_at: Option<chrono::DateTime<Utc>> = order_row.get("ready_at");
    let wait_secs = ready_at
        .map(|t| (Utc::now() - t).num_seconds().max(0) as f64)
        .unwrap_or(0.0);

    let surge_mult = state
        .cell_multiplier(h3_cell)
        .max(order_row.get::<f64, _>("surge_multiplier"));

    // Fetch riders already excluded in this round (declined or timed out)
    let excluded_rows: Vec<(Uuid,)> = sqlx::query_as(
        r#"
        SELECT DISTINCT rider_id FROM dispatch_offers
        WHERE order_id = $1 AND round_number = $2 AND status IN ('DECLINED', 'TIMED_OUT')
        "#,
    )
    .bind(order_id)
    .bind(dispatch_round)
    .fetch_all(&state.db)
    .await?;
    let excluded: HashSet<Uuid> = excluded_rows.into_iter().map(|(id,)| id).collect();

    // 2. Surge-expanded progressive GEOSEARCH
    let mut disqualified: Vec<Value> = Vec::new();
    let mut scored_candidates: Vec<CandidateScore> = Vec::new();
    let mut final_radius_km = *state.config.dispatch_radii_km.last().unwrap_or(&25.0);
    let mut saw_any_online = false;
    let mut saw_excluded_eligible = false;
    let mut saw_at_capacity = false;

    let mut rconn = state.redis.conn();

    for base_r in &state.config.dispatch_radii_km {
        let r_eff = effective_search_radius_km(*base_r, surge_mult);
        final_radius_km = r_eff;

        let geo_res: Result<Vec<(String, f64, (f64, f64))>, _> = redis::cmd("GEOSEARCH")
            .arg(KEY_RIDERS_GEO)
            .arg("FROMLONLAT")
            .arg(pickup_lng)
            .arg(pickup_lat)
            .arg("BYRADIUS")
            .arg(r_eff)
            .arg("km")
            .arg("ASC")
            .arg("WITHDIST")
            .arg("WITHCOORD")
            .arg("COUNT")
            .arg(100)
            .query_async(&mut rconn)
            .await;

        let entries = geo_res.unwrap_or_default();
        if entries.is_empty() {
            continue;
        }

        // Pipeline EXISTS checks for 60s liveness TTL
        let mut parsed_entries: Vec<(Uuid, f64, f64, f64)> = Vec::with_capacity(entries.len());
        let mut pipe = redis::pipe();
        for (id_s, dist_km, (lng, lat)) in entries {
            if let Ok(rid) = Uuid::parse_str(&id_s) {
                pipe.cmd("EXISTS").arg(key_rider_alive(rid));
                parsed_entries.push((rid, dist_km, lat, lng));
            }
        }
        let alive_flags: Vec<i32> = pipe.query_async(&mut rconn).await.unwrap_or_default();

        let mut live_ids: Vec<Uuid> = Vec::new();
        let mut pos_map: HashMap<Uuid, (f64, f64)> = HashMap::new();
        for (idx, (rid, _dist_km, lat, lng)) in parsed_entries.into_iter().enumerate() {
            let alive = alive_flags.get(idx).copied().unwrap_or(0) == 1;
            if !alive {
                // Lazy prune expired rider from GEO set
                let _: Result<i64, _> = redis::cmd("ZREM")
                    .arg(KEY_RIDERS_GEO)
                    .arg(rid.to_string())
                    .query_async(&mut rconn)
                    .await;
                disqualified.push(json!({ "rider_id": rid, "reason": "OFFLINE_STALE" }));
                continue;
            }
            saw_any_online = true;
            pos_map.insert(rid, (lat, lng));
            live_ids.push(rid);
        }

        if live_ids.is_empty() {
            continue;
        }

        // Fetch DB rider state for live candidates in ONE query
        let rider_rows = sqlx::query(
            r#"
            SELECT id, capacity, active_order_count, pending_offer_count, ema_speed_mps
            FROM riders WHERE id = ANY($1)
            "#,
        )
        .bind(&live_ids)
        .fetch_all(&state.db)
        .await?;

        // Fetch active orders for batch-eligible riders in ONE query
        let batch_candidate_ids: Vec<Uuid> = rider_rows
            .iter()
            .filter(|r| {
                let cap: i32 = r.get("capacity");
                let act: i32 = r.get("active_order_count");
                let pend: i32 = r.get("pending_offer_count");
                state.config.batching_enabled && act == 1 && cap >= 2 && pend == 0
            })
            .map(|r| r.get("id"))
            .collect();

        let mut active_order_map: HashMap<Uuid, ActiveOrderGeo> = HashMap::new();
        if !batch_candidate_ids.is_empty() {
            let active_rows = sqlx::query(
                r#"
                SELECT id, rider_id, status, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng
                FROM orders
                WHERE rider_id = ANY($1) AND status IN ('READY', 'PICKED_UP')
                "#,
            )
            .bind(&batch_candidate_ids)
            .fetch_all(&state.db)
            .await?;
            for ar in active_rows {
                if let Some(rid) = ar.get::<Option<Uuid>, _>("rider_id") {
                    active_order_map.entry(rid).or_insert(ActiveOrderGeo {
                        order_id: ar.get("id"),
                        already_picked_up: ar.get::<String, _>("status") == "PICKED_UP",
                        pickup_lat: ar.get("pickup_lat"),
                        pickup_lng: ar.get("pickup_lng"),
                        dropoff_lat: ar.get("dropoff_lat"),
                        dropoff_lng: ar.get("dropoff_lng"),
                    });
                }
            }
        }

        let new_order_geo = NewOrderGeo {
            order_id,
            pickup_lat,
            pickup_lng,
            dropoff_lat,
            dropoff_lng,
        };

        for rr in rider_rows {
            let rid: Uuid = rr.get("id");
            let cap: i32 = rr.get("capacity");
            let act: i32 = rr.get("active_order_count");
            let pend: i32 = rr.get("pending_offer_count");
            let ema_speed: f64 = rr.get("ema_speed_mps");
            let Some(&(rlat, rlng)) = pos_map.get(&rid) else {
                continue;
            };

            if pend > 0 {
                saw_at_capacity = true;
                disqualified.push(json!({ "rider_id": rid, "reason": "PENDING_OFFER_ACTIVE" }));
                continue;
            }
            if act >= cap {
                saw_at_capacity = true;
                disqualified.push(json!({ "rider_id": rid, "reason": "AT_CAPACITY" }));
                continue;
            }
            if excluded.contains(&rid) {
                saw_excluded_eligible = true;
                disqualified.push(json!({ "rider_id": rid, "reason": "EXCLUDED_PREV_TIMEOUT" }));
                continue;
            }

            let rider_cell = lat_lng_to_h3_i64(rlat, rlng);
            let rider_surge = state.cell_multiplier(rider_cell);
            let drain_pen = drain_penalty_secs(rider_surge, surge_mult);

            if act == 0 {
                let (pickup_eta, _) = single_order_eta_seconds(
                    rlat, rlng, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, false, ema_speed,
                    surge_mult,
                );
                let eta_p = pickup_eta.unwrap_or(60) as f64;
                let total_score = eta_p + drain_pen;
                scored_candidates.push(CandidateScore {
                    rider_id: rid,
                    rider_lat: rlat,
                    rider_lng: rlng,
                    score: total_score,
                    is_batched: false,
                    detour_secs: 0,
                    detour_meters: 0,
                    proposed_route: None,
                    breakdown: json!({
                        "mode": "SINGLE",
                        "pickup_eta_secs": eta_p.round(),
                        "drain_penalty_secs": drain_pen.round(),
                        "rider_zone_surge": rider_surge,
                        "order_zone_surge": surge_mult,
                    }),
                });
            } else if state.config.batching_enabled && act == 1 && cap >= 2 {
                if let Some(o1) = active_order_map.get(&rid) {
                    match evaluate_two_order_batch(
                        rlat,
                        rlng,
                        ema_speed,
                        surge_mult,
                        o1,
                        &new_order_geo,
                    ) {
                        Ok(eval) => {
                            let total_score = eval.cost_score + drain_pen;
                            scored_candidates.push(CandidateScore {
                                rider_id: rid,
                                rider_lat: rlat,
                                rider_lng: rlng,
                                score: total_score,
                                is_batched: true,
                                detour_secs: eval.detour_o1_secs,
                                detour_meters: eval.detour_meters,
                                proposed_route: Some(eval.proposed_route),
                                breakdown: json!({
                                    "mode": "BATCH_ADDON",
                                    "batch_with_order_id": o1.order_id,
                                    "batch_cost_score": (eval.cost_score * 10.0).round() / 10.0,
                                    "detour_o1_secs": eval.detour_o1_secs,
                                    "meters_saved": eval.meters_saved,
                                    "drain_penalty_secs": drain_pen.round(),
                                    "order_zone_surge": surge_mult,
                                }),
                            });
                        }
                        Err(reason) => {
                            disqualified.push(json!({ "rider_id": rid, "reason": reason.as_str() }));
                        }
                    }
                }
            }
        }

        if !scored_candidates.is_empty() {
            break;
        }
    }

    scored_candidates.sort_by(|a, b| a.score.total_cmp(&b.score));
    let latency_us = started.elapsed().as_micros() as i64;
    let truncated_dq: Value = serde_json::to_value(disqualified.into_iter().take(20).collect::<Vec<_>>())
        .unwrap_or_else(|_| json!([]));

    // 3. Handle no eligible candidates right now (exhaustion round / saturation backpressure / offline)
    if scored_candidates.is_empty() {
        let outcome = if saw_excluded_eligible {
            dispatch_round += 1;
            let _ = sqlx::query("UPDATE orders SET dispatch_round = $2, updated_at = now() WHERE id = $1")
                .bind(order_id)
                .bind(dispatch_round)
                .execute(&state.db)
                .await;
            let _ = schedule_delayed_retry(
                &state.redis,
                order_id,
                state.config.exhausted_reoffer_delay_ms,
            )
            .await;
            "EXHAUSTED_RETRY"
        } else if saw_at_capacity || saw_any_online {
            let prio = order_dispatch_priority(surge_mult, wait_secs);
            let _ = add_waiting_order(&state.redis, order_id, prio).await;
            state
                .waiting_orders_live
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            "WAITING_CAPACITY"
        } else {
            let prio = order_dispatch_priority(surge_mult, wait_secs);
            let _ = add_waiting_order(&state.redis, order_id, prio).await;
            state
                .waiting_orders_live
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            "NO_RIDERS_ONLINE"
        };

        record_decision(
            state,
            order_id,
            trigger_reason,
            dispatch_round,
            surge_mult,
            final_radius_km,
            None,
            None,
            false,
            None,
            None,
            &truncated_dq,
            latency_us,
            outcome,
        )
        .await;
        return Ok(());
    }

    // 4. Try top-ranked candidates in strict DAG TX (orders -> dispatch_offers -> riders)
    let surge_bonus_cents = ((300.0 * (surge_mult - 1.0) * 0.75).round() as i32).max(0);
    let expires_at = Utc::now() + chrono::Duration::seconds(state.config.offer_timeout_seconds);
    let expires_at_ms = expires_at.timestamp_millis();

    for cand in scored_candidates.into_iter().take(10) {
        let mut tx = state.db.begin().await?;
        let locked_order = sqlx::query(
            "SELECT status, rider_id FROM orders WHERE id = $1 FOR UPDATE SKIP LOCKED",
        )
        .bind(order_id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(lo) = locked_order else {
            tx.rollback().await?;
            return Ok(());
        };
        let lo_status: String = lo.get("status");
        let lo_rider: Option<Uuid> = lo.get("rider_id");
        if lo_status != "READY" || lo_rider.is_some() {
            tx.rollback().await?;
            return Ok(());
        }

        // Atomic capacity slot reservation on rider (prevents offer-storms!)
        let reserved = sqlx::query(
            r#"
            UPDATE riders
            SET pending_offer_count = pending_offer_count + 1, updated_at = now()
            WHERE id = $1
              AND pending_offer_count = 0
              AND active_order_count < capacity
              AND ($2 = true OR active_order_count = 0)
            RETURNING id
            "#,
        )
        .bind(cand.rider_id)
        .bind(cand.is_batched)
        .fetch_optional(&mut *tx)
        .await?;

        if reserved.is_none() {
            tx.rollback().await?;
            continue;
        }

        let offer_id = Uuid::now_v7();
        let proposed_route_json = cand
            .proposed_route
            .as_ref()
            .and_then(|r| serde_json::to_value(r).ok());

        let insert_res = sqlx::query(
            r#"
            INSERT INTO dispatch_offers (
                id, order_id, rider_id, status, offer_type, is_batched,
                round_number, attempt_number, score, surge_multiplier, surge_bonus_cents,
                detour_seconds, detour_meters, proposed_route, expires_at
            ) VALUES (
                $1, $2, $3, 'PENDING', $4, $5,
                $6, $7, $8, $9, $10,
                $11, $12, $13, $14
            )
            "#,
        )
        .bind(offer_id)
        .bind(order_id)
        .bind(cand.rider_id)
        .bind(if cand.is_batched { "BATCH_ADDON" } else { "SINGLE" })
        .bind(cand.is_batched)
        .bind(dispatch_round)
        .bind(dispatch_attempts + 1)
        .bind(cand.score)
        .bind(surge_mult)
        .bind(surge_bonus_cents)
        .bind(cand.detour_secs)
        .bind(cand.detour_meters)
        .bind(&proposed_route_json)
        .bind(expires_at)
        .execute(&mut *tx)
        .await;

        if let Err(e) = insert_res {
            tx.rollback().await?;
            tracing::debug!(order_id = %order_id, rider_id = %cand.rider_id, error = %e, "Offer unique guard skipped candidate");
            continue;
        }

        sqlx::query(
            r#"
            UPDATE orders
            SET dispatch_status = 'OFFERED',
                dispatch_attempts = dispatch_attempts + 1,
                surge_multiplier = $2,
                updated_at = now()
            WHERE id = $1
            "#,
        )
        .bind(order_id)
        .bind(surge_mult)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;

        let _ = register_offer_timeout(&state.redis, offer_id, expires_at_ms).await;
        let _ = remove_waiting_order(&state.redis, order_id).await;
        state
            .pending_offers_live
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        state.offer_notify.notify_one();
        state
            .metrics
            .offers_created
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        state
            .metrics
            .record_dispatch_latency_us(latency_us.max(0) as u64);

        record_decision(
            state,
            order_id,
            trigger_reason,
            dispatch_round,
            surge_mult,
            final_radius_km,
            Some(cand.rider_id),
            Some(offer_id),
            cand.is_batched,
            Some(cand.score),
            Some(cand.breakdown),
            &truncated_dq,
            latency_us,
            "OFFERED",
        )
        .await;

        state
            .events
            .publish_ops_event(&json!({
                "type": "offer_created",
                "offer_id": offer_id,
                "order_id": order_id,
                "rider_id": cand.rider_id,
                "rider_lat": cand.rider_lat,
                "rider_lng": cand.rider_lng,
                "pickup_lat": pickup_lat,
                "pickup_lng": pickup_lng,
                "dropoff_lat": dropoff_lat,
                "dropoff_lng": dropoff_lng,
                "is_batched": cand.is_batched,
                "surge_multiplier": surge_mult,
                "score": (cand.score * 10.0).round() / 10.0,
                "latency_us": latency_us,
                "timestamp": Utc::now().to_rfc3339(),
            }))
            .await;

        return Ok(());
    }

    // All top candidates raced away -> short retry!
    let _ = schedule_delayed_retry(&state.redis, order_id, 250).await;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn record_decision(
    state: &Arc<AppState>,
    order_id: Uuid,
    trigger_reason: &str,
    round_number: i32,
    surge_multiplier: f64,
    search_radius_km: f64,
    selected_rider_id: Option<Uuid>,
    offer_id: Option<Uuid>,
    is_batched: bool,
    winner_score: Option<f64>,
    winner_breakdown: Option<Value>,
    disqualified_candidates: &Value,
    latency_us: i64,
    outcome: &str,
) {
    let id = Uuid::now_v7();
    let _ = sqlx::query(
        r#"
        INSERT INTO dispatch_decisions (
            id, order_id, trigger_reason, round_number, surge_multiplier, search_radius_km,
            selected_rider_id, offer_id, is_batched, winner_score, winner_breakdown,
            disqualified_candidates, decision_latency_us, outcome
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
        "#,
    )
    .bind(id)
    .bind(order_id)
    .bind(trigger_reason)
    .bind(round_number)
    .bind(surge_multiplier)
    .bind(search_radius_km)
    .bind(selected_rider_id)
    .bind(offer_id)
    .bind(is_batched)
    .bind(winner_score)
    .bind(&winner_breakdown)
    .bind(disqualified_candidates)
    .bind(latency_us)
    .bind(outcome)
    .execute(&state.db)
    .await;

    state.recent_decisions.insert(
        order_id,
        json!({
            "order_id": order_id,
            "selected_rider_id": selected_rider_id,
            "is_batched": is_batched,
            "outcome": outcome,
            "latency_us": latency_us,
            "surge_multiplier": surge_multiplier,
        }),
    );
}

/// Offer Timeout Sweeper — sleeps with ZERO Redis/PG calls when no pending offers exist;
/// polls at 250ms whenever active offers are in flight (sub-second 30s expiry!).
pub async fn run_offer_expiry_sweeper(state: Arc<AppState>, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let mut pg_tick = 0u32;

    // Seed live counter from DB once on startup
    let initial_pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM dispatch_offers WHERE status = 'PENDING'",
    )
    .fetch_one(&state.db)
    .await
    .unwrap_or(0);
    state
        .pending_offers_live
        .store(initial_pending.max(0) as u64, std::sync::atomic::Ordering::Relaxed);

    loop {
        if state
            .pending_offers_live
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = state.offer_notify.notified() => {}
                _ = tokio::time::sleep(Duration::from_secs(60)) => {}
            }
            if shutdown.is_cancelled() {
                break;
            }
            if state
                .pending_offers_live
                .load(std::sync::atomic::Ordering::Relaxed)
                == 0
            {
                let db_cnt: i64 = sqlx::query_scalar(
                    "SELECT COUNT(*) FROM dispatch_offers WHERE status = 'PENDING'",
                )
                .fetch_one(&state.db)
                .await
                .unwrap_or(0);
                if db_cnt == 0 {
                    continue;
                }
                state
                    .pending_offers_live
                    .store(db_cnt as u64, std::sync::atomic::Ordering::Relaxed);
            }
        }

        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {
                pg_tick += 1;
                let now_ms = Utc::now().timestamp_millis();
                let mut conn = state.redis.conn();
                let expired_ids: Vec<String> = pop_expired_zset_script()
                    .key(KEY_OFFER_TIMEOUTS)
                    .arg(now_ms)
                    .arg(100i64)
                    .invoke_async(&mut conn)
                    .await
                    .unwrap_or_default();

                let mut candidate_uuids: Vec<Uuid> = expired_ids
                    .into_iter()
                    .filter_map(|s| Uuid::parse_str(&s).ok())
                    .collect();

                if pg_tick % 4 == 0 {
                    let db_expired: Vec<(Uuid,)> = sqlx::query_as(
                        "SELECT id FROM dispatch_offers WHERE status = 'PENDING' AND expires_at <= now() LIMIT 100",
                    )
                    .fetch_all(&state.db)
                    .await
                    .unwrap_or_default();
                    for (id,) in db_expired {
                        if !candidate_uuids.contains(&id) {
                            candidate_uuids.push(id);
                        }
                    }
                    let remaining: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM dispatch_offers WHERE status = 'PENDING'",
                    )
                    .fetch_one(&state.db)
                    .await
                    .unwrap_or(0);
                    state
                        .pending_offers_live
                        .store(remaining.max(0) as u64, std::sync::atomic::Ordering::Relaxed);
                }

                for offer_id in candidate_uuids {
                    let _ = expire_single_offer(&state, offer_id, "OFFER_TIMEOUT").await;
                }
            }
        }
    }
}

async fn expire_single_offer(
    state: &Arc<AppState>,
    offer_id: Uuid,
    reason: &str,
) -> Result<(), sqlx::Error> {
    let Some((order_id, rider_id)) = sqlx::query_as::<_, (Uuid, Uuid)>(
        "SELECT order_id, rider_id FROM dispatch_offers WHERE id = $1 AND status = 'PENDING'",
    )
    .bind(offer_id)
    .fetch_optional(&state.db)
    .await? else {
        return Ok(());
    };

    let mut tx = state.db.begin().await?;
    // Canonical lock: orders SKIP LOCKED (if accept currently holds lock, skip safely!)
    let locked = sqlx::query("SELECT id FROM orders WHERE id = $1 FOR UPDATE SKIP LOCKED")
        .bind(order_id)
        .fetch_optional(&mut *tx)
        .await?;
    if locked.is_none() {
        tx.rollback().await?;
        return Ok(());
    }

    let updated = if reason == "RIDER_OFFLINE" {
        sqlx::query(
            r#"UPDATE dispatch_offers SET status = 'TIMED_OUT', responded_at = now()
               WHERE id = $1 AND status = 'PENDING' RETURNING id"#,
        )
        .bind(offer_id)
        .fetch_optional(&mut *tx)
        .await?
    } else {
        sqlx::query(
            r#"UPDATE dispatch_offers SET status = 'TIMED_OUT', responded_at = now()
               WHERE id = $1 AND status = 'PENDING' AND expires_at <= now() RETURNING id"#,
        )
        .bind(offer_id)
        .fetch_optional(&mut *tx)
        .await?
    };

    if updated.is_none() {
        tx.rollback().await?;
        return Ok(());
    }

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
    state
        .metrics
        .offers_timed_out
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let _ = enqueue_dispatch_job(&state.redis, order_id, reason).await;
    Ok(())
}

/// 1s Offline Rider Sweeper — checks in-memory heartbeat mirror first so idle Redis commands = 0!
pub async fn run_offline_sweeper(state: Arc<AppState>, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    let mut redis_sync_tick = 0u32;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {
                redis_sync_tick += 1;
                // Only touch Redis when local online rider timestamps actually expired (or every 60s safety sweep).
                let cutoff_ms = Utc::now().timestamp_millis() - (state.config.rider_offline_seconds * 1000);
                let has_local_expired = state
                    .online_riders_live
                    .iter()
                    .any(|e| *e.value() <= cutoff_ms);
                if !has_local_expired && redis_sync_tick % 30 != 0 {
                    continue;
                }

                let mut conn = state.redis.conn();
                let stale_ids: Vec<String> = pop_expired_zset_script()
                    .key(KEY_RIDERS_HEARTBEATS)
                    .arg(cutoff_ms)
                    .arg(200i64)
                    .invoke_async(&mut conn)
                    .await
                    .unwrap_or_default();

                for id_s in stale_ids {
                    let Ok(rider_id) = Uuid::parse_str(&id_s) else { continue; };
                    let alive: i32 = redis::cmd("EXISTS")
                        .arg(key_rider_alive(rider_id))
                        .query_async(&mut conn)
                        .await
                        .unwrap_or(0);
                    if alive == 1 {
                        continue;
                    }
                    state.online_riders_live.remove(&rider_id);
                    let _: Result<i64, _> = redis::cmd("ZREM")
                        .arg(KEY_RIDERS_GEO)
                        .arg(&id_s)
                        .query_async(&mut conn)
                        .await;

                    let _ = sqlx::query(
                        r#"UPDATE riders
                           SET is_online = false, updated_at = now()
                           WHERE id = $1"#,
                    )
                    .bind(rider_id)
                    .execute(&state.db)
                    .await;

                    state
                        .metrics
                        .riders_marked_offline
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

                    let pending_offers: Vec<(Uuid,)> = sqlx::query_as(
                        "SELECT id FROM dispatch_offers WHERE rider_id = $1 AND status = 'PENDING'",
                    )
                    .bind(rider_id)
                    .fetch_all(&state.db)
                    .await
                    .unwrap_or_default();
                    for (oid,) in pending_offers {
                        let _ = expire_single_offer(&state, oid, "RIDER_OFFLINE").await;
                    }
                }
            }
        }
    }
}

/// Retry pump + waiting priority wakeup + XAUTOCLAIM recovery + Postgres safety reconciler.
/// Idle-safe: avoids hammering Redis when no waiting/retry orders exist.
pub async fn run_reconciler_and_retry_pump(state: Arc<AppState>, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(2));
    let mut cycle = 0u32;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = state.capacity_notify.notified() => {
                pump_waiting_orders(&state).await;
            }
            _ = tick.tick() => {
                cycle += 1;
                let now_ms = Utc::now().timestamp_millis();

                if state.waiting_orders_live.load(std::sync::atomic::Ordering::Relaxed) > 0 || cycle % 15 == 0 {
                    let mut conn = state.redis.conn();
                    let due_retries: Vec<String> = pop_expired_zset_script()
                        .key(KEY_RETRY_DELAYED)
                        .arg(now_ms)
                        .arg(100i64)
                        .invoke_async(&mut conn)
                        .await
                        .unwrap_or_default();
                    for oid_s in due_retries {
                        if let Ok(oid) = Uuid::parse_str(&oid_s) {
                            let _ = enqueue_dispatch_job(&state.redis, oid, "DELAYED_RETRY").await;
                        }
                    }
                    if state.waiting_orders_live.load(std::sync::atomic::Ordering::Relaxed) > 0 {
                        pump_waiting_orders(&state).await;
                    }
                }

                // Every 60s: XAUTOCLAIM orphaned stream entries from stalled workers
                if cycle % 30 == 0 {
                    let mut conn = state.redis.conn();
                    let _: Result<redis::Value, _> = redis::cmd("XAUTOCLAIM")
                        .arg(KEY_DISPATCH_STREAM)
                        .arg(DISPATCH_GROUP)
                        .arg("reconciler")
                        .arg(15_000)
                        .arg("0-0")
                        .arg("COUNT")
                        .arg(50)
                        .query_async(&mut conn)
                        .await;
                }

                // Every 6s: Postgres durability reconciler catches any READY unassigned order
                if cycle % 3 == 0 {
                    let stranded: Vec<(Uuid,)> = sqlx::query_as(
                        r#"
                        SELECT o.id FROM orders o
                        WHERE o.status = 'READY'
                          AND o.rider_id IS NULL
                          AND o.ready_at < now() - INTERVAL '2 seconds'
                          AND NOT EXISTS (
                              SELECT 1 FROM dispatch_offers d
                              WHERE d.order_id = o.id AND d.status IN ('PENDING', 'ACCEPTED')
                          )
                        ORDER BY o.ready_at ASC
                        LIMIT 100
                        "#,
                    )
                    .fetch_all(&state.db)
                    .await
                    .unwrap_or_default();

                    if stranded.is_empty() {
                        state
                            .waiting_orders_live
                            .store(0, std::sync::atomic::Ordering::Relaxed);
                    } else {
                        for (oid,) in stranded {
                            let _ = enqueue_dispatch_job(&state.redis, oid, "PG_RECONCILER").await;
                        }
                    }
                }
            }
        }
    }
}

async fn pump_waiting_orders(state: &Arc<AppState>) {
    let mut conn = state.redis.conn();
    let waiting: Vec<String> = redis::cmd("ZREVRANGE")
        .arg(KEY_WAITING_PRIORITY)
        .arg(0)
        .arg(49)
        .query_async(&mut conn)
        .await
        .unwrap_or_default();
    if waiting.is_empty() {
        state
            .waiting_orders_live
            .store(0, std::sync::atomic::Ordering::Relaxed);
    }
    for oid_s in waiting {
        if let Ok(oid) = Uuid::parse_str(&oid_s) {
            let _ = enqueue_dispatch_job(&state.redis, oid, "CAPACITY_WAKE").await;
        }
    }
}

/// Drift-free H3 Resolution 8 surge aggregator (skips Redis SET when idle / unchanged!).
pub async fn run_surge_aggregator(state: Arc<AppState>, shutdown: CancellationToken) {
    let mut tick = tokio::time::interval(Duration::from_secs(5));
    let mut last_had_cells = false;
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => break,
            _ = tick.tick() => {
                if !state.config.surge_enabled {
                    continue;
                }
                let demand_rows: Vec<(i64, String, chrono::DateTime<Utc>)> = sqlx::query_as(
                    r#"
                    SELECT pickup_h3_cell, status, created_at
                    FROM orders
                    WHERE (status = 'READY' AND rider_id IS NULL)
                       OR (created_at >= now() - INTERVAL '5 minutes' AND status != 'CANCELLED')
                    "#,
                )
                .fetch_all(&state.db)
                .await
                .unwrap_or_default();

                let mut raw_demand: HashMap<i64, f64> = HashMap::new();
                for (cell, status, _created_at) in demand_rows {
                    if cell == 0 {
                        continue;
                    }
                    let w = if status == "READY" { 1.0 } else { 0.07 };
                    *raw_demand.entry(cell).or_insert(0.0) += w;
                }

                let rider_rows: Vec<(Option<f64>, Option<f64>, i32, i32, i32)> = sqlx::query_as(
                    r#"
                    SELECT last_lat, last_lng, capacity, active_order_count, pending_offer_count
                    FROM riders
                    WHERE is_online = true
                    "#,
                )
                .fetch_all(&state.db)
                .await
                .unwrap_or_default();

                let mut raw_supply: HashMap<i64, f64> = HashMap::new();
                for (lat_opt, lng_opt, cap, act, pend) in rider_rows {
                    if let (Some(lat), Some(lng)) = (lat_opt, lng_opt) {
                        let cell = lat_lng_to_h3_i64(lat, lng);
                        let s = rider_effective_supply(cap, act, pend);
                        if s > 0.0 && cell != 0 {
                            *raw_supply.entry(cell).or_insert(0.0) += s;
                        }
                    }
                }

                let has_cells = !raw_demand.is_empty() || !raw_supply.is_empty();
                if !has_cells && !last_had_cells {
                    continue;
                }
                last_had_cells = has_cells;

                let prev = state.surge.load_full();
                let next = compute_surge_snapshot(&raw_demand, &raw_supply, &prev);
                state.metrics.set_peak_surge(next.peak_multiplier);

                if has_cells {
                    let mut conn = state.redis.conn();
                    if let Ok(json_str) = serde_json::to_string(&next.cells.values().collect::<Vec<_>>()) {
                        let _: Result<(), _> = redis::cmd("SET")
                            .arg(KEY_SURGE_CELLS)
                            .arg(&json_str)
                            .arg("EX")
                            .arg(60)
                            .query_async(&mut conn)
                            .await;
                    }
                }

                state.surge.store(Arc::new(next));
            }
        }
    }
}
