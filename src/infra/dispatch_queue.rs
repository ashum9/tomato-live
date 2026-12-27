use chrono::Utc;
use redis::AsyncCommands;
use uuid::Uuid;

use crate::infra::redis_client::RedisClients;

pub const KEY_DISPATCH_STREAM: &str = "tomato:stream:dispatch";
pub const DISPATCH_GROUP: &str = "cg:dispatch";
pub const KEY_OFFER_TIMEOUTS: &str = "tomato:offer:timeouts";
pub const KEY_RETRY_DELAYED: &str = "tomato:dispatch:retry";
pub const KEY_WAITING_PRIORITY: &str = "tomato:dispatch:waiting";
pub const KEY_RIDERS_GEO: &str = "tomato:riders:geo";
pub const KEY_RIDERS_HEARTBEATS: &str = "tomato:riders:heartbeats";
pub const KEY_SURGE_CELLS: &str = "tomato:surge:cells";

pub fn key_rider_alive(rider_id: Uuid) -> String {
    format!("tomato:rider:alive:{rider_id}")
}

pub fn key_rider_live(rider_id: Uuid) -> String {
    format!("tomato:rider:live:{rider_id}")
}

pub fn key_rider_route(rider_id: Uuid) -> String {
    format!("tomato:rider:route:{rider_id}")
}

pub fn key_dispatch_lock(order_id: Uuid) -> String {
    format!("tomato:lock:dispatch:{order_id}")
}

pub async fn ensure_consumer_group(redis: &RedisClients) -> Result<(), redis::RedisError> {
    let mut conn = redis.conn();
    let res: Result<String, redis::RedisError> = redis::cmd("XGROUP")
        .arg("CREATE")
        .arg(KEY_DISPATCH_STREAM)
        .arg(DISPATCH_GROUP)
        .arg("0")
        .arg("MKSTREAM")
        .query_async(&mut conn)
        .await;
    match res {
        Ok(_) => Ok(()),
        Err(e) if e.to_string().contains("BUSYGROUP") => Ok(()),
        Err(e) => Err(e),
    }
}

pub async fn enqueue_dispatch_job(
    redis: &RedisClients,
    order_id: Uuid,
    reason: &str,
) -> Result<String, redis::RedisError> {
    let mut conn = redis.conn();
    let now_ms = Utc::now().timestamp_millis().to_string();
    let order_str = order_id.to_string();
    let id: String = redis::cmd("XADD")
        .arg(KEY_DISPATCH_STREAM)
        .arg("MAXLEN")
        .arg("~")
        .arg(100_000)
        .arg("*")
        .arg("order_id")
        .arg(&order_str)
        .arg("reason")
        .arg(reason)
        .arg("enqueued_at_ms")
        .arg(&now_ms)
        .query_async(&mut conn)
        .await?;
    Ok(id)
}

pub async fn schedule_delayed_retry(
    redis: &RedisClients,
    order_id: Uuid,
    delay_ms: u64,
) -> Result<(), redis::RedisError> {
    let mut conn = redis.conn();
    let run_at_ms = Utc::now().timestamp_millis() + delay_ms as i64;
    let _: () = conn
        .zadd(KEY_RETRY_DELAYED, order_id.to_string(), run_at_ms as f64)
        .await?;
    Ok(())
}

pub async fn add_waiting_order(
    redis: &RedisClients,
    order_id: Uuid,
    priority_score: f64,
) -> Result<(), redis::RedisError> {
    let mut conn = redis.conn();
    let _: () = conn
        .zadd(KEY_WAITING_PRIORITY, order_id.to_string(), priority_score)
        .await?;
    Ok(())
}

pub async fn remove_waiting_order(
    redis: &RedisClients,
    order_id: Uuid,
) -> Result<(), redis::RedisError> {
    let mut conn = redis.conn();
    let _: () = conn
        .zrem(KEY_WAITING_PRIORITY, order_id.to_string())
        .await?;
    Ok(())
}

pub async fn register_offer_timeout(
    redis: &RedisClients,
    offer_id: Uuid,
    expires_at_ms: i64,
) -> Result<(), redis::RedisError> {
    let mut conn = redis.conn();
    let _: () = conn
        .zadd(KEY_OFFER_TIMEOUTS, offer_id.to_string(), expires_at_ms as f64)
        .await?;
    Ok(())
}

pub async fn cancel_offer_timeout(
    redis: &RedisClients,
    offer_id: Uuid,
) -> Result<(), redis::RedisError> {
    let mut conn = redis.conn();
    let _: () = conn.zrem(KEY_OFFER_TIMEOUTS, offer_id.to_string()).await?;
    Ok(())
}
