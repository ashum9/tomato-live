use dashmap::DashMap;
use futures_util::StreamExt;
use serde_json::Value;
use std::time::Duration;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::infra::redis_client::RedisClients;

pub const OPS_CHANNEL: &str = "tomato:ops:events";

pub fn order_track_channel(order_id: Uuid) -> String {
    format!("tomato:order:track:{order_id}")
}

/// Single shared Redis PSUBSCRIBE connection fanning out in-memory to hundreds/thousands of SSE/WS clients.
#[derive(Clone)]
pub struct EventHub {
    order_channels: std::sync::Arc<DashMap<Uuid, broadcast::Sender<String>>>,
    ops_tx: broadcast::Sender<String>,
    redis: RedisClients,
}

impl EventHub {
    pub fn new(redis: RedisClients) -> Self {
        let (ops_tx, _) = broadcast::channel(512);
        Self {
            order_channels: std::sync::Arc::new(DashMap::new()),
            ops_tx,
            redis,
        }
    }

    pub fn subscribe_order(&self, order_id: Uuid) -> broadcast::Receiver<String> {
        if let Some(tx) = self.order_channels.get(&order_id) {
            return tx.subscribe();
        }
        let (tx, rx) = broadcast::channel(128);
        self.order_channels.insert(order_id, tx);
        rx
    }

    pub fn subscribe_ops(&self) -> broadcast::Receiver<String> {
        self.ops_tx.subscribe()
    }

    /// Broadcast locally immediately AND publish to Redis Pub/Sub for multi-instance fan-out.
    pub async fn publish_order_event(&self, order_id: Uuid, payload: &Value) {
        let text = payload.to_string();
        let channel = order_track_channel(order_id);
        let mut conn = self.redis.conn();
        let res: Result<(), redis::RedisError> = redis::cmd("PUBLISH")
            .arg(&channel)
            .arg(&text)
            .query_async(&mut conn)
            .await;
        if res.is_err() {
            // Fallback to local delivery if Redis transiently blips.
            self.fanout_order(order_id, text);
        }
    }

    pub async fn publish_ops_event(&self, payload: &Value) {
        let text = payload.to_string();
        let mut conn = self.redis.conn();
        let res: Result<(), redis::RedisError> = redis::cmd("PUBLISH")
            .arg(OPS_CHANNEL)
            .arg(&text)
            .query_async(&mut conn)
            .await;
        if res.is_err() {
            let _ = self.ops_tx.send(text);
        }
    }

    fn fanout_order(&self, order_id: Uuid, msg: String) {
        if let Some(tx) = self.order_channels.get(&order_id) {
            let _ = tx.send(msg);
            if tx.receiver_count() == 0 {
                drop(tx);
                self.order_channels.remove(&order_id);
            }
        }
    }

    /// Dedicated background listener using 1 Redis Pub/Sub connection total.
    pub async fn run_pubsub_listener(self, shutdown: CancellationToken) {
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            let pubsub_res = self.redis.dedicated_pubsub().await;
            let mut pubsub = match pubsub_res {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(error = %e, "Redis PubSub connect failed, retrying");
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => continue,
                    }
                }
            };

            if let Err(e) = pubsub.psubscribe("tomato:order:track:*").await {
                tracing::warn!(error = %e, "Redis PSUBSCRIBE failed, retrying");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            if let Err(e) = pubsub.subscribe(OPS_CHANNEL).await {
                tracing::warn!(error = %e, "Redis SUBSCRIBE ops failed, retrying");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }

            tracing::info!("Redis EventHub Pub/Sub listener connected");
            let mut stream = pubsub.on_message();

            loop {
                tokio::select! {
                    _ = shutdown.cancelled() => return,
                    maybe_msg = stream.next() => {
                        match maybe_msg {
                            Some(msg) => {
                                let channel = msg.get_channel_name();
                                let Ok(payload) = msg.get_payload::<String>() else { continue; };
                                if channel == OPS_CHANNEL {
                                    let _ = self.ops_tx.send(payload);
                                } else if let Some(id_str) = channel.strip_prefix("tomato:order:track:") {
                                    if let Ok(order_id) = Uuid::parse_str(id_str) {
                                        self.fanout_order(order_id, payload);
                                    }
                                }
                            }
                            None => {
                                tracing::warn!("Redis Pub/Sub stream ended, reconnecting");
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
}
