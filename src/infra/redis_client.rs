use std::time::Duration;

use redis::{
    aio::{ConnectionManager, ConnectionManagerConfig, MultiplexedConnection, PubSub},
    AsyncConnectionConfig, Client,
};

#[derive(Clone)]
pub struct RedisClients {
    pub client: Client,
    pub manager: ConnectionManager,
}

impl RedisClients {
    pub async fn connect(redis_url: &str) -> Result<Self, redis::RedisError> {
        let client = Client::open(redis_url)?;
        let cfg = ConnectionManagerConfig::new()
            .set_response_timeout(Some(Duration::from_secs(3)))
            .set_connection_timeout(Some(Duration::from_secs(5)));
        let manager = ConnectionManager::new_with_config(client.clone(), cfg).await?;
        Ok(Self { client, manager })
    }

    pub fn conn(&self) -> ConnectionManager {
        self.manager.clone()
    }

    /// Dedicated unshared connection with NO response timeout for blocking XREADGROUP workers.
    /// Prevents head-of-line blocking on the shared ConnectionManager!
    pub async fn dedicated_blocking_conn(&self) -> Result<MultiplexedConnection, redis::RedisError> {
        let cfg = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(Duration::from_secs(5)))
            .set_response_timeout(None);
        self.client
            .get_multiplexed_async_connection_with_config(&cfg)
            .await
    }

    /// Dedicated Pub/Sub connection for the single shared PSUBSCRIBE listener.
    pub async fn dedicated_pubsub(&self) -> Result<PubSub, redis::RedisError> {
        self.client.get_async_pubsub().await
    }

    pub async fn ping(&self) -> Result<(), redis::RedisError> {
        let mut c = self.conn();
        let _: String = redis::cmd("PING").query_async(&mut c).await?;
        Ok(())
    }
}
