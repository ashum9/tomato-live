use std::net::SocketAddr;
use std::time::Duration;

use tokio_util::{sync::CancellationToken, task::TaskTracker};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

use tomato_live::{
    build_router,
    config::Config,
    infra::{
        dispatch_queue::ensure_consumer_group, event_hub::EventHub, postgres::connect_and_migrate,
        redis_client::RedisClients,
    },
    modules::dispatch::{
        run_dispatch_worker, run_offer_expiry_sweeper, run_offline_sweeper,
        run_reconciler_and_retry_pump, run_surge_aggregator,
    },
    state::AppState,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();
    let _ = rustls::crypto::ring::default_provider().install_default();

    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,tomato_live=debug".into()))
        .with(tracing_subscriber::fmt::layer().with_target(false))
        .init();

    let config = Config::from_env();
    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));
    tracing::info!(port = config.port, eval_hooks = config.enable_eval_hooks, "Starting Tomato Live backend");

    let db = connect_and_migrate(&config.database_url).await?;
    tracing::info!("PostgreSQL connected and migrations verified");

    let redis = RedisClients::connect(&config.redis_url).await?;
    redis.ping().await?;
    ensure_consumer_group(&redis).await?;
    tracing::info!("Redis connected and dispatch stream consumer group ready");

    let shutdown = CancellationToken::new();
    let tracker = TaskTracker::new();
    let events = EventHub::new(redis.clone());
    let num_workers = config.dispatch_workers;
    let state = AppState::new(config, db, redis, events.clone(), shutdown.clone());

    // 1. Single dedicated Redis PSUBSCRIBE fan-out hub
    {
        let sh = shutdown.clone();
        tracker.spawn(async move {
            events.run_pubsub_listener(sh).await;
        });
    }

    // 2. Async Redis Streams dispatch worker pool (dedicated unshared conn per worker!)
    for idx in 0..num_workers {
        let st = state.clone();
        let sh = shutdown.clone();
        tracker.spawn(async move {
            run_dispatch_worker(idx, st, sh).await;
        });
    }

    // 3. 250ms Offer expiry sweeper
    {
        let st = state.clone();
        let sh = shutdown.clone();
        tracker.spawn(async move {
            run_offer_expiry_sweeper(st, sh).await;
        });
    }

    // 4. 1s Rider offline sweeper (silent >60s -> offline + reclaim pending offers)
    {
        let st = state.clone();
        let sh = shutdown.clone();
        tracker.spawn(async move {
            run_offline_sweeper(st, sh).await;
        });
    }

    // 5. Retry pump + capacity wakeup + XAUTOCLAIM + 2s Postgres safety reconciler
    {
        let st = state.clone();
        let sh = shutdown.clone();
        tracker.spawn(async move {
            run_reconciler_and_retry_pump(st, sh).await;
        });
    }

    // 6. 2s drift-free H3 Res-8 surge aggregator
    {
        let st = state.clone();
        let sh = shutdown.clone();
        tracker.spawn(async move {
            run_surge_aggregator(st, sh).await;
        });
    }

    let app = build_router(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    tracing::info!(%addr, docs = format!("http://{addr}/docs"), radar = format!("http://{addr}/"), "Tomato Live listening");

    let shutdown_signal = shutdown.clone();
    tokio::spawn(async move {
        let ctrl_c = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        #[cfg(unix)]
        let terminate = async {
            let _ = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("SIGTERM handler")
                .recv()
                .await;
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            _ = ctrl_c => {},
            _ = terminate => {},
        }
        tracing::info!("Shutdown signal received; draining HTTP + SSE + workers...");
        shutdown_signal.cancel();
    });

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown.cancelled_owned())
        .await?;

    tracker.close();
    let _ = tokio::time::timeout(Duration::from_secs(10), tracker.wait()).await;
    tracing::info!("Tomato Live exited cleanly");
    Ok(())
}
