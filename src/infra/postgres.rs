use std::future::Future;
use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, PgPool};

const MIGRATION_ADVISORY_LOCK_ID: i64 = 704_470;

pub async fn connect_and_migrate(database_url: &str) -> Result<PgPool, sqlx::Error> {
    let pool = PgPoolOptions::new()
        .max_connections(40)
        .min_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .idle_timeout(Duration::from_secs(300))
        .connect(database_url)
        .await?;

    // Guard migrations with a Postgres advisory lock so rolling deploys never race.
    let mut lock_conn = pool.acquire().await?;
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(MIGRATION_ADVISORY_LOCK_ID)
        .execute(&mut *lock_conn)
        .await?;

    let migrate_res = sqlx::migrate!("./migrations").run(&pool).await;

    let _ = sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(MIGRATION_ADVISORY_LOCK_ID)
        .execute(&mut *lock_conn)
        .await;

    migrate_res.map_err(|e| sqlx::Error::Protocol(format!("migration failed: {e}")))?;
    Ok(pool)
}

pub async fn retry_on_serialization<T, F, Fut>(mut f: F) -> Result<T, sqlx::Error>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, sqlx::Error>>,
{
    let mut attempt = 0u32;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(e) if attempt < 3 && is_retryable_pg_error(&e) => {
                attempt += 1;
                let jitter_ms = (attempt as u64) * 15 + (rand::random::<u64>() % 25);
                tracing::warn!(attempt, jitter_ms, error = %e, "Retrying PG deadlock/serialization tx");
                tokio::time::sleep(Duration::from_millis(jitter_ms)).await;
            }
            Err(e) => return Err(e),
        }
    }
}

fn is_retryable_pg_error(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Database(db_err) => matches!(
            db_err.code().as_deref(),
            Some("40P01") | Some("40001") | Some("55P03")
        ),
        _ => false,
    }
}
