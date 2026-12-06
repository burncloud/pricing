use std::sync::atomic::{AtomicU64, Ordering};

use sqlx::postgres::PgPoolOptions;

pub(crate) fn database_url() -> String {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.is_empty() => url,
        _ => panic!("DATABASE_URL is required"),
    }
}

fn next_schema() -> String {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let pid = std::process::id();
    let seq = NEXT.fetch_add(1, Ordering::Relaxed);
    format!("s{pid}_{seq:x}")
}

pub(crate) async fn create_schema(url: &str) -> String {
    let schema = next_schema();
    let admin = sqlx::PgPool::connect(url).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .expect("schema");
    admin.close().await;
    schema
}

pub(crate) async fn pool_on(url: &str, search_path: String) -> sqlx::PgPool {
    pool_with(url, search_path, 8).await
}

pub(crate) async fn pool_with(url: &str, search_path: String, max: u32) -> sqlx::PgPool {
    PgPoolOptions::new()
        .max_connections(max)
        .after_connect(move |conn, _meta| {
            let path = search_path.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(format!("SET search_path TO {path}")))
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect(url)
        .await
        .expect("pool")
}

pub(crate) async fn schema_pool(url: &str) -> sqlx::PgPool {
    let schema = create_schema(url).await;
    pool_on(url, schema).await
}
