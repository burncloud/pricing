//! 校验来自受信来源的单份目录或采购折扣，在业务库内原子发布。

mod price;
mod publish;
mod trace;
mod wire;

use std::io::{Read, Write};
use std::process::ExitCode;

use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{PgPool, SqlSafeStr};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("输入或授权文件无效")]
    Input,
    #[error("来源或作用域未获授权")]
    Auth,
    #[error("快照已过期、失序或与已有版本冲突")]
    Conflict,
    #[error("缺少有效的渠道售价")]
    Price,
    #[error("数据库操作失败，须核实提交状态")]
    Database,
}

impl From<sqlx::Error> for Error {
    fn from(_: sqlx::Error) -> Self {
        Self::Database
    }
}

fn check(valid: bool, error: Error) -> Result<(), Error> {
    if valid {
        Ok(())
    } else {
        Err(error)
    }
}

fn read(input: impl Read, limit: u64) -> Result<Vec<u8>, Error> {
    let mut data = Vec::new();
    input
        .take(limit + 1)
        .read_to_end(&mut data)
        .map_err(|_| Error::Input)?;
    check(data.len() as u64 <= limit, Error::Input)?;
    Ok(data)
}

const INPUT_LIMIT: u64 = 4_194_304;

async fn run() -> Result<serde_json::Value, Error> {
    let mut args = std::env::args_os().skip(1);
    if args.len() == 3 {
        check(
            args.next().is_some_and(|mode| mode == "--watch"),
            Error::Input,
        )?;
        let policy = args.next().ok_or(Error::Input)?;
        let path = args.next().ok_or(Error::Input)?;
        let db = std::env::var("DATABASE_URL").map_err(|_| Error::Database)?;
        check(!db.is_empty(), Error::Database)?;
        let pool = PgPool::connect(&db).await?;
        loop {
            let tick = async {
                let policy = wire::Policy::open(std::path::Path::new(&policy))?;
                check(
                    std::fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_file()),
                    Error::Input,
                )?;
                let file = std::fs::File::open(&path).map_err(|_| Error::Input)?;
                let verified = policy.verify(&read(file, INPUT_LIMIT)?)?;
                publish::apply(&pool, verified).await
            };
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), tick).await;
            let output = match result {
                Ok(Ok(value)) => value,
                Ok(Err(err)) => serde_json::json!({"error":err.to_string()}),
                Err(_) => serde_json::json!({"error":"timeout, verify commit"}),
            };
            writeln!(std::io::stdout().lock(), "{output}").map_err(|_| Error::Database)?;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    }
    let (Some(path), None) = (args.next(), args.next()) else {
        return Err(Error::Input);
    };
    let query = path == "--trace" || path == "--at";
    let update = if path == "--migrate" || query {
        None
    } else {
        let policy = wire::Policy::open(std::path::Path::new(&path))?;
        Some(policy.verify(&read(std::io::stdin().lock(), INPUT_LIMIT)?)?)
    };
    let db = std::env::var("DATABASE_URL").map_err(|_| Error::Database)?;
    check(!db.is_empty(), Error::Database)?;
    let pool = PgPool::connect(&db).await?;
    if query {
        let bytes = read(std::io::stdin().lock(), 8192)?;
        trace::query(&pool, &bytes, path == "--trace").await
    } else if let Some(update) = update {
        publish::apply(&pool, update).await
    } else {
        let mut migrations = Migrator::with_migrations(vec![
            Migration::new(
                1,
                "signed_feed".into(),
                MigrationType::Simple,
                include_str!("migrations/0001_signed_feed.sql").into_sql_str(),
                false,
            ),
            Migration::new(
                2,
                "publication".into(),
                MigrationType::Simple,
                include_str!("migrations/0002_publication.sql").into_sql_str(),
                false,
            ),
            Migration::new(
                3,
                "catalog_kind".into(),
                MigrationType::Simple,
                include_str!("migrations/0003_catalog_kind.sql").into_sql_str(),
                false,
            ),
        ]);
        migrations.dangerous_set_table_name("_pricing_feed_sqlx_migrations");
        migrations.run(&pool).await.map_err(|_| Error::Database)?;
        Ok(serde_json::json!({"migrated":true}))
    }
}

fn main() -> ExitCode {
    let result = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::Database)
        .and_then(|runtime| runtime.block_on(run()))
        .and_then(|value| {
            writeln!(std::io::stdout().lock(), "{value}").map_err(|_| Error::Database)
        });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("supply-feed: {error}");
            ExitCode::FAILURE
        }
    }
}

#[test]
fn input_limit_counts_bytes_without_silently_truncating() {
    assert_eq!(read(&b"abcd"[..], 4).unwrap(), b"abcd");
    assert!(matches!(read(&b"abcde"[..], 4), Err(Error::Input)));
}
