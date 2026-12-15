//! 校验来自受信来源的单份目录或采购折扣，在业务库内原子发布。

mod publish;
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
    let (Some(path), None) = (args.next(), args.next()) else {
        return Err(Error::Input);
    };
    let update = if path == "--migrate" {
        None
    } else {
        let policy = wire::Policy::open(std::path::Path::new(&path))?;
        Some(policy.verify(&read(std::io::stdin().lock(), INPUT_LIMIT)?)?)
    };
    let db = std::env::var("DATABASE_URL").map_err(|_| Error::Database)?;
    check(!db.is_empty(), Error::Database)?;
    let pool = PgPool::connect(&db).await?;
    if let Some(update) = update {
        publish::apply(&pool, update).await
    } else {
        let mut migrations = Migrator::with_migrations(vec![Migration::new(
            1,
            "signed_feed".into(),
            MigrationType::Simple,
            include_str!("migrations/0001_signed_feed.sql").into_sql_str(),
            false,
        )]);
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
