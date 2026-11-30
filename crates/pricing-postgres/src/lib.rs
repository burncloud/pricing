//! 价格版本的 Postgres 存储。这一层只存官网价：只插入，按时刻查询当时生效的版本。

mod error;
mod store;

pub use error::StoreError;
pub use store::PostgresPriceVersions;

/// 迁移记录表名，不带 schema。
///
/// 迁移记录写在该表，可以与 billing-postgres、identity-postgres、supply-postgres、channel-registry 共用同一 schema。
pub const MIGRATIONS_TABLE: &str = "_pricing_sqlx_migrations";
