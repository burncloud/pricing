//! 价格版本的 Postgres 存储。官网价、渠道折扣、渠道售价系数、售价和候选售价只插入，按时刻查询当时生效的版本；候选售价与生效售价分表，结算读不到候选。候选售价经 pricing-guard 检查后转生效，确认入口缺价或零价一律拒绝。

pub mod calc;
mod error;
mod promote;
mod store;

#[cfg(test)]
mod testdb;
#[cfg(test)]
mod tests;

pub use calc::{selling_prices, CalcError};
pub use error::{PromoteError, ProposeError, StoreError};
pub use promote::PromoteOutcome;
pub use store::{
    decode_candidate_discount, CandidateDiscount, PostgresPriceVersions, SaleCoefficientVersion,
    NO_DISCOUNT_VERSION_ID,
};

/// 迁移记录表名，不带 schema。
///
/// 迁移记录写在该表，可以与 billing-postgres、identity-postgres、supply-postgres、channel-registry 共用同一 schema。
pub const MIGRATIONS_TABLE: &str = "_pricing_sqlx_migrations";
