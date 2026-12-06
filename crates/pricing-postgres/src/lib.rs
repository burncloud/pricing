//! 价格版本的 Postgres 存储。官网价、渠道折扣、渠道售价系数、售价和候选售价只插入，按时刻查询当时生效的版本；候选售价与生效售价分表，结算读不到候选。候选售价经 pricing-guard 检查后转生效，确认入口缺价或输入、输出零价一律拒绝。被拦截的候选进入待确认队列处理（只插入，按 `(channel, model, candidate_at)` 唯一去重；仅新入队时写出结构化告警；无待确认记录且该候选已转生效时返回已有生效行），已有待确认记录的候选复查通过后自动转生效并写入只插入审计表 `pending_auto_promotions`，见 [`PostgresPriceVersions::review_candidate`]。按（渠道、模型、请求时刻）冻结生效售价快照，快照可同步计价，缺价、输入或输出零价、非 USD 一律拒绝（缓存输入单价为 0 表示没有缓存价，按输入价计费，T-0068），见 `selling_snapshot`。模型上架与下架：按映射结果和生效售价计算上下架计划，经 `CatalogSink` 写目录，并把每次上下架（时间、原因、上限）写进只插入的 `listing_records`。

pub mod calc;
mod error;
mod listing;
mod promote;
mod queue;
mod snapshot;
mod store;

#[cfg(test)]
mod testdb;
#[cfg(test)]
mod tests;

pub use calc::{selling_prices, CalcError};
pub use error::{PromoteError, ProposeError, StoreError};
pub use listing::{
    ApplyError, CatalogEntry, CatalogSink, ListingAction, ListingCandidate, ListingChange,
    ListingPlan, ListingRecord, PlanError, SkipReason, SkippedModel, REASON_DELISTED,
    REASON_LISTED,
};
pub use promote::PromoteOutcome;
pub use queue::{
    format_alert, AlertSink, CandidateCheck, PendingConfirmation, ReviewOutcome, WriteAlertSink,
};
pub use snapshot::{SellingSnapshot, SnapshotError, SnapshotPriceError};
pub use store::{
    decode_candidate_discount, CandidateDiscount, PostgresPriceVersions, SaleCoefficientVersion,
    NO_DISCOUNT_VERSION_ID,
};

/// 迁移记录表名，不带 schema。
///
/// 迁移记录写在该表，可以与 billing-postgres、identity-postgres、supply-postgres、channel-registry 共用同一 schema。
pub const MIGRATIONS_TABLE: &str = "_pricing_sqlx_migrations";
