use billing::errors::PriceVersionError;
use pricing_guard::BlockReason;

use crate::CalcError;

/// 价格版本存储失败。
///
/// 业务拒绝走 `PriceVersionError::Rejected`。本类型只描述绑定前的输入问题和存储失败。`Empty` 是空字符串。`Nul` 是字符串里的 `NUL`。`MixedCurrency` 是同一条 `TokenPrices` 的三项币种不同。
/// `MinorOutOfRange` 是纳单位大于 `i64::MAX`。`ClockOutOfRange` 是插入的 `effective_at` 大于 `i64::MAX`。
/// `DuplicateId` 是版本 ID 已经存在。`Corrupt` 是读回的币种、纳单位或文本无法还原。`ZeroDenominator` 是折扣或售价系数的分母为 0。`Database` 是数据库错误。`Migrate` 是迁移没有完成。`ReservedId` 是版本 ID 使用了保留的无折扣标识 `pricing:no-discount`。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("字符串为空")]
    Empty,
    #[error("字符串含有空字符")]
    Nul,
    #[error("同一条价格的币种不一致")]
    MixedCurrency,
    /// 未知币种无法写入，保留传入值。
    #[error("不支持的币种：{0:?}")]
    UnsupportedCurrency(kernel::model::Currency),
    /// 未知折扣范围无法查询或写入，保留传入值。
    #[error("不支持的折扣范围：{0:?}")]
    UnsupportedScope(billing::model::DiscountScope),
    #[error("整数超出数据库能存的范围")]
    MinorOutOfRange,
    #[error("生效时间超出数据库能存的范围")]
    ClockOutOfRange,
    #[error("版本 ID 已存在")]
    DuplicateId,
    #[error("折扣或售价系数的分母为 0")]
    ZeroDenominator,
    #[error("存储的价格版本无法还原")]
    Corrupt,
    #[error("数据库错误")]
    Database(#[source] Box<sqlx::Error>),
    #[error("迁移失败")]
    Migrate(#[source] Box<sqlx::migrate::MigrateError>),
    #[error("版本 ID 是保留标识")]
    ReservedId,
}

/// 生成候选售价失败。
///
/// `Calc` 是售价计算失败。`Store` 是读取官网价、渠道折扣或写入候选售价时存储层拒绝或失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum ProposeError {
    #[error("售价计算失败：{0}")]
    Calc(#[from] CalcError),
    #[error("价格版本存储失败：{0:?}")]
    Store(PriceVersionError<StoreError>),
}

/// 候选售价转生效失败。
///
/// `Store` 是读取候选、读取当前生效价或写入生效价时存储层拒绝或失败，没有该候选也在这里（`PriceVersionRejection::NoEffectiveVersion`）。`Rejected` 是确认入口发现候选缺价或有单价为 0，附带 pricing-guard 给出的原因；确认也不放行。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum PromoteError {
    #[error("价格版本存储失败：{0:?}")]
    Store(PriceVersionError<StoreError>),
    #[error("缺价或单价为 0，确认也不放行：{0:?}")]
    Rejected(Vec<BlockReason>),
}
