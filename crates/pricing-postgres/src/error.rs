use billing::errors::PriceVersionError;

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
