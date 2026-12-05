use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{ModelUsage, SellingPriceVersion};
use billing::ports::{Pricing, Quoted};
use kernel::model::{ChannelId, Currency, ModelId, Money, UnixMillis};
use pricing_guard::PriceKind;

use crate::{PostgresPriceVersions, StoreError};

const TOKENS_PER_PRICE_UNIT: u128 = 1_000_000;

/// 冻结快照失败。
///
/// `NoPrice` 是请求时刻没有生效售价（含只有候选、还没转生效的情形）。`ZeroPrice` 是输入或输出单价为 0（缓存输入单价为 0 表示没有缓存价，按输入价计费，不报错）。`NotUsd` 是某类单价的币种不是 USD。`CachedAboveInput` 是缓存输入单价高于输入单价。`Store` 是读取生效售价时存储层失败：渠道或模型为空而另一个有效（即使请求时刻大于 `i64::MAX` 也一样）是 `Empty`，另有数据损坏或数据库失败；含 `NUL` 的键、两个键都无效、两个键都有效时请求时刻大于 `i64::MAX` 都不是 `Store`，而是 `NoPrice`。任何失败都不用部分价格继续。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("请求时刻没有生效售价")]
    NoPrice,
    #[error("单价为 0：{0:?}")]
    ZeroPrice(PriceKind),
    #[error("币种不是 USD：{0:?}")]
    NotUsd(PriceKind),
    #[error("缓存输入单价高于输入单价")]
    CachedAboveInput,
    #[error("读取生效售价失败：{0:?}")]
    Store(PriceVersionError<StoreError>),
}

/// 用快照计价失败。
///
/// `ModelMismatch` 是用量的模型和快照的模型不同（精确比较，区分大小写，不回退到其他模型或渠道）。`Overflow` 是金额溢出。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SnapshotPriceError {
    #[error("用量的模型和快照的模型不同")]
    ModelMismatch,
    #[error("金额溢出")]
    Overflow,
}

/// 一次请求冻结下来的渠道售价：持有请求时刻生效的那一条售价版本，之后新增、改价或转生效都不影响它。冻结额与结算用同一个快照计价，就是同一个价格版本；`version()` 和 `Quoted::version` 给出这个版本，网关用它构造账单的 `PricingBasis`（T-0012-5-2）。计价只用版本里的 `selling`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SellingSnapshot {
    version: SellingPriceVersion,
}

impl SellingSnapshot {
    /// 校验并冻结一条售价版本。按输入、缓存输入、输出的顺序，每一类先查币种再查是否为 0（币种不是 USD 返回 `NotUsd(类别)`，输入或输出单价为 0 返回 `ZeroPrice(类别)`；缓存输入单价为 0 表示没有缓存价，放行并在计价时按输入价），三类都通过后，缓存输入单价高于输入单价返回 `CachedAboveInput`（相等放行）。
    ///
    /// # Errors
    ///
    /// 按输入、缓存输入、输出的顺序，某类单价币种不是 USD 返回 [`SnapshotError::NotUsd`]，输入或输出单价为 0 返回 [`SnapshotError::ZeroPrice`]（缓存输入单价为 0 不报错）；三类都通过后，缓存输入单价高于输入单价返回 [`SnapshotError::CachedAboveInput`]。
    pub fn new(version: SellingPriceVersion) -> Result<Self, SnapshotError> {
        let p = version.selling;
        for (kind, money) in [
            (PriceKind::Input, p.input),
            (PriceKind::CachedInput, p.cached_input),
            (PriceKind::Output, p.output),
        ] {
            if money.currency != Currency::Usd {
                return Err(SnapshotError::NotUsd(kind));
            }
            if money.minor_units == 0 && kind != PriceKind::CachedInput {
                return Err(SnapshotError::ZeroPrice(kind));
            }
        }
        if p.cached_input.minor_units > p.input.minor_units {
            return Err(SnapshotError::CachedAboveInput);
        }
        Ok(Self { version })
    }

    /// 冻结的那一条售价版本。
    #[must_use]
    pub const fn version(&self) -> &SellingPriceVersion {
        &self.version
    }
}

impl Quoted for SellingSnapshot {
    fn version(&self) -> &SellingPriceVersion {
        &self.version
    }
}

impl Pricing for SellingSnapshot {
    type Usage = ModelUsage;
    type Error = SnapshotPriceError;

    fn price(&self, usage: &ModelUsage) -> Result<Money, SnapshotPriceError> {
        if usage.model != self.version.model {
            return Err(SnapshotPriceError::ModelMismatch);
        }
        let p = self.version.selling;
        let t = usage.tokens;
        let input = u128::from(t.input_tokens) * u128::from(p.input.minor_units);
        let cached_rate = match p.cached_input.minor_units {
            0 => p.input.minor_units,
            rate => rate,
        };
        let cached = u128::from(t.cached_input_tokens) * u128::from(cached_rate);
        let output = u128::from(t.output_tokens) * u128::from(p.output.minor_units);
        let total = input
            .checked_add(cached)
            .and_then(|sum| sum.checked_add(output))
            .ok_or(SnapshotPriceError::Overflow)?;
        let units = u64::try_from(total.div_ceil(TOKENS_PER_PRICE_UNIT))
            .map_err(|_| SnapshotPriceError::Overflow)?;
        Ok(Money {
            currency: Currency::Usd,
            minor_units: units,
        })
    }
}

impl PostgresPriceVersions {
    /// 取 `at` 时刻（含）生效的（渠道，模型）售价并冻结成快照。只读 `selling_price_versions`（经 `selling_at`），不读候选，所以没通过检查、还在待确认的新价不会被取到；之后再写入的新版本不影响已返回的快照。不读时钟，`at` 由调用方给（一个请求取一次，冻结与结算都用这个快照）。
    ///
    /// # Errors
    ///
    /// 先校验键，再校验时刻（输入校验失败均不访问数据库）：
    /// 渠道或模型为空而另一个有效（即使请求时刻大于 `i64::MAX` 也一样）
    /// 返回 [`SnapshotError::Store`]（`StoreError::Empty`）；
    /// 只有一个键含 `NUL` 而另一个有效、两个键都为空或含 `NUL`，
    /// 或两个键都有效时请求时刻大于 `i64::MAX`，返回 [`SnapshotError::NoPrice`]。
    /// 没有当时生效售价也返回 [`SnapshotError::NoPrice`]。
    /// 币种不是 USD、输入或输出单价为 0 或缓存输入单价高于输入单价的错误见 [`SellingSnapshot::new`]。
    /// 数据损坏或数据库失败等存储层错误返回 [`SnapshotError::Store`]。
    pub async fn selling_snapshot(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<SellingSnapshot, SnapshotError> {
        match self.selling_at(channel, model, at).await {
            Ok(version) => SellingSnapshot::new(version),
            Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => {
                Err(SnapshotError::NoPrice)
            }
            Err(error) => Err(SnapshotError::Store(error)),
        }
    }
}
