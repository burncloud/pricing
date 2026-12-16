//! 价格异常检测纯逻辑判定。
//!
//! 本 crate 仅做无 IO、无异步的纯逻辑规则判定：接收抓取状态、旧价、新价、映射状态与突变阈值，
//! 输出 [`Verdict::Pass`] 或带固定顺序拦截原因列表的 [`Verdict::Block`]。
//!
//! 规则摘要：
//! - 抓取失败时立即短路，仅返回 [`BlockReason::FetchFailed`]；
//! - 抓取成功时按固定顺序检查：映射失败、缺少新价、新价为 0，以及逐类与旧价的对比；
//! - 首次抓取无旧价（`previous` 为 `None`）时跳过旧价对比，但仍检查映射失败、缺少新价与零价；
//! - 新价为 0 时报告 [`BlockReason::ZeroPrice`]，且不再对同一单价类别重复报告
//!   [`BlockReason::PriceChange`] 或 [`BlockReason::ZeroPreviousPrice`]；
//! - 缓存输入单价为 0 表示官网没有缓存价（按输入价计费，T-0068），不算零价；仅当旧价的缓存输入单价大于 0、新价变成 0（缓存价消失）时才报告 [`BlockReason::ZeroPrice`]；
//! - 旧价为 0 而新价非 0 时报告 [`BlockReason::ZeroPreviousPrice`]；
//! - 同类新旧单价币种不一致时报告 [`BlockReason::CurrencyMismatch`]；
//! - 变动幅度使用 `u128` 精确整数计算：`|新价 - 旧价| × 100 >= 旧价 × 阈值` 触发
//!   [`BlockReason::PriceChange`]，不使用浮点，不回绕也不饱和；任一 `u128` 乘法溢出时视为拦截并返回
//!   [`BlockReason::PriceChangeOverflow`]。

#![forbid(unsafe_code)]

use billing::model::TokenPrices;
use kernel::model::{Currency, Money};

#[cfg(test)]
mod tests;

const PERCENT_SCALE: u128 = 100;

/// 构造 [`ChangeThreshold`] 失败的错误原因。
///
/// - `Zero`：阈值为 0 个百分点（`0%` 会拦截未变动的价格）。
/// - `ExceedsMax`：阈值超过允许的最大百分点上限，`value` 为调用方传入的非法百分点，
///   `max` 为允许的最大百分点（[`ChangeThreshold::MAX_PERCENT`]）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ThresholdError {
    #[error("突变阈值不能为 0")]
    Zero,
    #[error("突变阈值 {value}% 超出允许上限 {max}%")]
    ExceedsMax { value: u64, max: u64 },
}

/// 价格突变拦截阈值，单位为整数百分点。
///
/// 合法范围为 `1..=10_000`（即 `1%` 到 `10_000%`），默认值为 `50`（变动 `>= 50%` 时拦截）。
/// `0%` 会将未变动的价格误判为突变，超过 `10_000%`（100 倍变动）失去异常保护意义，构造时一律拒绝。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChangeThreshold(u64);

impl ChangeThreshold {
    /// 允许配置的最小百分点（`1%`）。
    pub const MIN_PERCENT: u64 = 1;
    /// 默认突变拦截百分点（`50%`）。
    pub const DEFAULT_PERCENT: u64 = 50;
    /// 允许配置的最大百分点（`10_000%`，即 100 倍变动）。
    pub const MAX_PERCENT: u64 = 10_000;

    /// 校验并构造突变阈值。
    ///
    /// # Errors
    ///
    /// `percent` 为 `0` 时返回 [`ThresholdError::Zero`]；
    /// `percent` 大于 [`Self::MAX_PERCENT`] 时返回 [`ThresholdError::ExceedsMax`]。
    pub const fn new(percent: u64) -> Result<Self, ThresholdError> {
        if percent < Self::MIN_PERCENT {
            return Err(ThresholdError::Zero);
        }
        if percent > Self::MAX_PERCENT {
            return Err(ThresholdError::ExceedsMax {
                value: percent,
                max: Self::MAX_PERCENT,
            });
        }
        Ok(Self(percent))
    }

    /// 返回整数百分点值。
    #[must_use]
    pub const fn as_percent(self) -> u64 {
        self.0
    }
}

impl Default for ChangeThreshold {
    fn default() -> Self {
        Self(Self::DEFAULT_PERCENT)
    }
}

/// 本次价格抓取的结果状态。
///
/// - `Succeeded`：抓取成功。
/// - `Failed`：抓取失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FetchStatus {
    Succeeded,
    Failed,
}

/// 价格条目的映射结果状态。
///
/// - `Mapped`：已成功映射到目标模型或渠道条目。
/// - `Failed`：映射失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MappingStatus {
    Mapped,
    Failed,
}

/// 三类 token 单价类别，固定检查顺序为 `Input`、`CachedInput`、`Output`。
///
/// - `Input`：不含缓存命中的输入 token 单价。
/// - `CachedInput`：命中缓存的输入 token 单价。
/// - `Output`：输出 token 单价。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PriceKind {
    Input,
    CachedInput,
    Output,
}

impl PriceKind {
    const ALL: [Self; 3] = [Self::Input, Self::CachedInput, Self::Output];

    const fn extract(self, prices: TokenPrices) -> Money {
        match self {
            Self::Input => prices.input,
            Self::CachedInput => prices.cached_input,
            Self::Output => prices.output,
        }
    }

    const fn label(self) -> &'static str {
        match self {
            Self::Input => "input",
            Self::CachedInput => "cached_input",
            Self::Output => "output",
        }
    }
}

/// 异常检测的纯逻辑判定输入。
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GuardInput {
    /// 本次抓取结果状态。
    pub fetch: FetchStatus,
    /// 当前生效的旧价；首次抓取无旧价时为 `None`。
    pub previous: Option<TokenPrices>,
    /// 本次抓取或计算得到的新价；缺失时为 `None`。
    pub current: Option<TokenPrices>,
    /// 本次价格条目的映射结果状态。
    pub mapping: MappingStatus,
    /// 价格突变拦截阈值。
    pub threshold: ChangeThreshold,
}

impl GuardInput {
    /// 构造异常检测判定输入。
    #[must_use]
    pub const fn new(
        fetch: FetchStatus,
        previous: Option<TokenPrices>,
        current: Option<TokenPrices>,
        mapping: MappingStatus,
        threshold: ChangeThreshold,
    ) -> Self {
        Self {
            fetch,
            previous,
            current,
            mapping,
            threshold,
        }
    }
}

/// 异常检测拦截原因。
///
/// 变体与字段说明：
/// - `FetchFailed`：抓取失败；短路后不再判定其余规则。
/// - `MappingFailed`：模型或价格条目映射失败。
/// - `MissingPrice`：抓取成功但缺少新价。
/// - `ZeroPrice { kind }`：新价中 `kind` 类别的单价为 0 纳单位。缓存输入（`CachedInput`）为 0 表示没有缓存价，不报告；除非旧价的缓存输入单价大于 0（缓存价消失）。
/// - `CurrencyMismatch { kind, previous, current }`：`kind` 类别的新旧单价币种不一致（`previous` 为旧价币种，`current` 为新价币种），无法直接比较变动幅度。
/// - `ZeroPreviousPrice { kind, current }`：`kind` 类别旧价为 0 纳单位而新价 `current`（严格大于 0）非 0，无法以旧价为分母计算变动幅度。
/// - `PriceChange { kind, previous, current, threshold }`：`kind` 类别新旧单价（`previous`、`current` 均严格大于 0 纳单位）相对变动幅度达到或超过 `threshold`（`|新价 - 旧价| × 100 >= 旧价 × 阈值`）。
/// - `PriceChangeOverflow { kind, previous, current, threshold }`：`kind` 类别在计算变动幅度时发生 `u128` 乘法溢出，按安全原则拦截。
///
/// 当一次判定同时命中多条规则时，[`Verdict::Block`] 中的原因按固定顺序输出：
/// 1. [`BlockReason::FetchFailed`]（抓取失败时短路，仅返回该项）；
/// 2. [`BlockReason::MappingFailed`]；
/// 3. [`BlockReason::MissingPrice`]（缺少新价时不再检查零价与旧价对比）；
/// 4. [`BlockReason::UnsupportedCurrency`]、[`BlockReason::ZeroPrice`]（按 `Input`、`CachedInput`、`Output` 顺序）；
/// 5. 逐类与旧价对比（按 `Input`、`CachedInput`、`Output` 顺序，每类最多输出以下之一）：
///    [`BlockReason::CurrencyMismatch`]、[`BlockReason::ZeroPreviousPrice`]、
///    [`BlockReason::PriceChange`] 或 [`BlockReason::PriceChangeOverflow`]。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockReason {
    FetchFailed,
    MappingFailed,
    MissingPrice,
    ZeroPrice {
        kind: PriceKind,
    },
    CurrencyMismatch {
        kind: PriceKind,
        previous: Currency,
        current: Currency,
    },
    ZeroPreviousPrice {
        kind: PriceKind,
        current: u64,
    },
    PriceChange {
        kind: PriceKind,
        previous: u64,
        current: u64,
        threshold: ChangeThreshold,
    },
    PriceChangeOverflow {
        kind: PriceKind,
        previous: u64,
        current: u64,
        threshold: ChangeThreshold,
    },
    UnsupportedCurrency {
        kind: PriceKind,
        currency: Currency,
    },
}

impl std::fmt::Display for BlockReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (prefix, kind) = match *self {
            Self::FetchFailed => return f.write_str("fetch_failed"),
            Self::MappingFailed => return f.write_str("mapping_failed"),
            Self::MissingPrice => return f.write_str("missing_price"),
            Self::ZeroPrice { kind } => ("zero_price", kind),
            Self::UnsupportedCurrency { kind, .. } => ("unsupported_currency", kind),
            Self::CurrencyMismatch { kind, .. } => ("currency_mismatch", kind),
            Self::ZeroPreviousPrice { kind, .. } => ("zero_previous_price", kind),
            Self::PriceChange { kind, .. } => ("price_change", kind),
            Self::PriceChangeOverflow { kind, .. } => ("price_change_overflow", kind),
        };
        write!(f, "{prefix}:{}", kind.label())
    }
}

impl BlockReason {
    /// 返回稳定的文字编码，用于结构化日志与待确认队列：`fetch_failed`、`mapping_failed`、`missing_price`，以及带单价类别的 `zero_price:<类别>`、`unsupported_currency:<类别>`、`currency_mismatch:<类别>`、`zero_previous_price:<类别>`、`price_change:<类别>`、`price_change_overflow:<类别>`；类别为 `input`、`cached_input`、`output`。
    ///
    /// 编码不得含逗号（待确认队列用逗号拼接存储再还原）；`Display` 给出同样的文字且不分配。
    #[must_use]
    pub fn code(&self) -> String {
        self.to_string()
    }
}

/// 异常检测判定结论。
///
/// - `Pass`：所有检查规则均通过。
/// - `Block(Vec<BlockReason>)`：命中至少一条拦截规则，应沿用旧价；列表非空且顺序固定。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    Block(Vec<BlockReason>),
}

impl Verdict {
    /// 返回是否通过全部异常检测规则。
    #[must_use]
    pub const fn is_pass(&self) -> bool {
        matches!(self, Self::Pass)
    }

    /// 返回拦截原因切片；通过时为空切片。
    #[must_use]
    pub fn reasons(&self) -> &[BlockReason] {
        match self {
            Self::Pass => &[],
            Self::Block(reasons) => reasons,
        }
    }
}

/// 根据输入事实执行异常检测，返回通过或带固定顺序拦截原因的结论。
#[must_use]
pub fn evaluate(input: &GuardInput) -> Verdict {
    if input.fetch == FetchStatus::Failed {
        return Verdict::Block(vec![BlockReason::FetchFailed]);
    }

    let mut reasons = Vec::new();

    if input.mapping == MappingStatus::Failed {
        reasons.push(BlockReason::MappingFailed);
    }

    let Some(current) = input.current else {
        reasons.push(BlockReason::MissingPrice);
        return Verdict::Block(reasons);
    };

    for kind in PriceKind::ALL {
        let price = kind.extract(current);
        match price.currency {
            Currency::Usd | Currency::Cny => {}
            currency => reasons.push(BlockReason::UnsupportedCurrency { kind, currency }),
        }
        if price.minor_units == 0 && !is_missing_cached(kind, input.previous) {
            reasons.push(BlockReason::ZeroPrice { kind });
        }
    }

    if let Some(previous) = input.previous {
        for kind in PriceKind::ALL {
            if let Some(reason) = compare_unit(
                kind,
                kind.extract(previous),
                kind.extract(current),
                input.threshold,
            ) {
                reasons.push(reason);
            }
        }
    }

    if reasons.is_empty() {
        Verdict::Pass
    } else {
        Verdict::Block(reasons)
    }
}

fn is_missing_cached(kind: PriceKind, previous: Option<TokenPrices>) -> bool {
    kind == PriceKind::CachedInput && previous.is_none_or(|p| p.cached_input.minor_units == 0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RatioCheck {
    Within,
    Exceeded,
    Overflow,
}

fn compare_unit(
    kind: PriceKind,
    previous: Money,
    current: Money,
    threshold: ChangeThreshold,
) -> Option<BlockReason> {
    if previous.currency != current.currency {
        return Some(BlockReason::CurrencyMismatch {
            kind,
            previous: previous.currency,
            current: current.currency,
        });
    }
    if current.minor_units == 0 {
        return None;
    }
    if previous.minor_units == 0 {
        return Some(BlockReason::ZeroPreviousPrice {
            kind,
            current: current.minor_units,
        });
    }
    let ratio = check_change_ratio(
        u128::from(previous.minor_units),
        u128::from(current.minor_units),
        u128::from(threshold.as_percent()),
    );
    ratio_to_reason(
        ratio,
        kind,
        previous.minor_units,
        current.minor_units,
        threshold,
    )
}

const fn check_change_ratio(previous: u128, current: u128, threshold_percent: u128) -> RatioCheck {
    let Some(lhs) = current.abs_diff(previous).checked_mul(PERCENT_SCALE) else {
        return RatioCheck::Overflow;
    };
    let Some(rhs) = previous.checked_mul(threshold_percent) else {
        return RatioCheck::Overflow;
    };
    if lhs >= rhs {
        RatioCheck::Exceeded
    } else {
        RatioCheck::Within
    }
}

const fn ratio_to_reason(
    ratio: RatioCheck,
    kind: PriceKind,
    previous: u64,
    current: u64,
    threshold: ChangeThreshold,
) -> Option<BlockReason> {
    match ratio {
        RatioCheck::Within => None,
        RatioCheck::Exceeded => Some(BlockReason::PriceChange {
            kind,
            previous,
            current,
            threshold,
        }),
        RatioCheck::Overflow => Some(BlockReason::PriceChangeOverflow {
            kind,
            previous,
            current,
            threshold,
        }),
    }
}
