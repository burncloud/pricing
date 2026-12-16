//! `OpenAI` 官网价格页适配。
//!
//! 将 `OpenAI` 官网价格页（`Markdown` 版本）解析为有序的 `BTreeMap<OpenAiModelKey, OpenAiTokenPrices>`，
//! 并实现 `pricing-fetch` 的 [`FetchSource`] 与对接 `billing::ports::PriceVersions` 的 [`OfficialPriceSink`]：
//! - 金额以美元每百万 token 的整数纳单位保存，不使用浮点；
//! - 未知列、缺列、未知计价单位、零或负单价、重复模型均返回错误，不静默丢弃；
//! - 网络拉取与纯函数解析分离，测试仅使用离线官网真实快照。

use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{OfficialPriceVersion, OfficialPriceVersionId, TokenPrices, VersionOrigin};
use billing::ports::PriceVersions;
use kernel::model::{Currency, ModelId, Money, PlatformId, UnixMillis};
use pricing_fetch::{FetchSource, SourceError, SourceId, VersionSink};

mod parser;

pub use parser::{parse_official_pricing, ParseError};

/// `OpenAI` 官网价写入存储时使用的平台标识。
pub const OPENAI_PLATFORM_ID: &str = "openai";
/// `OpenAI` 官网价抓取源的默认标识。
pub const OPENAI_SOURCE_ID: &str = "openai-official";
/// `OpenAI` 官方 API 价格文档的 `Markdown` 入口地址。
pub const OPENAI_PRICING_URL: &str = "https://developers.openai.com/api/docs/pricing.md";

/// `OpenAI` 适配器的模型键与写入配置校验错误。
///
/// `EmptyModelKey` 模型键为空；`InvalidModelKey` 含 ASCII 字母、数字、`-`、`.`、`_` 之外的字符；
/// `EmptyOrigin` 来源标识为空或纯空白；`NulInOrigin` 来源标识包含空字符。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("模型键不能为空")]
    EmptyModelKey,
    #[error("模型键包含非法字符")]
    InvalidModelKey,
    #[error("版本来源标识不能为空")]
    EmptyOrigin,
    #[error("版本来源标识不能包含空字符")]
    NulInOrigin,
}
/// `OpenAI` 官网价格表中的有序模型键，可用于 `BTreeMap` 排序并精确映射为 `ModelId`。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OpenAiModelKey(String);
impl OpenAiModelKey {
    /// 校验并构造 `OpenAI` 模型键。
    ///
    /// # Errors
    ///
    /// 为空返回 [`ConfigError::EmptyModelKey`]；含非法字符返回 [`ConfigError::InvalidModelKey`]。
    pub fn new(value: impl Into<String>) -> Result<Self, ConfigError> {
        let value = value.into();
        if value.is_empty() {
            return Err(ConfigError::EmptyModelKey);
        }
        let ok = |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_');
        if !value.bytes().all(ok) {
            return Err(ConfigError::InvalidModelKey);
        }
        Ok(Self(value))
    }
    /// 返回底层模型名切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
    /// 转换为 `kernel::model::ModelId`。
    #[must_use]
    pub fn to_model_id(&self) -> ModelId {
        ModelId::new(self.0.clone())
    }
}
impl fmt::Display for OpenAiModelKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
/// 将 `OpenAiTokenPrices` 转换为 `TokenPrices` 失败的原因。`UnsupportedCategories` 含扩展单价；`MixedCurrency` 币种不一致。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum LossyPriceError {
    #[error("包含 TokenPrices 无法无损表达的长上下文或缓存写入单价")]
    UnsupportedCategories,
    #[error("同一模型各单价类别的币种不一致")]
    MixedCurrency,
    /// 单价含未知币种。
    #[error("不支持的单价币种：{0:?}")]
    UnsupportedCurrency(Currency),
}
fn validate_currencies(prices: TokenPrices) -> Result<(), LossyPriceError> {
    for price in [prices.input, prices.cached_input, prices.output] {
        match price.currency {
            Currency::Usd | Currency::Cny => {}
            other => return Err(LossyPriceError::UnsupportedCurrency(other)),
        }
    }
    let currency = prices.input.currency;
    if prices.cached_input.currency != currency || prices.output.currency != currency {
        return Err(LossyPriceError::MixedCurrency);
    }
    Ok(())
}
/// 单个上下文档位下的各类 token 单价（每百万 token，纳单位）。
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ContextTokenPrices {
    /// 不含缓存命中的输入 token 单价。
    pub input: Money,
    /// 命中缓存的输入 token 单价；官网标注 `-` 时为 `None`。
    pub cached_input: Option<Money>,
    /// 输出 token 单价。
    pub output: Money,
    /// 30 分钟提示缓存写入单价；官网未列出或标注 `-` 时为 `None`。
    pub cache_write_30m: Option<Money>,
    /// 12 小时提示缓存写入单价；官网未列出或标注 `-` 时为 `None`。
    pub cache_write_12h: Option<Money>,
}
impl ContextTokenPrices {
    /// 构造单上下文档位的 token 单价集合。
    #[must_use]
    pub const fn new(
        input: Money,
        cached_input: Option<Money>,
        output: Money,
        write_half_hour: Option<Money>,
        write_twelve_hour: Option<Money>,
    ) -> Self {
        Self {
            input,
            cached_input,
            output,
            cache_write_30m: write_half_hour,
            cache_write_12h: write_twelve_hour,
        }
    }
}
/// `OpenAI` 官网标准档位下的模型 token 单价。
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct OpenAiTokenPrices {
    /// 默认或短上下文（≤272K 输入 token）的 token 单价。
    pub standard: ContextTokenPrices,
    /// 长上下文（>272K 输入 token）的 token 单价；不分档位时为 `None`。
    pub long_context: Option<ContextTokenPrices>,
}
impl OpenAiTokenPrices {
    /// 构造模型的官网 token 单价。
    #[must_use]
    pub const fn new(
        standard: ContextTokenPrices,
        long_context: Option<ContextTokenPrices>,
    ) -> Self {
        Self {
            standard,
            long_context,
        }
    }
    /// 无损转换为 `billing::model::TokenPrices`，`cached_input` 为 `None` 时按约定写入 0 纳单位，表示没有缓存价，下游按输入价计费（T-0068）。
    ///
    /// # Errors
    ///
    /// 含长上下文或缓存写入单价返回 [`LossyPriceError::UnsupportedCategories`]；币种不一致返回 [`LossyPriceError::MixedCurrency`]。
    /// 单价含未知币种返回 [`LossyPriceError::UnsupportedCurrency`]。
    pub fn to_token_prices(&self) -> Result<TokenPrices, LossyPriceError> {
        let s = self.standard;
        if self.long_context.is_some() || s.cache_write_30m.is_some() || s.cache_write_12h.is_some()
        {
            return Err(LossyPriceError::UnsupportedCategories);
        }
        let currency = s.input.currency;
        let zero = Money::new(currency, 0);
        let cached_input = s.cached_input.unwrap_or(zero);
        let prices = TokenPrices::new(s.input, cached_input, s.output);
        validate_currencies(prices)?;
        Ok(prices)
    }
}
/// `OpenAI` 官网价抓取源，注入页面拉取函数并实现 [`FetchSource`]。
#[derive(Debug)]
pub struct OpenAiPricingSource<F> {
    id: SourceId,
    fetcher: F,
}
impl<F> OpenAiPricingSource<F> {
    /// 使用抓取源标识与页面拉取函数构造 `OpenAI` 官网价抓取源。
    #[must_use]
    pub const fn new(id: SourceId, fetcher: F) -> Self {
        Self { id, fetcher }
    }
}
impl<F, Fut> FetchSource for OpenAiPricingSource<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: Future<Output = Result<String, String>> + Send,
{
    type Key = OpenAiModelKey;
    type Value = OpenAiTokenPrices;
    fn id(&self) -> &SourceId {
        &self.id
    }
    fn fetch(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<Self::Key, Self::Value>, SourceError>> + Send {
        let fut = (self.fetcher)();
        async move {
            let fetched = fut.await;
            let raw = fetched.map_err(SourceError::Fetch)?;
            let parsed = parse_official_pricing(&raw);
            parsed.map_err(|err| SourceError::Parse(err.to_string()))
        }
    }
}
/// 官网价写入端失败原因。`Lossy` 为包含 `TokenPrices` 无法无损承载的单价类别；`Store` 为底层存储失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OfficialSinkError<E: fmt::Debug> {
    #[error("模型 {0} 包含无法无损写入的官网单价类别：{1}")]
    Lossy(OpenAiModelKey, #[source] LossyPriceError),
    #[error("官网价版本存储失败：{0:?}")]
    Store(PriceVersionError<E>),
}
/// 对接 `billing::ports::PriceVersions` 的 `OpenAI` 官网价 [`VersionSink`] 适配器，可直接包装 `PostgresPriceVersions`。
#[derive(Debug, Clone)]
pub struct OfficialPriceSink<S> {
    store: S,
    platform: PlatformId,
    origin: VersionOrigin,
}
impl<S> OfficialPriceSink<S> {
    /// 校验版本来源并构造官网价版本写入适配器。
    ///
    /// # Errors
    ///
    /// `origin` 含空字符返回 [`ConfigError::NulInOrigin`]；为空或仅空白返回 [`ConfigError::EmptyOrigin`]。
    pub fn new(store: S, origin: VersionOrigin) -> Result<Self, ConfigError> {
        if origin.0.contains('\0') {
            return Err(ConfigError::NulInOrigin);
        }
        if origin.0.trim().is_empty() {
            return Err(ConfigError::EmptyOrigin);
        }
        Ok(Self {
            store,
            platform: PlatformId::new(OPENAI_PLATFORM_ID.to_owned()),
            origin,
        })
    }
    /// 返回底层版本存储的只读引用。
    #[must_use]
    pub const fn store(&self) -> &S {
        &self.store
    }
}
impl<S> VersionSink<OpenAiModelKey, OpenAiTokenPrices> for OfficialPriceSink<S>
where
    S: PriceVersions + Send + Sync,
    S::Error: fmt::Debug + Send,
{
    type Error = OfficialSinkError<S::Error>;
    fn current(
        &self,
        key: &OpenAiModelKey,
        at: UnixMillis,
    ) -> impl Future<Output = Result<Option<OpenAiTokenPrices>, Self::Error>> + Send {
        let key = key.clone();
        async move {
            let model = key.to_model_id();
            match self.store.official_at(&self.platform, &model, at).await {
                Ok(v) => {
                    let p = v.prices;
                    validate_currencies(p).map_err(|err| OfficialSinkError::Lossy(key, err))?;
                    let cached = (p.cached_input.minor_units > 0).then_some(p.cached_input);
                    let std_ctx = ContextTokenPrices::new(p.input, cached, p.output, None, None);
                    Ok(Some(OpenAiTokenPrices::new(std_ctx, None)))
                }
                Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => {
                    Ok(None)
                }
                Err(error) => Err(OfficialSinkError::Store(error)),
            }
        }
    }
    fn write(
        &self,
        key: OpenAiModelKey,
        value: OpenAiTokenPrices,
        effective_at: UnixMillis,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send {
        let checked = value.to_token_prices();
        async move {
            let prices = match checked {
                Ok(prices) => prices,
                Err(source) => return Err(OfficialSinkError::Lossy(key, source)),
            };
            let id = format!("{}:{}:{}", self.platform.0, key.as_str(), effective_at.0);
            let version = OfficialPriceVersion::new(
                OfficialPriceVersionId::new(id),
                self.platform.clone(),
                key.to_model_id(),
                prices,
                effective_at,
                self.origin.clone(),
            );
            let res = self.store.insert_official(version).await;
            res.map_err(OfficialSinkError::Store)
        }
    }
}
