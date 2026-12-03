use std::fmt;
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;

use kernel::model::UnixMillis;

/// 抓取框架配置校验失败的原因。
///
/// `ZeroInterval` 是调度间隔为 0。`EmptySourceId` 是抓取源标识为空或只含空白字符。`NulInSourceId` 是抓取源标识包含空字符。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("调度间隔不能为 0")]
    ZeroInterval,
    #[error("抓取源标识不能为空")]
    EmptySourceId,
    #[error("抓取源标识不能包含空字符")]
    NulInSourceId,
}

/// 定时抓取间隔，保证严格大于 0 毫秒。
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FetchInterval(NonZeroU64);

impl FetchInterval {
    /// 以毫秒构造调度间隔。
    ///
    /// # Errors
    ///
    /// `millis` 为 0 时返回 [`ConfigError::ZeroInterval`]。
    pub fn from_millis(millis: u64) -> Result<Self, ConfigError> {
        NonZeroU64::new(millis)
            .map(Self)
            .ok_or(ConfigError::ZeroInterval)
    }

    /// 返回毫秒数。
    #[must_use]
    pub const fn as_millis(self) -> u64 {
        self.0.get()
    }

    /// 转换为标准库 [`Duration`]。
    #[must_use]
    pub const fn as_duration(self) -> Duration {
        Duration::from_millis(self.0.get())
    }
}

/// 抓取源标识，保证非空、非纯空白且不含空字符。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceId(String);

impl SourceId {
    /// 校验并构造抓取源标识。
    ///
    /// # Errors
    ///
    /// 包含空字符时返回 [`ConfigError::NulInSourceId`]；为空或仅含空白字符时返回 [`ConfigError::EmptySourceId`]。
    pub fn new(value: impl Into<String>) -> Result<Self, ConfigError> {
        let value = value.into();
        if value.contains('\0') {
            return Err(ConfigError::NulInSourceId);
        }
        if value.trim().is_empty() {
            return Err(ConfigError::EmptySourceId);
        }
        Ok(Self(value))
    }

    /// 返回底层字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SourceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// 抓取源单次执行失败的原因。
///
/// `Fetch` 是拉取远端公开页面或接口失败。`Parse` 是解析远端数据失败，包括遇到未知或会被丢弃的字段。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SourceError {
    #[error("抓取失败：{0}")]
    Fetch(String),
    #[error("解析失败：{0}")]
    Parse(String),
}

/// 交给失败出口的具体失败原因。
///
/// `Source` 是拉取或解析远端数据失败，携带原始 [`SourceError`]。`Store` 是写入端读取当前版本或写入新版本失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FailureReason<E> {
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error("写入失败：{0}")]
    Store(#[source] E),
}

/// 单次运行失败后转交给失败出口的完整记录。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchFailure<E> {
    /// 产生失败的抓取源标识。
    pub source: SourceId,
    /// 本次运行开始时的 UTC 毫秒时刻。
    pub at: UnixMillis,
    /// 具体失败原因。
    pub reason: FailureReason<E>,
}

impl<E> FetchFailure<E> {
    /// 构造一次抓取失败记录。
    #[must_use]
    pub const fn new(source: SourceId, at: UnixMillis, reason: FailureReason<E>) -> Self {
        Self { source, at, reason }
    }
}

/// 单次抓取运行的结局。
///
/// `Written` 表示抓取成功且写入了至少一条变动版本，`written` 保证大于 0，`unchanged` 为与当前生效版本一致而跳过的条数。
/// `Unchanged` 表示抓取成功但未写入，`checked` 为本次比对的条目数。
/// `Failed` 表示抓取、解析或写入失败，具体原因已交给失败出口。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOutcome {
    Written {
        written: NonZeroUsize,
        unchanged: usize,
    },
    Unchanged {
        checked: usize,
    },
    Failed,
}
