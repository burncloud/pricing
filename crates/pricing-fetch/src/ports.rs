use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Mutex, PoisonError};

use kernel::model::UnixMillis;
use kernel::ports::Clock;

use crate::{FetchFailure, SourceError, SourceId};

/// 平台无关的抓取源抽象。
///
/// 每次调用 [`Self::fetch`] 抓取并解析一份当前结果；遇到网络或接口失败返回 [`SourceError::Fetch`]，遇到格式错误、未知字段或非法数值返回 [`SourceError::Parse`]。
pub trait FetchSource: Send + Sync {
    /// 用于在写入端查询当前生效版本的键。
    type Key: Ord + Send + Sync;
    /// 与当前生效版本做等价比对的解析结果值。
    type Value: PartialEq + Send + Sync;

    /// 返回当前抓取源标识。
    fn id(&self) -> &SourceId;

    /// 抓取并解析一次当前数据。
    ///
    /// # Errors
    ///
    /// 拉取失败返回 [`SourceError::Fetch`]，解析失败返回 [`SourceError::Parse`]。
    fn fetch(
        &self,
    ) -> impl Future<Output = Result<BTreeMap<Self::Key, Self::Value>, SourceError>> + Send;
}

/// 版本写入端抽象。
///
/// 框架先调用 [`Self::current`] 取得当前生效值并与抓取结果比对，仅在尚无生效版本或值发生变化时调用 [`Self::write`]。
pub trait VersionSink<K, V>: Send + Sync {
    /// 写入端错误类型。
    type Error: Send;

    /// 查询 `key` 在 `at` 时刻当前生效的值。尚无生效版本时返回 `Ok(None)`。
    ///
    /// # Errors
    ///
    /// 读取当前生效版本失败时返回 `Self::Error`。
    fn current(
        &self,
        key: &K,
        at: UnixMillis,
    ) -> impl Future<Output = Result<Option<V>, Self::Error>> + Send;

    /// 为 `key` 在 `effective_at` 时刻写入新版本。
    ///
    /// # Errors
    ///
    /// 写入新版本失败时返回 `Self::Error`。
    fn write(
        &self,
        key: K,
        value: V,
        effective_at: UnixMillis,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// 失败出口抽象，供后续异常检测与告警模块实现。
pub trait FailureSink<E>: Send + Sync {
    /// 接收一次抓取、解析或写入失败记录。
    fn report(&self, failure: FetchFailure<E>) -> impl Future<Output = ()> + Send;
}

/// 定时调度依赖的时间来源与等待抽象。
///
/// 复用 `kernel::ports::Clock` 提供当前 UTC 毫秒时刻，并注入可等待至目标时刻的能力，便于离线测试用假时钟驱动。
pub trait Timer: Clock + Send + Sync {
    /// 等待直到当前时刻到达或超过 `deadline`。
    fn sleep_until(&self, deadline: UnixMillis) -> impl Future<Output = ()> + Send;
}

/// [`FailureSink`] 的内存测试替身，按接收顺序记录全部失败。
#[derive(Debug)]
pub struct RecordingFailureSink<E> {
    failures: Mutex<Vec<FetchFailure<E>>>,
}

impl<E> Default for RecordingFailureSink<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> RecordingFailureSink<E> {
    /// 创建一个空的失败记录器。
    #[must_use]
    pub const fn new() -> Self {
        Self {
            failures: Mutex::new(Vec::new()),
        }
    }

    /// 取出已记录的全部失败并清空内部缓存。
    #[must_use]
    pub fn take(&self) -> Vec<FetchFailure<E>> {
        let mut guard = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
        std::mem::take(&mut *guard)
    }
}

impl<E: Send> FailureSink<E> for RecordingFailureSink<E> {
    fn report(&self, failure: FetchFailure<E>) -> impl Future<Output = ()> + Send {
        let mut guard = self.failures.lock().unwrap_or_else(PoisonError::into_inner);
        guard.push(failure);
        std::future::ready(())
    }
}
