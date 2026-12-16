use std::future::Future;
use std::num::NonZeroUsize;
use std::task::Poll;

use kernel::model::UnixMillis;
use kernel::ports::Clock;
use tokio::sync::watch;

use crate::{
    FailureReason, FailureSink, FetchFailure, FetchInterval, FetchSource, RunOutcome, SourceId,
    Timer, VersionSink,
};

/// 定时调度停止控制器。调用 [`Self::stop`] 或释放控制器后，对应的 [`StopSignal`] 立即生效。
#[derive(Debug)]
pub struct StopController {
    tx: watch::Sender<bool>,
}

impl StopController {
    /// 发出停止信号。重复调用幂等。
    pub fn stop(&self) {
        let _ = self.tx.send_replace(true);
    }
}

impl Drop for StopController {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 定时调度停止信号，可克隆并传入 [`run_scheduled`]。
#[derive(Debug, Clone)]
pub struct StopSignal {
    rx: watch::Receiver<bool>,
}

impl StopSignal {
    /// 返回当前是否已收到停止信号。
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        *self.rx.borrow()
    }

    /// 异步等待直到收到停止信号。
    pub async fn stopped(&self) {
        let mut rx = self.rx.clone();
        let _ = rx.wait_for(|&stopped| stopped).await;
    }
}

/// 创建一对停止控制器与停止信号。
#[must_use]
pub fn stop_channel() -> (StopController, StopSignal) {
    let (tx, rx) = watch::channel(false);
    (StopController { tx }, StopSignal { rx })
}

/// 定时调度异常中止的原因。
///
/// `ClockOverflow` 表示计算下一次计划触发时刻时发生 `UnixMillis` 溢出，携带上次计划时刻 `scheduled_at` 与调度间隔 `interval`。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ScheduleError {
    #[error("下次触发时刻溢出：{}+{} ms", scheduled_at.0, interval.as_millis())]
    ClockOverflow {
        scheduled_at: UnixMillis,
        interval: FetchInterval,
    },
}

/// 定时调度结束时的轮次统计。
#[non_exhaustive]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleReport {
    /// 已完成的总轮次。
    pub runs: u64,
    /// 成功且写入了新版本的轮次。
    pub written_runs: u64,
    /// 成功但无变动的轮次。
    pub unchanged_runs: u64,
    /// 失败并已转交给失败出口的轮次。
    pub failed_runs: u64,
}

impl ScheduleReport {
    fn record(&mut self, outcome: RunOutcome) {
        self.runs = self.runs.saturating_add(1);
        match outcome {
            RunOutcome::Written { .. } => self.written_runs = self.written_runs.saturating_add(1),
            RunOutcome::Unchanged { .. } => {
                self.unchanged_runs = self.unchanged_runs.saturating_add(1);
            }
            RunOutcome::Failed => self.failed_runs = self.failed_runs.saturating_add(1),
        }
    }
}

async fn report_failure<E, Fail: FailureSink<E>>(
    failure_sink: &Fail,
    source: &SourceId,
    at: UnixMillis,
    reason: FailureReason<E>,
) -> RunOutcome {
    let failure = FetchFailure::new(source.clone(), at, reason);
    failure_sink.report(failure).await;
    RunOutcome::Failed
}

/// 执行单次抓取、比对与按需写入。
///
/// 先通过 `clock` 记录本次运行时刻，再向 `source` 拉取并解析结果：
/// - 抓取或解析失败时，不访问 `sink`，把明确原因交给 `failure_sink` 并返回 [`RunOutcome::Failed`]；
/// - 全部条目与当前生效版本比对通过后，仅写入发生变动的条目；无变动时不写入并返回 [`RunOutcome::Unchanged`]；
/// - 读取当前生效版本或写入新版本失败时，把存储错误交给 `failure_sink` 并返回 [`RunOutcome::Failed`]。
pub async fn run_once<Src, Sink, Fail, Clk>(
    source: &Src,
    sink: &Sink,
    failure_sink: &Fail,
    clock: &Clk,
) -> RunOutcome
where
    Src: FetchSource,
    Sink: VersionSink<Src::Key, Src::Value>,
    Fail: FailureSink<Sink::Error>,
    Clk: Clock,
{
    let at = clock.now();
    let records = match source.fetch().await {
        Ok(records) => records,
        Err(error) => {
            return report_failure(failure_sink, source.id(), at, FailureReason::from(error)).await;
        }
    };

    let mut changed = Vec::new();
    let mut unchanged = 0_usize;
    for (key, value) in records {
        let current = match sink.current(&key, at).await {
            Ok(current) => current,
            Err(error) => {
                return report_failure(failure_sink, source.id(), at, FailureReason::Store(error))
                    .await;
            }
        };
        if current.as_ref() == Some(&value) {
            unchanged += 1;
        } else {
            changed.push((key, value));
        }
    }

    let Some(written) = NonZeroUsize::new(changed.len()) else {
        return RunOutcome::Unchanged { checked: unchanged };
    };

    for (key, value) in changed {
        if let Err(error) = sink.write(key, value, at).await {
            return report_failure(failure_sink, source.id(), at, FailureReason::Store(error))
                .await;
        }
    }

    RunOutcome::Written { written, unchanged }
}

/// 按固定间隔循环执行 [`run_once`]，直到收到停止信号或时钟溢出。
///
/// 首次启动若未停止则立即执行第一轮，并以首次时刻为锚点按 `interval` 的整数倍推进后续计划触发时刻，避免单轮耗时或定时器抖动导致长期漂移。单轮超时跨越多个间隔时，直接对齐到当前时刻之后的下一个网格点。单轮失败会交给 `failure_sink` 且不终止后续轮次。
///
/// # Errors
///
/// 计算下一次计划触发时刻发生 `UnixMillis` 溢出时返回 [`ScheduleError::ClockOverflow`]。
pub async fn run_scheduled<Src, Sink, Fail, Tmr>(
    source: &Src,
    sink: &Sink,
    failure_sink: &Fail,
    timer: &Tmr,
    interval: FetchInterval,
    stop: &StopSignal,
) -> Result<ScheduleReport, ScheduleError>
where
    Src: FetchSource,
    Sink: VersionSink<Src::Key, Src::Value>,
    Fail: FailureSink<Sink::Error>,
    Tmr: Timer,
{
    let mut report = ScheduleReport::default();
    let mut next_scheduled: Option<UnixMillis> = None;

    while !stop.is_stopped() {
        let scheduled_at = next_scheduled.unwrap_or_else(|| timer.now());
        let outcome = run_once(source, sink, failure_sink, timer).await;
        report.record(outcome);
        if stop.is_stopped() {
            break;
        }
        let Some(next_at) = next_deadline(scheduled_at, timer.now(), interval) else {
            return Err(ScheduleError::ClockOverflow {
                scheduled_at,
                interval,
            });
        };
        match wait_or_stop(timer.sleep_until(next_at), stop.stopped()).await {
            WaitOutcome::Elapsed => next_scheduled = Some(next_at),
            WaitOutcome::Stopped => break,
        }
    }

    Ok(report)
}

enum WaitOutcome {
    Elapsed,
    Stopped,
}

async fn wait_or_stop<W, S>(wait: W, stop: S) -> WaitOutcome
where
    W: Future<Output = ()>,
    S: Future<Output = ()>,
{
    let mut wait = std::pin::pin!(wait);
    let mut stop = std::pin::pin!(stop);
    std::future::poll_fn(|cx| {
        if stop.as_mut().poll(cx).is_ready() {
            return Poll::Ready(WaitOutcome::Stopped);
        }
        if wait.as_mut().poll(cx).is_ready() {
            return Poll::Ready(WaitOutcome::Elapsed);
        }
        Poll::Pending
    })
    .await
}

pub(crate) fn next_deadline(
    scheduled_at: UnixMillis,
    now: UnixMillis,
    interval: FetchInterval,
) -> Option<UnixMillis> {
    let step = interval.as_millis();
    let steps = now.0.saturating_sub(scheduled_at.0).div_ceil(step).max(1);
    let delta = steps.checked_mul(step)?;
    scheduled_at.0.checked_add(delta).map(UnixMillis::new)
}
