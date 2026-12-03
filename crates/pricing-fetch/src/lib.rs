//! 与具体平台无关的定时抓取框架。
//!
//! 本 crate 提供抓取源、版本写入端、失败出口与可注入时间源的抽象，以及单次运行与固定间隔调度：
//! - 抓取成功时逐键比对当前生效版本，仅在有变动时写入新版本；
//! - 抓取失败、解析失败或写入失败时不再继续写入，并把明确原因交给失败出口；
//! - 定时调度按首次锚点与固定间隔推进触发时刻，不因单轮耗时或抖动漂移，单轮失败不终止后续轮次，收到停止信号后立即结束。

mod ports;
mod runner;
mod types;

#[cfg(test)]
mod tests;

pub use ports::{FailureSink, FetchSource, RecordingFailureSink, Timer, VersionSink};
pub use runner::{
    run_once, run_scheduled, stop_channel, ScheduleError, ScheduleReport, StopController,
    StopSignal,
};
pub use types::{
    ConfigError, FailureReason, FetchFailure, FetchInterval, RunOutcome, SourceError, SourceId,
};
