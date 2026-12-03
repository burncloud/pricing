use std::collections::{BTreeMap, VecDeque};
use std::future::{ready, Future};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kernel::model::UnixMillis;
use kernel::ports::Clock;
use tokio::sync::Notify;

use crate::runner::next_deadline;
use crate::{
    run_once, run_scheduled, stop_channel, ConfigError, FailureReason, FetchFailure, FetchInterval,
    FetchSource, RecordingFailureSink, RunOutcome, ScheduleError, ScheduleReport, SourceError,
    SourceId, StopController, StopSignal, Timer, VersionSink,
};

type Key = &'static str;
type Step = (Result<BTreeMap<Key, u64>, SourceError>, u64, bool);
type FailLog = RecordingFailureSink<StoreErr>;
type SchedRes = (Result<ScheduleReport, ScheduleError>, Sink, FailLog);

fn run(f: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("rt")
        .block_on(f);
}
fn ms(v: u64) -> UnixMillis {
    UnixMillis(v)
}
fn iv(v: u64) -> FetchInterval {
    FetchInterval::from_millis(v).expect("iv")
}
fn rep(runs: u64, written_runs: u64, unchanged_runs: u64, failed_runs: u64) -> ScheduleReport {
    ScheduleReport {
        runs,
        written_runs,
        unchanged_runs,
        failed_runs,
    }
}
fn frec(src: &str, at: u64, reason: FailureReason<StoreErr>) -> FetchFailure<StoreErr> {
    FetchFailure {
        source: SourceId::new(src).expect("id"),
        at: ms(at),
        reason,
    }
}
fn step(entries: &[(Key, u64)], work_ms: u64, stop: bool) -> Step {
    (Ok(entries.iter().copied().collect()), work_ms, stop)
}
fn fail_step(err: SourceError) -> Step {
    (Err(err), 0, false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("存储错误：{0}")]
struct StoreErr(&'static str);

struct Clk(
    Mutex<(u64, Vec<UnixMillis>, VecDeque<u64>)>,
    Option<Arc<Notify>>,
);

impl Clk {
    fn at(start: u64) -> Self {
        Self::new(start, &[], None)
    }
    fn new(start: u64, jitters: &[u64], entered: Option<Arc<Notify>>) -> Self {
        Self(
            Mutex::new((start, Vec::new(), jitters.iter().copied().collect())),
            entered,
        )
    }
    fn advance(&self, delta: u64) {
        self.0.lock().expect("clk").0 += delta;
    }
    fn deadlines(&self) -> Vec<UnixMillis> {
        self.0.lock().expect("clk").1.clone()
    }
}

impl Clock for Clk {
    fn now(&self) -> UnixMillis {
        ms(self.0.lock().expect("clk").0)
    }
}

impl Timer for Clk {
    fn sleep_until(&self, deadline: UnixMillis) -> impl Future<Output = ()> + Send {
        let mut s = self.0.lock().expect("clk");
        s.1.push(deadline);
        s.0 =
            s.0.max(deadline.0.saturating_add(s.2.pop_front().unwrap_or(0)));
        let entered = self.1.clone();
        drop(s);
        async move {
            if let Some(n) = entered {
                n.notify_one();
                std::future::pending::<()>().await;
            }
        }
    }
}

struct Src<'a>(
    SourceId,
    &'a Clk,
    Option<&'a StopController>,
    Mutex<(VecDeque<Step>, Vec<UnixMillis>)>,
);

impl<'a> Src<'a> {
    fn new(id: &str, clk: &'a Clk, ctrl: Option<&'a StopController>, steps: Vec<Step>) -> Self {
        let state = Mutex::new((steps.into_iter().collect(), Vec::new()));
        Self(SourceId::new(id).expect("id"), clk, ctrl, state)
    }
    fn run_times(&self) -> Vec<UnixMillis> {
        self.3.lock().expect("src").1.clone()
    }
}

impl FetchSource for Src<'_> {
    type Key = Key;
    type Value = u64;

    fn id(&self) -> &SourceId {
        &self.0
    }
    fn fetch(&self) -> impl Future<Output = Result<BTreeMap<Key, u64>, SourceError>> + Send {
        let mut s = self.3.lock().expect("src");
        s.1.push(self.1.now());
        let (result, work_ms, stop) = s.0.pop_front().expect("step");
        drop(s);
        self.1.advance(work_ms);
        if stop {
            self.2.expect("ctrl").stop();
        }
        ready(result)
    }
}

#[derive(Default)]
struct SinkData {
    latest: BTreeMap<Key, u64>,
    queries: Vec<(Key, UnixMillis)>,
    writes: Vec<(Key, u64, UnixMillis)>,
    fail_on: Option<(bool, Key)>,
}

#[derive(Default)]
struct Sink(Mutex<SinkData>);

impl Sink {
    fn seeded(initial: &[(Key, u64)], fail_on: Option<(bool, Key)>) -> Self {
        let data = SinkData {
            latest: initial.iter().copied().collect(),
            fail_on,
            ..SinkData::default()
        };
        Self(Mutex::new(data))
    }
    fn queries(&self) -> Vec<(Key, UnixMillis)> {
        self.0.lock().expect("sink").queries.clone()
    }
    fn writes(&self) -> Vec<(Key, u64, UnixMillis)> {
        self.0.lock().expect("sink").writes.clone()
    }
}

impl VersionSink<Key, u64> for Sink {
    type Error = StoreErr;

    fn current(
        &self,
        k: &Key,
        at: UnixMillis,
    ) -> impl Future<Output = Result<Option<u64>, StoreErr>> + Send {
        let mut s = self.0.lock().expect("sink");
        s.queries.push((*k, at));
        let res = if s.fail_on == Some((false, *k)) {
            Err(StoreErr("read"))
        } else {
            Ok(s.latest.get(k).copied())
        };
        ready(res)
    }
    fn write(
        &self,
        k: Key,
        v: u64,
        at: UnixMillis,
    ) -> impl Future<Output = Result<(), StoreErr>> + Send {
        let mut s = self.0.lock().expect("sink");
        if s.fail_on == Some((true, k)) {
            return ready(Err(StoreErr("write")));
        }
        s.latest.insert(k, v);
        s.writes.push((k, v, at));
        ready(Ok(()))
    }
}

async fn check_src_fail(id: &str, at: u64, err: SourceError, fail: FailLog) {
    let clk = Clk::at(at);
    let src = Src::new(id, &clk, None, vec![fail_step(err.clone())]);
    let sink = Sink::default();
    assert_eq!(run_once(&src, &sink, &fail, &clk).await, RunOutcome::Failed);
    assert_eq!((sink.queries(), sink.writes()), (vec![], vec![]));
    assert_eq!(fail.take(), [frec(id, at, FailureReason::Source(err))]);
    assert_eq!(fail.take(), []);
}

async fn sched(src: &Src<'_>, clk: &Clk, step_ms: u64, stop: &StopSignal) -> SchedRes {
    let (sink, fail) = (Sink::default(), FailLog::new());
    let res = run_scheduled(src, &sink, &fail, clk, iv(step_ms), stop).await;
    (res, sink, fail)
}

#[test]
fn config_rejects_invalid_interval_and_source_id() {
    use ConfigError::{EmptySourceId, NulInSourceId, ZeroInterval};
    assert_eq!(FetchInterval::from_millis(0), Err(ZeroInterval));
    assert_eq!(iv(250).as_millis(), 250);
    assert_eq!(iv(250).as_duration(), Duration::from_millis(250));
    assert_eq!(SourceId::new(""), Err(EmptySourceId));
    assert_eq!(SourceId::new(" \t\n"), Err(EmptySourceId));
    assert_eq!(SourceId::new("a\0b"), Err(NulInSourceId));
    assert_eq!(SourceId::new(" \0 "), Err(NulInSourceId));
    let id = SourceId::new("openai").expect("id");
    assert_eq!((id.as_str(), id.to_string().as_str()), ("openai", "openai"));
}

#[test]
fn run_once_writes_once_when_changed() {
    run(async {
        let clk = Clk::at(1_000);
        let (p1, p2, p3) = (1_500_000_000, 2_000_000_000, 500_000_000);
        let s1 = step(&[("gpt-5", p1)], 0, false);
        let s2 = step(&[("gpt-4o", p3), ("gpt-5", p2), ("new", 300)], 0, false);
        let src = Src::new("openai", &clk, None, vec![s1, s2]);
        let (sink, fail) = (Sink::seeded(&[("gpt-4o", p3)], None), FailLog::new());
        let w = |n, unchanged| RunOutcome::Written {
            written: NonZeroUsize::new(n).expect("nz"),
            unchanged,
        };
        assert_eq!(run_once(&src, &sink, &fail, &clk).await, w(1, 0));
        assert_eq!(sink.writes(), [("gpt-5", p1, ms(1_000))]);
        clk.advance(1_000);
        assert_eq!(run_once(&src, &sink, &fail, &clk).await, w(2, 1));
        let w_end = [
            ("gpt-5", p1, ms(1_000)),
            ("gpt-5", p2, ms(2_000)),
            ("new", 300, ms(2_000)),
        ];
        assert_eq!(sink.writes(), w_end);
        assert_eq!(fail.take(), []);
    });
}

#[test]
fn run_once_skips_write_when_unchanged() {
    run(async {
        let clk = Clk::at(3_000);
        let items = [("gpt-4o", 500_000_000), ("gpt-5", 1_500_000_000)];
        let src = Src::new("openai", &clk, None, vec![step(&items, 0, false)]);
        let (sink, fail) = (Sink::seeded(&items, None), FailLog::new());
        let out = run_once(&src, &sink, &fail, &clk).await;
        assert_eq!(out, RunOutcome::Unchanged { checked: 2 });
        let q = [("gpt-4o", ms(3_000)), ("gpt-5", ms(3_000))];
        assert_eq!(
            (sink.writes(), sink.queries(), fail.take()),
            (vec![], q.into(), vec![])
        );
    });
}

#[test]
fn run_once_fetch_failure_skips_write_and_reports_once() {
    let err = SourceError::Fetch("http 503".into());
    run(check_src_fail("openai", 5_000, err, FailLog::new()));
}

#[test]
fn run_once_parse_failure_skips_write_and_reports_once() {
    let err = SourceError::Parse("unknown field: tier".into());
    run(check_src_fail("anthropic", 6_000, err, FailLog::default()));
}

#[test]
fn run_once_store_failure_reports_once_and_preserves_atomicity_on_read_error() {
    run(async {
        let clk = Clk::at(7_000);
        let s1 = step(&[("a", 10), ("b", 20)], 0, false);
        let s2 = step(&[("a", 10)], 0, false);
        let src = Src::new("qiniu", &clk, None, vec![s1, s2]);
        let (rs, fail) = (Sink::seeded(&[], Some((false, "b"))), FailLog::new());
        assert_eq!(run_once(&src, &rs, &fail, &clk).await, RunOutcome::Failed);
        assert_eq!(rs.writes(), []);
        let er = frec("qiniu", 7_000, FailureReason::Store(StoreErr("read")));
        assert_eq!(fail.take(), [er]);
        let ws = Sink::seeded(&[], Some((true, "a")));
        clk.advance(500);
        assert_eq!(run_once(&src, &ws, &fail, &clk).await, RunOutcome::Failed);
        let ew = frec("qiniu", 7_500, FailureReason::Store(StoreErr("write")));
        assert_eq!(fail.take(), [ew]);
    });
}

#[test]
fn scheduled_triggers_n_times_at_fixed_intervals_without_drift() {
    run(async {
        let clk = Clk::new(10_000, &[40, 0, 0], None);
        let (ctrl, stop) = stop_channel();
        let steps = vec![
            step(&[("gpt-5", 100)], 300, false),
            step(&[("gpt-5", 100)], 700, false),
            step(&[("gpt-5", 200)], 100, false),
            step(&[("gpt-5", 200)], 0, true),
        ];
        let src = Src::new("openai", &clk, Some(&ctrl), steps);
        let (res, sink, fail) = sched(&src, &clk, 1_000, &stop).await;
        assert_eq!(res.expect("ok"), rep(4, 2, 2, 0));
        assert_eq!(clk.deadlines(), [ms(11_000), ms(12_000), ms(13_000)]);
        let ts = [ms(10_000), ms(11_040), ms(12_000), ms(13_000)];
        let ws = [("gpt-5", 100, ms(10_000)), ("gpt-5", 200, ms(12_000))];
        assert_eq!(
            (src.run_times(), sink.writes(), fail.take()),
            (ts.into(), ws.into(), vec![])
        );
    });
}

#[test]
fn scheduled_overrun_skips_missed_slots_and_next_deadline_edges() {
    for (s, n, iv_ms, want) in [
        (1_000, 1_000, 1_000, Some(2_000)),
        (1_000, 500, 1_000, Some(2_000)),
        (1_000, 1_350, 1_000, Some(2_000)),
        (1_000, 2_000, 1_000, Some(2_000)),
        (1_000, 3_400, 1_000, Some(4_000)),
        (4_000, 6_000, 1_000, Some(6_000)),
        (0, u64::MAX, 2, None),
    ] {
        assert_eq!(next_deadline(ms(s), ms(n), iv(iv_ms)), want.map(ms));
    }
    run(async {
        let clk = Clk::at(1_000);
        let (ctrl, stop) = stop_channel();
        let steps = vec![
            step(&[("m", 1)], 2_400, false),
            step(&[("m", 1)], 2_000, false),
            step(&[("m", 2)], 0, true),
        ];
        let src = Src::new("slow", &clk, Some(&ctrl), steps);
        let (res, _, _) = sched(&src, &clk, 1_000, &stop).await;
        assert_eq!(res.expect("ok"), rep(3, 2, 1, 0));
        assert_eq!(clk.deadlines(), [ms(4_000), ms(6_000)]);
    });
}

#[test]
fn scheduled_continues_after_round_failure() {
    run(async {
        let clk = Clk::at(10_000);
        let (ctrl, stop) = stop_channel();
        let fe = SourceError::Fetch("dns".into());
        let pe = SourceError::Parse("col".into());
        let p = 1_500_000_000;
        let steps = vec![
            fail_step(fe.clone()),
            fail_step(pe.clone()),
            step(&[("gpt-5", p)], 0, false),
            step(&[("gpt-5", p)], 0, true),
        ];
        let src = Src::new("openai", &clk, Some(&ctrl), steps);
        let (res, sink, fail) = sched(&src, &clk, 1_000, &stop).await;
        assert_eq!(res.expect("ok"), rep(4, 1, 1, 2));
        assert_eq!(clk.deadlines(), [ms(11_000), ms(12_000), ms(13_000)]);
        assert_eq!(sink.writes(), [("gpt-5", p, ms(12_000))]);
        let f1 = frec("openai", 10_000, FailureReason::Source(fe));
        let f2 = frec("openai", 11_000, FailureReason::Source(pe));
        assert_eq!(fail.take(), [f1, f2]);
    });
}

#[test]
fn scheduled_stops_on_signal_before_start_and_on_drop() {
    run(async {
        let clk = Clk::at(1_000);
        let (ctrl, stop) = stop_channel();
        assert!(!stop.is_stopped());
        ctrl.stop();
        assert!(stop.is_stopped());
        let src = Src::new("openai", &clk, None, vec![]);
        let (res, sink, fail) = sched(&src, &clk, 1_000, &stop).await;
        assert_eq!(res.expect("ok"), ScheduleReport::default());
        assert_eq!(src.run_times(), []);
        assert_eq!(sink.writes(), []);
        assert_eq!(clk.deadlines(), []);
        assert_eq!(fail.take(), []);
        let (ctrl2, stop2) = stop_channel();
        drop(ctrl2);
        assert!(stop2.is_stopped());
        stop2.stopped().await;
    });
}

#[test]
fn scheduled_stops_while_waiting_for_next_tick() {
    run(async {
        let entered = Arc::new(Notify::new());
        let clk = Clk::new(10_000, &[], Some(Arc::clone(&entered)));
        let (ctrl, stop) = stop_channel();
        let src = Src::new(
            "openai",
            &clk,
            None,
            vec![step(&[("gpt-5", 1_000)], 0, false)],
        );
        let stopper = tokio::spawn(async move {
            entered.notified().await;
            ctrl.stop();
        });
        let (res, sink, _) = sched(&src, &clk, 5_000, &stop).await;
        stopper.await.expect("join");
        assert_eq!(res.expect("ok"), rep(1, 1, 0, 0));
        assert_eq!(src.run_times(), [ms(10_000)]);
        assert_eq!(clk.deadlines(), [ms(15_000)]);
        assert_eq!(sink.writes(), [("gpt-5", 1_000, ms(10_000))]);
    });
}

#[test]
fn scheduled_returns_clock_overflow_error() {
    run(async {
        let start = u64::MAX - 500;
        let clk = Clk::at(start);
        let (_ctrl, stop) = stop_channel();
        let src = Src::new(
            "openai",
            &clk,
            None,
            vec![step(&[("gpt-5", 100)], 0, false)],
        );
        let (res, _, _) = sched(&src, &clk, 1_000, &stop).await;
        let want = ScheduleError::ClockOverflow {
            scheduled_at: ms(start),
            interval: iv(1_000),
        };
        let err = res.expect_err("ov");
        assert_eq!(err, want);
        assert!(err.to_string().contains("1000"));
        assert_eq!(clk.deadlines(), []);
    });
}
