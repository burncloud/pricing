//! 七牛云模型清单适配离线集成测试。

use std::collections::VecDeque;
use std::convert::Infallible;
use std::error::Error;
use std::future::{ready, Future};
use std::num::NonZeroUsize;
use std::sync::{Mutex, MutexGuard, PoisonError};

use kernel::model::{ChannelId, ModelId, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{
    run_once, FailureReason, FetchSource, RecordingFailureSink, RunOutcome, SourceError, SourceId,
    VersionSink,
};
use pricing_mapping::{
    ChannelModelName as Name, MapRule, MappedEntry, MappingOutcome, MappingRule, MappingRules,
    MappingTable, OfficialModel, OfficialModels, UnmappedReason,
};
use pricing_qiniu::{
    diff_model_lists, map_offered_models, parse_qiniu_model_list, ModelListDiff, ParseError,
    QiniuChannelKey, QiniuModelEntry, QiniuModelList, QiniuModelListSource, QiniuServiceStatus,
    QINIU_CHANNEL_ID, QINIU_CHANNEL_KEY, QINIU_MODEL_LIST_SOURCE_ID,
};

type TestResult = Result<(), Box<dyn Error>>;
type SinkState = (Option<QiniuModelList>, Vec<(QiniuChannelKey, UnixMillis)>);

const FIXTURE: &str = r#"{"object":"list","data":[{"id":"meituan/longcat-flash-lite","object":"model","created":1770370439,"owned_by":"system","context_length":256000,"max_tokens":320000,"service_status":"available"},{"id":"qwen3-vl-30b-a3b-thinking","object":"model","created":1770629483,"owned_by":"system","context_length":128000,"max_tokens":320000,"service_status":"available"},{"id":"deepseek-v3","object":"model","created":1755051424,"owned_by":"system","context_length":128000,"max_tokens":16000,"service_status":"unavailable"},{"id":"qwen3-next-80b-a3b-thinking","object":"model","created":1757662142,"owned_by":"system","context_length":131072,"max_tokens":32768,"service_status":"available"},{"id":"MiniMax-M1","object":"model","created":1754380642,"owned_by":"system","context_length":1000000,"max_tokens":80000,"service_status":"available"},{"id":"qwen-max-2025-01-25","object":"model","created":1754380642,"owned_by":"system","context_length":128000,"max_tokens":4096,"service_status":"available"}]}"#;
const OFFERED: [&str; 5] = [
    "MiniMax-M1",
    "meituan/longcat-flash-lite",
    "qwen-max-2025-01-25",
    "qwen3-next-80b-a3b-thinking",
    "qwen3-vl-30b-a3b-thinking",
];
const SORTED_ROWS: [(&str, &str); 6] = [
    ("MiniMax-M1", "available"),
    ("deepseek-v3", "unavailable"),
    ("meituan/longcat-flash-lite", "available"),
    ("qwen-max-2025-01-25", "available"),
    ("qwen3-next-80b-a3b-thinking", "available"),
    ("qwen3-vl-30b-a3b-thinking", "available"),
];

fn cm(raw: &str) -> Result<Name, Box<dyn Error>> {
    Ok(Name::new(raw)?)
}
fn cms(names: &[&str]) -> Result<Vec<Name>, Box<dyn Error>> {
    names.iter().copied().map(cm).collect()
}
fn item(id: &str, status: &str) -> String {
    format!(
        r#"{{"id":"{id}","object":"model","created":1,"owned_by":"system","context_length":128000,"max_tokens":4096,"service_status":"{status}"}}"#
    )
}
fn list_json(items: &[String]) -> String {
    format!(r#"{{"object":"list","data":[{}]}}"#, items.join(","))
}
fn make(rows: &[(&str, &str)]) -> Result<QiniuModelList, Box<dyn Error>> {
    let items: Vec<String> = rows.iter().map(|(id, st)| item(id, st)).collect();
    Ok(parse_qiniu_model_list(&list_json(&items))?)
}
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}
fn run<F: Future<Output = TestResult>>(future: F) -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    rt.block_on(future)
}

struct FixedClock(Mutex<u64>);
impl Clock for FixedClock {
    fn now(&self) -> UnixMillis {
        UnixMillis(*lock(&self.0))
    }
}
struct MemSink(Mutex<SinkState>);
impl VersionSink<QiniuChannelKey, QiniuModelList> for MemSink {
    type Error = Infallible;
    fn current(
        &self,
        _: &QiniuChannelKey,
        _: UnixMillis,
    ) -> impl Future<Output = Result<Option<QiniuModelList>, Infallible>> + Send {
        ready(Ok(lock(&self.0).0.clone()))
    }
    fn write(
        &self,
        key: QiniuChannelKey,
        val: QiniuModelList,
        at: UnixMillis,
    ) -> impl Future<Output = Result<(), Infallible>> + Send {
        let mut g = lock(&self.0);
        g.0 = Some(val);
        g.1.push((key, at));
        ready(Ok(()))
    }
}

#[test]
fn fixture_order_independence_and_empty_list() -> TestResult {
    use QiniuServiceStatus::{Available, Unavailable};
    let list = parse_qiniu_model_list(FIXTURE)?;
    assert_eq!((list.len(), list.is_empty()), (6, false));
    let expected: Vec<QiniuModelEntry> = SORTED_ROWS
        .iter()
        .map(|(id, st)| {
            let status = if *st == "available" {
                Available
            } else {
                Unavailable
            };
            cm(id).map(|name| QiniuModelEntry::new(name, status))
        })
        .collect::<Result<_, _>>()?;
    assert_eq!(list.entries(), expected.as_slice());
    assert_eq!(list.offered_ids(), cms(&OFFERED)?);
    let mut rev = SORTED_ROWS;
    rev.reverse();
    assert_eq!(make(&rev)?, list);
    let empty = parse_qiniu_model_list(r#"{"object":"list","data":[]}"#)?;
    assert_eq!((empty.len(), empty.is_empty()), (0, true));
    assert!(empty.entries().is_empty() && empty.offered_ids().is_empty());
    Ok(())
}

#[test]
fn parse_rejects_unknown_fields_and_invalid_inputs() {
    use ParseError::{
        DuplicateId, InvalidId, InvalidJson, InvalidNumber, MissingData, UnexpectedElementObject,
        UnexpectedObject, UnexpectedOwnedBy, UnknownField, UnknownServiceStatus,
    };
    let ok = item("m", "available");
    let s = |v: &str| v.to_owned();
    let one = |v: String| list_json(&[v]);
    let rep = |a: &str, b: &str| one(ok.replace(a, b));
    let chk = |b: &str, e: ParseError| assert_eq!(parse_qiniu_model_list(b), Err(e), "{b}");
    assert!(matches!(
        parse_qiniu_model_list("{bad"),
        Err(InvalidJson(_))
    ));
    let non_arr = r#"{"object":"list","data":{}}"#;
    assert!(matches!(
        parse_qiniu_model_list(non_arr),
        Err(InvalidJson(_))
    ));
    let extra = UnknownField { name: s("extra") };
    chk(r#"{"object":"list","data":[],"extra":1}"#, extra.clone());
    let b = rep(r#""available"}"#, r#""available","extra":1}"#);
    chk(&b, extra);
    let found = s("collection");
    let b = r#"{"object":"collection","data":[]}"#;
    chk(b, UnexpectedObject { found });
    chk(r#"{"object":"list"}"#, MissingData);
    let found = s("models");
    let b = rep(r#""model""#, r#""models""#);
    chk(&b, UnexpectedElementObject { index: 0, found });
    let found = s("qiniu");
    let b = rep(r#""system""#, r#""qiniu""#);
    chk(&b, UnexpectedOwnedBy { index: 0, found });
    chk(
        &one(item("m", "paused")),
        UnknownServiceStatus {
            index: 0,
            id: s("m"),
            found: s("paused"),
        },
    );
    let id = String::new();
    chk(&one(item("", "available")), InvalidId { index: 0, id });
    let id = s("a\u{0}b");
    let b = one(item(r"a\u0000b", "available"));
    chk(&b, InvalidId { index: 0, id });
    let num = |field: &'static str| InvalidNumber { index: 0, field };
    chk(&rep(":1,", r#":"1","#), num("created"));
    chk(&rep(":1,", ":-1,"), num("created"));
    let b = rep(r#""context_length":128000,"#, "");
    chk(&b, num("context_length"));
    chk(&rep("4096", "1.5"), num("max_tokens"));
    chk(&list_json(&[ok.clone(), ok]), DuplicateId { id: s("m") });
}

#[test]
fn diff_tracks_discovered_and_delisting_candidates() -> TestResult {
    let base = parse_qiniu_model_list(FIXTURE)?;
    let empty_diff = ModelListDiff::new(vec![], vec![]);
    assert_eq!(
        diff_model_lists(None, &base),
        ModelListDiff::new(cms(&OFFERED)?, vec![])
    );
    assert_eq!(diff_model_lists(Some(&base), &base), empty_diff);
    let one = make(&[("a", "available")])?;
    let two = make(&[("a", "available"), ("b", "available")])?;
    let upper = make(&[("A", "available")])?;
    assert_eq!(
        diff_model_lists(Some(&one), &two),
        ModelListDiff::new(cms(&["b"])?, vec![])
    );
    assert_eq!(
        diff_model_lists(Some(&two), &one),
        ModelListDiff::new(vec![], cms(&["b"])?)
    );
    assert_eq!(
        diff_model_lists(Some(&one), &upper),
        ModelListDiff::new(cms(&["A"])?, cms(&["a"])?)
    );
    let flipped = parse_qiniu_model_list(&FIXTURE.replacen("available", "unavailable", 1))?;
    assert_eq!(
        diff_model_lists(Some(&base), &flipped),
        ModelListDiff::new(vec![], cms(&["meituan/longcat-flash-lite"])?)
    );
    let restored = parse_qiniu_model_list(&FIXTURE.replace("unavailable", "available"))?;
    assert_eq!(
        diff_model_lists(Some(&base), &restored),
        ModelListDiff::new(cms(&["deepseek-v3"])?, vec![])
    );
    let drop_unavail = make(&OFFERED.map(|id| (id, "available")))?;
    assert_eq!(diff_model_lists(Some(&base), &drop_unavail), empty_diff);
    assert_eq!(diff_model_lists(Some(&drop_unavail), &base), empty_diff);
    Ok(())
}

#[test]
fn source_integrates_with_run_once() -> TestResult {
    run(async {
        assert_eq!(QINIU_CHANNEL_ID, "qiniu");
        assert_eq!(QINIU_MODEL_LIST_SOURCE_ID, "qiniu-model-list");
        assert_eq!(
            pricing_qiniu::QINIU_MODELS_URL,
            "https://api.qnaigc.com/v1/models"
        );
        assert_eq!(QINIU_CHANNEL_KEY.as_str(), "qiniu");
        assert_eq!(QINIU_CHANNEL_KEY.to_channel_id(), ChannelId("qiniu".into()));
        assert_eq!(QINIU_CHANNEL_KEY.to_string(), "qiniu");
        let queue = Mutex::new(VecDeque::from([
            Ok(FIXTURE.to_owned()),
            Ok(FIXTURE.to_owned()),
            Err("timeout".to_owned()),
            Ok("{bad".to_owned()),
        ]));
        let sid = SourceId::new(QINIU_MODEL_LIST_SOURCE_ID)?;
        let src = QiniuModelListSource::new(sid.clone(), || {
            let next = lock(&queue).pop_front();
            ready(next.unwrap_or_else(|| Err("empty".into())))
        });
        assert_eq!(src.id(), &sid);
        let sink = MemSink(Mutex::new((None, Vec::new())));
        let fs = RecordingFailureSink::<Infallible>::new();
        let clk = FixedClock(Mutex::new(1_000));
        let written = NonZeroUsize::new(1).ok_or("nz")?;
        let out = run_once(&src, &sink, &fs, &clk).await;
        assert_eq!(
            out,
            RunOutcome::Written {
                written,
                unchanged: 0,
            }
        );
        assert_eq!(lock(&sink.0).0, Some(parse_qiniu_model_list(FIXTURE)?));
        assert_eq!(
            lock(&sink.0).1,
            vec![(QINIU_CHANNEL_KEY, UnixMillis(1_000))]
        );
        assert_eq!(fs.take(), Vec::new());
        *lock(&clk.0) = 2_000;
        let out = run_once(&src, &sink, &fs, &clk).await;
        assert_eq!(out, RunOutcome::Unchanged { checked: 1 });
        *lock(&clk.0) = 3_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let f1 = fs.take();
        let err = SourceError::Fetch("timeout".into());
        assert_eq!(
            (f1.len(), &f1[0].source, f1[0].at),
            (1, &sid, UnixMillis(3_000))
        );
        assert_eq!(f1[0].reason, FailureReason::Source(err));
        *lock(&clk.0) = 4_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let f2 = fs.take();
        assert_eq!(f2.len(), 1);
        assert!(matches!(
            f2[0].reason,
            FailureReason::Source(SourceError::Parse(_))
        ));
        assert_eq!(lock(&sink.0).1.len(), 1);
        Ok(())
    })
}

#[test]
fn map_offered_models_maps_only_available_models() -> TestResult {
    let list = parse_qiniu_model_list(FIXTURE)?;
    let ch = ChannelId(QINIU_CHANNEL_ID.to_owned());
    let off = |p: &str, m: &str| OfficialModel::new(PlatformId(p.into()), ModelId(m.into()));
    let (mm, qm, qv) = (
        off("minimax", "MiniMax-M1"),
        off("qwen", "qwen-max-2025-01-25"),
        off("qwen", "qwen3-vl-30b"),
    );
    let officials = OfficialModels::new([mm.clone(), qm.clone(), qv.clone()]);
    let rule = MappingRule::new(ch.clone(), cm("qwen3-vl-30b-a3b-thinking")?, qv.clone());
    let rules = MappingRules::new([rule])?;
    let batch = map_offered_models(&MappingTable::new(officials, rules), &list);
    assert_eq!(
        batch.mapped,
        vec![
            MappedEntry::new(cm("MiniMax-M1")?, mm, MapRule::Identical),
            MappedEntry::new(cm("qwen-max-2025-01-25")?, qm, MapRule::Identical),
            MappedEntry::new(cm("qwen3-vl-30b-a3b-thinking")?, qv, MapRule::Explicit),
        ]
    );
    let miss = |name: &str| -> Result<MappingOutcome, Box<dyn Error>> {
        Ok(MappingOutcome::Unmapped {
            channel: ch.clone(),
            channel_model: cm(name)?,
            reason: UnmappedReason::NoExactMatch,
        })
    };
    assert_eq!(
        batch.unmapped,
        vec![
            miss("meituan/longcat-flash-lite")?,
            miss("qwen3-next-80b-a3b-thinking")?,
        ]
    );
    Ok(())
}
