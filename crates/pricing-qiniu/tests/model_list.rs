//! 七牛云模型清单适配集成测试（离线用例与 `#[ignore]` 线上冒烟）。

use std::collections::VecDeque;
use std::convert::Infallible;
use std::error::Error;
use std::future::{ready, Future};
use std::num::{NonZeroU64, NonZeroUsize};
use std::process::Command;
use std::sync::{Mutex, MutexGuard, PoisonError};

use kernel::model::{ChannelId, ModelId, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{
    run_once, FailureReason, FetchSource, RecordingFailureSink, RunOutcome, SourceError, SourceId,
    VersionSink,
};
use pricing_mapping::{
    ChannelModelName as Name, MapRule, MappedEntry, MappingRule, MappingRules, MappingTable,
    OfficialModel, OfficialModels, UnmappedEntry, UnmappedReason,
};
use pricing_qiniu::{
    classify_output_limits, diff_model_lists, map_offered_models, parse_qiniu_model_list,
    MaxOutputTokens, MissingMaxOutput, ModelListDiff, OutputLimitBatch, OutputLimitEntry,
    ParseError, QiniuChannelKey, QiniuModelEntry, QiniuModelList, QiniuModelListSource,
    QiniuServiceStatus, QINIU_CHANNEL_ID, QINIU_CHANNEL_KEY, QINIU_MODEL_LIST_SOURCE_ID,
};

type TestResult = Result<(), Box<dyn Error>>;
type SinkState = (Option<QiniuModelList>, Vec<(QiniuChannelKey, UnixMillis)>);

const FIXTURE: &str = r#"{"object":"list","data":[
  {"id":"meituan/longcat-flash-lite","object":"model","created":1770370439,"owned_by":"system",
   "context_length":256000,"max_tokens":320000,"service_status":"available"},
  {"id":"qwen3-vl-30b-a3b-thinking","object":"model","created":1770629483,"owned_by":"system",
   "context_length":128000,"max_tokens":32000,"service_status":"available"},
  {"id":"deepseek-v3","object":"model","created":1755051424,"owned_by":"system",
   "context_length":128000,"max_tokens":16000,"service_status":"unavailable"},
  {"id":"qwen3-next-80b-a3b-thinking","object":"model","created":1757662142,"owned_by":"system",
   "context_length":131072,"max_tokens":32768,"service_status":"available"},
  {"id":"MiniMax-M1","object":"model","created":1754380642,"owned_by":"system",
   "context_length":1000000,"max_tokens":80000,"service_status":"available"},
  {"id":"qwen-max-2025-01-25","object":"model","created":1754380642,"owned_by":"system",
   "context_length":128000,"max_tokens":4096,"service_status":"available"}
]}"#;
const OFFERED: [&str; 5] = [
    "MiniMax-M1",
    "meituan/longcat-flash-lite",
    "qwen-max-2025-01-25",
    "qwen3-next-80b-a3b-thinking",
    "qwen3-vl-30b-a3b-thinking",
];
const SORTED_ROWS: [(&str, &str, u64); 6] = [
    ("MiniMax-M1", "available", 80_000),
    ("deepseek-v3", "unavailable", 16_000),
    ("meituan/longcat-flash-lite", "available", 320_000),
    ("qwen-max-2025-01-25", "available", 4096),
    ("qwen3-next-80b-a3b-thinking", "available", 32_768),
    ("qwen3-vl-30b-a3b-thinking", "available", 32_000),
];

fn cm(raw: &str) -> Result<Name, Box<dyn Error>> {
    Ok(Name::new(raw)?)
}
fn cms(names: &[&str]) -> Result<Vec<Name>, Box<dyn Error>> {
    names.iter().copied().map(cm).collect()
}
fn nz(value: u64) -> Result<NonZeroU64, Box<dyn Error>> {
    NonZeroU64::new(value).ok_or_else(|| "nz".into())
}
fn known(value: u64) -> Result<MaxOutputTokens, Box<dyn Error>> {
    Ok(MaxOutputTokens::Known(nz(value)?))
}
fn official(platform: &str, model: &str) -> OfficialModel {
    OfficialModel::new(PlatformId::new(platform.into()), ModelId::new(model.into()))
}
fn unmapped_no_match(channel: &ChannelId, name: &str) -> Result<UnmappedEntry, Box<dyn Error>> {
    let reason = UnmappedReason::NoExactMatch;
    Ok(UnmappedEntry::new(channel.clone(), cm(name)?, reason))
}
fn item_with_max(id: &str, status: &str, max_tokens: u64) -> String {
    format!(
        r#"{{"id":"{id}","object":"model","created":1,"owned_by":"system","context_length":128000,"max_tokens":{max_tokens},"service_status":"{status}"}}"#
    )
}
fn item(id: &str, status: &str) -> String {
    item_with_max(id, status, 4096)
}
fn list_json(items: &[String]) -> String {
    format!(r#"{{"object":"list","data":[{}]}}"#, items.join(","))
}
fn fixture_with_zero() -> String {
    let extra = r#"{"id":"qwen-turbo","object":"model","created":1754380642,"owned_by":"system",
   "context_length":1000000,"max_tokens":0,"service_status":"available"}"#;
    FIXTURE.replacen("\n]}", &format!(",\n  {extra}\n]}}"), 1)
}
fn fixture_with_two_zeros() -> String {
    let extra = item_with_max("qwen-plus", "available", 0);
    fixture_with_zero().replacen("\n]}", &format!(",\n  {extra}\n]}}"), 1)
}
fn single_item_with_replace(from: &str, to: &str) -> String {
    list_json(&[item("m", "available").replace(from, to)])
}
fn assert_parse_err(body: &str, expected: ParseError) {
    assert_eq!(parse_qiniu_model_list(body), Err(expected), "{body}");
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
        UnixMillis::new(*lock(&self.0))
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
        .map(|(id, st, max_tokens)| {
            let status = if *st == "available" {
                Available
            } else {
                Unavailable
            };
            let entry = QiniuModelEntry::new(cm(id)?, status);
            Ok(entry.with_max_output_tokens(known(*max_tokens)?))
        })
        .collect::<Result<_, Box<dyn Error>>>()?;
    assert_eq!(list.entries(), expected.as_slice());
    assert_eq!(list.offered_ids(), cms(&OFFERED)?);
    let mut rev = SORTED_ROWS;
    rev.reverse();
    let rev_items: Vec<String> = rev
        .iter()
        .map(|(id, st, max_tokens)| item_with_max(id, st, *max_tokens))
        .collect();
    assert_eq!(parse_qiniu_model_list(&list_json(&rev_items))?, list);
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
    for bad_json in [
        "{bad",
        r#"{"object":"list","data":{}}"#,
        r#"["list",[]]"#,
        r#"{"object":"list","data":[["m","model",1,"system",128000,4096,"available"]]}"#,
    ] {
        let res = parse_qiniu_model_list(bad_json);
        assert!(matches!(res, Err(InvalidJson(_))), "{bad_json}");
    }
    let dup_data =
        r#"{"object":"list","data":[["m","model",1,"system",128000,4096,"available"]],"data":[]}"#;
    let dup_elem_id = single_item_with_replace(r#""id":"m""#, r#""id":"m","id":"other""#);
    for dup_field in [dup_data, dup_elem_id.as_str()] {
        let res = parse_qiniu_model_list(dup_field);
        assert!(
            matches!(&res, Err(InvalidJson(msg)) if msg.contains("重复字段")),
            "{dup_field}: {res:?}"
        );
    }
    let extra_item = single_item_with_replace(r#""available"}"#, r#""available","extra":1}"#);
    let backtick_item = single_item_with_replace(r#""available"}"#, r#""available","`bad`f":1}"#);
    for (body, name) in [
        (r#"{"object":"list","data":[],"extra":1}"#, "extra"),
        (extra_item.as_str(), "extra"),
        (
            r#"{"object":"list","data":[],"ex`tra`field":1}"#,
            "ex`tra`field",
        ),
        (backtick_item.as_str(), "`bad`f"),
    ] {
        assert_parse_err(body, UnknownField { name: name.into() });
    }
    let bad_root = r#"{"object":"collection","data":[]}"#;
    let found = "collection".to_owned();
    assert_parse_err(bad_root, UnexpectedObject { found });
    assert_parse_err(r#"{"object":"list"}"#, MissingData);
    let found = "models".to_owned();
    let bad_elem_obj = single_item_with_replace(r#""model""#, r#""models""#);
    assert_parse_err(&bad_elem_obj, UnexpectedElementObject { index: 0, found });
    let found = "qiniu".to_owned();
    let bad_owner = single_item_with_replace(r#""system""#, r#""qiniu""#);
    assert_parse_err(&bad_owner, UnexpectedOwnedBy { index: 0, found });
    assert_parse_err(
        &list_json(&[item("m", "paused")]),
        UnknownServiceStatus {
            index: 0,
            id: "m".to_owned(),
            found: "paused".to_owned(),
        },
    );
    for (raw_id, expected_id) in [("", ""), (r"a\u0000b", "a\u{0}b")] {
        let body = list_json(&[item(raw_id, "available")]);
        let id = expected_id.to_owned();
        assert_parse_err(&body, InvalidId { index: 0, id });
    }
    for (from, to, field) in [
        (":1,", r#":"1","#, "created"),
        (":1,", ":-1,", "created"),
        (r#""context_length":128000,"#, "", "context_length"),
        (r#""max_tokens":4096,"#, "", "max_tokens"),
        ("4096", r#""4096""#, "max_tokens"),
        ("4096", "-1", "max_tokens"),
        ("4096", "1.5", "max_tokens"),
    ] {
        let body = single_item_with_replace(from, to);
        assert_parse_err(&body, InvalidNumber { index: 0, field });
    }
    let dup = list_json(&[item("m", "available"), item("m", "available")]);
    assert_parse_err(&dup, DuplicateId { id: "m".into() });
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
        assert_eq!(
            QINIU_CHANNEL_KEY.to_channel_id(),
            ChannelId::new("qiniu".into())
        );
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
            vec![(QINIU_CHANNEL_KEY, UnixMillis::new(1_000))]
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
            (1, &sid, UnixMillis::new(3_000))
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
        let added = fixture_with_zero();
        let updates = [
            (5_000, added.clone()),
            (6_000, added.replace("unavailable", "available")),
            (
                7_000,
                list_json(&[item_with_max("MiniMax-M1", "available", 80_000)]),
            ),
            (8_000, list_json(&[])),
        ];
        let mut writes = vec![(QINIU_CHANNEL_KEY, UnixMillis::new(1_000))];
        let expected_written = RunOutcome::Written {
            written,
            unchanged: 0,
        };
        for (ts, body) in updates {
            lock(&queue).push_back(Ok(body.clone()));
            *lock(&clk.0) = ts;
            assert_eq!(run_once(&src, &sink, &fs, &clk).await, expected_written);
            writes.push((QINIU_CHANNEL_KEY, UnixMillis::new(ts)));
            assert_eq!(lock(&sink.0).0, Some(parse_qiniu_model_list(&body)?));
            assert_eq!(lock(&sink.0).1, writes);
            assert_eq!(fs.take(), Vec::new());
        }
        Ok(())
    })
}

#[test]
fn map_offered_models_maps_only_available_models() -> TestResult {
    let list = parse_qiniu_model_list(FIXTURE)?;
    let ch = ChannelId::new(QINIU_CHANNEL_ID.to_owned());
    let off =
        |p: &str, m: &str| OfficialModel::new(PlatformId::new(p.into()), ModelId::new(m.into()));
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
    let miss = |name: &str| -> Result<UnmappedEntry, Box<dyn Error>> {
        let reason = UnmappedReason::NoExactMatch;
        Ok(UnmappedEntry::new(ch.clone(), cm(name)?, reason))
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

#[test]
fn parse_retains_max_output_tokens_including_zero() -> TestResult {
    assert_eq!(known(4096)?.get(), 4096);
    assert_eq!(MaxOutputTokens::Zero.get(), 0);
    let default_entry = QiniuModelEntry::new(cm("m")?, QiniuServiceStatus::Available);
    assert_eq!(default_entry.max_output_tokens, MaxOutputTokens::Zero);

    let list = parse_qiniu_model_list(FIXTURE)?;
    let actual: Vec<(&str, MaxOutputTokens)> = list
        .entries()
        .iter()
        .map(|entry| (entry.id.as_str(), entry.max_output_tokens))
        .collect();
    assert_eq!(
        actual,
        vec![
            ("MiniMax-M1", known(80_000)?),
            ("deepseek-v3", known(16_000)?),
            ("meituan/longcat-flash-lite", known(320_000)?),
            ("qwen-max-2025-01-25", known(4096)?),
            ("qwen3-next-80b-a3b-thinking", known(32_768)?),
            ("qwen3-vl-30b-a3b-thinking", known(32_000)?),
        ]
    );

    let list_with_zero = parse_qiniu_model_list(&fixture_with_zero())?;
    let actual_with_zero: Vec<(&str, MaxOutputTokens)> = list_with_zero
        .entries()
        .iter()
        .map(|entry| (entry.id.as_str(), entry.max_output_tokens))
        .collect();
    assert_eq!(
        actual_with_zero,
        vec![
            ("MiniMax-M1", known(80_000)?),
            ("deepseek-v3", known(16_000)?),
            ("meituan/longcat-flash-lite", known(320_000)?),
            ("qwen-max-2025-01-25", known(4096)?),
            ("qwen-turbo", MaxOutputTokens::Zero),
            ("qwen3-next-80b-a3b-thinking", known(32_768)?),
            ("qwen3-vl-30b-a3b-thinking", known(32_000)?),
        ]
    );
    Ok(())
}

#[test]
fn classify_output_limits_splits_known_missing_and_unmapped() -> TestResult {
    let list = parse_qiniu_model_list(&fixture_with_two_zeros())?;
    let ch = ChannelId::new(QINIU_CHANNEL_ID.to_owned());
    let mm = official("minimax", "MiniMax-M1");
    let qm = official("qwen", "qwen-max-2025-01-25");
    let qp = official("qwen", "qwen-plus");
    let qt = official("qwen", "qwen-turbo");
    let qv = official("qwen", "qwen3-vl-30b");
    let officials = OfficialModels::new([
        mm.clone(),
        qm.clone(),
        qp.clone(),
        qt.clone(),
        qv.clone(),
        official("deepseek", "deepseek-v3"),
    ]);
    let rule = MappingRule::new(ch.clone(), cm("qwen3-vl-30b-a3b-thinking")?, qv.clone());
    let rules = MappingRules::new([rule])?;
    let table = MappingTable::new(officials, rules);

    let batch = classify_output_limits(&table, &list);
    let e1 = OutputLimitEntry::new(cm("MiniMax-M1")?, mm, MapRule::Identical, nz(80_000)?);
    let e2 = OutputLimitEntry::new(
        cm("qwen-max-2025-01-25")?,
        qm,
        MapRule::Identical,
        nz(4_096)?,
    );
    let e3 = OutputLimitEntry::new(
        cm("qwen3-vl-30b-a3b-thinking")?,
        qv,
        MapRule::Explicit,
        nz(32_000)?,
    );
    assert_eq!(batch.with_limit, vec![e1, e2, e3]);
    let m1 = MissingMaxOutput::new(ch.clone(), cm("qwen-plus")?, qp);
    let m2 = MissingMaxOutput::new(ch.clone(), cm("qwen-turbo")?, qt);
    assert_eq!(batch.missing_max_output, vec![m1, m2]);
    assert_eq!(
        batch.unmapped,
        vec![
            unmapped_no_match(&ch, "meituan/longcat-flash-lite")?,
            unmapped_no_match(&ch, "qwen3-next-80b-a3b-thinking")?,
        ]
    );

    let empty_table = MappingTable::new(OfficialModels::new([]), MappingRules::new([])?);
    let all_unmapped = classify_output_limits(&empty_table, &list);
    assert_eq!(all_unmapped.with_limit, Vec::new());
    assert_eq!(all_unmapped.missing_max_output, Vec::new());
    assert_eq!(
        all_unmapped.unmapped,
        vec![
            unmapped_no_match(&ch, "MiniMax-M1")?,
            unmapped_no_match(&ch, "meituan/longcat-flash-lite")?,
            unmapped_no_match(&ch, "qwen-max-2025-01-25")?,
            unmapped_no_match(&ch, "qwen-plus")?,
            unmapped_no_match(&ch, "qwen-turbo")?,
            unmapped_no_match(&ch, "qwen3-next-80b-a3b-thinking")?,
            unmapped_no_match(&ch, "qwen3-vl-30b-a3b-thinking")?,
        ]
    );

    let empty_list = parse_qiniu_model_list(r#"{"object":"list","data":[]}"#)?;
    let empty_batch = classify_output_limits(&table, &empty_list);
    assert_eq!(
        empty_batch,
        OutputLimitBatch::new(Vec::new(), Vec::new(), Vec::new())
    );
    Ok(())
}

#[test]
#[ignore = "七牛公开模型清单线上冒烟"]
fn live_qiniu_model_list_maps_and_classifies() -> TestResult {
    let url = pricing_qiniu::QINIU_MODELS_URL;
    let mut cmd = Command::new("curl");
    cmd.args(["-fsS", "--max-time", "30", url]);
    let output = cmd.output()?;
    if !output.status.success() {
        let code = output.status.code();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = stderr.trim();
        let msg = format!("curl {url} failed ({code:?}): {detail}");
        return Err(msg.into());
    }
    let body = String::from_utf8(output.stdout)?;
    let list = parse_qiniu_model_list(&body)?;
    assert!(!list.is_empty());

    let ch = ChannelId::new(QINIU_CHANNEL_ID.to_owned());
    let mm = official("minimax", "MiniMax-M1");
    let qm = official("qwen", "qwen-max-2025-01-25");
    let qv = official("qwen", "qwen3-vl-30b");
    let officials = OfficialModels::new([mm, qm, qv.clone()]);
    let rule = MappingRule::new(ch, cm("qwen3-vl-30b-a3b-thinking")?, qv);
    let rules = MappingRules::new([rule])?;
    let table = MappingTable::new(officials, rules);

    let mapped_batch = map_offered_models(&table, &list);
    let total = list.len();
    let offered = list.offered_ids().len();
    assert!(offered > 0, "total={total} offered={offered}");
    let mapped = mapped_batch.mapped.len();
    let unmapped = mapped_batch.unmapped.len();
    assert_eq!(mapped + unmapped, offered);

    let classified = classify_output_limits(&table, &list);
    let with_limit = classified.with_limit.len();
    let missing = classified.missing_max_output.len();
    assert_eq!(with_limit + missing, mapped);
    assert_eq!(classified.unmapped.len(), unmapped);
    println!("smoke total={total} offered={offered}");
    println!("smoke mapped={mapped} unmapped={unmapped}");
    println!("smoke limit={with_limit} missing={missing}");
    Ok(())
}
