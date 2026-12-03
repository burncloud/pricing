use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::future::{ready, Future, Ready};
use std::num::NonZeroUsize;
use std::sync::{Mutex, MutexGuard, PoisonError};

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountScope, DiscountVersion as DiscVer, OfficialPriceVersion as OffVer,
    SellingPriceVersion as SellVer, VersionOrigin,
};
use billing::ports::PriceVersions;
use kernel::model::{ChannelId, Currency, ModelId, Money, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{
    run_once, FailureReason, FetchSource, RecordingFailureSink, RunOutcome, SourceError, SourceId,
    VersionSink,
};
use pricing_openai::{
    parse_official_pricing, ConfigError, ContextTokenPrices, LossyPriceError, OfficialPriceSink,
    OfficialSinkError, OpenAiModelKey as Key, OpenAiPricingSource, OpenAiTokenPrices as Val,
    ParseError, OPENAI_PLATFORM_ID, OPENAI_PRICING_URL, OPENAI_SOURCE_ID,
};

type TestResult = Result<(), Box<dyn Error>>;
type PvRes<T> = Ready<Result<T, PriceVersionError<MemErr>>>;

const FIXTURE: &str = include_str!("fixtures/openai_standard_pricing.md");
const SEC: &str =
    "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n";
const HEAD: &str = concat!(
    "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n",
    "| Model | Input | Output | Cached input |\n| --- | --- | --- | --- |\n",
);
const TIERED_STD: [(&str, [u64; 5]); 14] = [
    ("gpt-6.2-astra", [8_000, 400, 40_000, 10_000, 20_000]),
    ("gpt-6.2-sol", [2_000, 100, 10_000, 2_500, 5_000]),
    ("gpt-6-astra", [10_000, 1_000, 50_000, 12_500, 25_000]),
    ("gpt-6.1-sol", [2_000, 100, 10_000, 2_500, 5_000]),
    ("gpt-6.1-terra", [1_000, 50, 5_000, 1_250, 2_500]),
    ("gpt-6-luna", [100, 10, 500, 125, 250]),
    ("gpt-6-sol", [2_000, 200, 10_000, 2_500, 5_000]),
    ("gpt-5.6-sol", [5_000, 500, 30_000, 6_250, 12_500]),
    ("gpt-5.6-terra", [2_000, 200, 12_000, 2_500, 5_000]),
    ("gpt-5.6-luna", [200, 20, 1_200, 250, 500]),
    ("gpt-5.5", [5_000, 500, 30_000, 0, 0]),
    ("gpt-5.5-pro", [30_000, 0, 180_000, 0, 0]),
    ("gpt-5.4", [2_500, 250, 15_000, 0, 0]),
    ("gpt-5.4-pro", [30_000, 0, 180_000, 0, 0]),
];
const TIERED_LONG: [[u64; 5]; 14] = [
    [16_000, 800, 60_000, 20_000, 40_000],
    [4_000, 200, 15_000, 5_000, 10_000],
    [20_000, 2_000, 75_000, 25_000, 50_000],
    [4_000, 200, 15_000, 5_000, 10_000],
    [2_000, 100, 7_500, 2_500, 5_000],
    [200, 20, 750, 250, 500],
    [4_000, 400, 15_000, 5_000, 10_000],
    [10_000, 1_000, 45_000, 12_500, 25_000],
    [4_000, 400, 18_000, 5_000, 10_000],
    [400, 40, 1_800, 500, 1_000],
    [10_000, 1_000, 45_000, 0, 0],
    [60_000, 0, 270_000, 0, 0],
    [5_000, 500, 22_500, 0, 0],
    [60_000, 0, 270_000, 0, 0],
];
const SIMPLE_EXPECTED: [(&str, [u64; 3]); 15] = [
    ("gpt-5.4-mini", [750, 75, 4_500]),
    ("gpt-5.4-nano", [200, 20, 1_250]),
    ("gpt-5.2", [1_750, 175, 14_000]),
    ("gpt-5.2-pro", [21_000, 0, 168_000]),
    ("gpt-5.1", [1_250, 125, 10_000]),
    ("gpt-5", [1_250, 125, 10_000]),
    ("gpt-5-mini", [250, 25, 2_000]),
    ("gpt-5-nano", [50, 5, 400]),
    ("gpt-5-pro", [15_000, 0, 120_000]),
    ("gpt-4.1", [2_000, 500, 8_000]),
    ("gpt-4.1-mini", [400, 100, 1_600]),
    ("gpt-4o", [2_500, 1_250, 10_000]),
    ("gpt-4o-mini", [150, 75, 600]),
    ("o3-pro", [20_000, 0, 80_000]),
    ("o3", [2_000, 500, 8_000]),
];

fn run<F: Future<Output = TestResult>>(future: F) -> TestResult {
    let rt = tokio::runtime::Builder::new_current_thread().build()?;
    rt.block_on(future)
}
fn usd(milli: u64) -> Money {
    Money {
        currency: Currency::Usd,
        minor_units: milli * 1_000_000,
    }
}
fn opt(milli: u64) -> Option<Money> {
    (milli > 0).then(|| usd(milli))
}
fn ctx(v: [u64; 5]) -> ContextTokenPrices {
    ContextTokenPrices::new(usd(v[0]), opt(v[1]), usd(v[2]), opt(v[3]), opt(v[4]))
}
fn simple(i: u64, c: u64, o: u64) -> Val {
    Val::new(ctx([i, c, o, 0, 0]), None)
}
fn written(n: usize, unchanged: usize) -> Result<RunOutcome, &'static str> {
    let written = NonZeroUsize::new(n).ok_or("nz")?;
    Ok(RunOutcome::Written { written, unchanged })
}
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
fn unused<T>() -> PvRes<T> {
    ready(Err(PriceVersionError::Storage(MemErr("unused"))))
}
fn seq(pages: Vec<Result<String, String>>) -> Mutex<VecDeque<Result<String, String>>> {
    Mutex::new(VecDeque::from(pages))
}
fn pop(q: &Mutex<VecDeque<Result<String, String>>>) -> Result<String, String> {
    let next = lock(q).pop_front();
    next.unwrap_or_else(|| Err("empty".to_owned()))
}

struct FixedClock(Mutex<u64>);
impl Clock for FixedClock {
    fn now(&self) -> UnixMillis {
        UnixMillis(*lock(&self.0))
    }
}
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("内存存储错误：{0}")]
struct MemErr(&'static str);
struct MemSink(Mutex<(BTreeMap<Key, Val>, Vec<(Key, Val, UnixMillis)>)>);
impl VersionSink<Key, Val> for MemSink {
    type Error = MemErr;
    fn current(&self, k: &Key, _: UnixMillis) -> Ready<Result<Option<Val>, MemErr>> {
        ready(Ok(lock(&self.0).0.get(k).copied()))
    }
    fn write(&self, k: Key, v: Val, at: UnixMillis) -> Ready<Result<(), MemErr>> {
        let mut g = lock(&self.0);
        g.0.insert(k.clone(), v);
        g.1.push((k, v, at));
        ready(Ok(()))
    }
}
#[derive(Default)]
struct MemPv(Mutex<Vec<OffVer>>);
impl PriceVersions for MemPv {
    type Error = MemErr;
    fn insert_official(&self, v: OffVer) -> PvRes<()> {
        let mut g = lock(&self.0);
        let same = |r: &OffVer| {
            r.platform == v.platform && r.model == v.model && r.effective_at == v.effective_at
        };
        if g.iter().any(same) {
            return ready(Err(PriceVersionError::Rejected(
                PriceVersionRejection::DuplicateEffectiveAt,
            )));
        }
        g.push(v);
        ready(Ok(()))
    }
    fn official_at(&self, p: &PlatformId, m: &ModelId, at: UnixMillis) -> PvRes<OffVer> {
        let found = lock(&self.0)
            .iter()
            .filter(|r| &r.platform == p && &r.model == m && r.effective_at <= at)
            .max_by_key(|r| r.effective_at)
            .cloned();
        let miss = PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion);
        ready(found.ok_or(miss))
    }
    fn insert_discount(&self, _: DiscVer) -> PvRes<()> {
        unused()
    }
    fn discount_at(&self, _: &ChannelId, _: &DiscountScope, _: UnixMillis) -> PvRes<DiscVer> {
        unused()
    }
    fn insert_selling(&self, _: SellVer) -> PvRes<()> {
        unused()
    }
    fn selling_at(&self, _: &ChannelId, _: &ModelId, _: UnixMillis) -> PvRes<SellVer> {
        unused()
    }
}

#[test]
fn fixture_parses_all_models_and_token_price_categories() -> TestResult {
    assert_eq!((OPENAI_PLATFORM_ID, OPENAI_SOURCE_ID), ("openai", "openai-official"));
    assert!(OPENAI_PRICING_URL.starts_with("https://developers.openai.com/"));
    let parsed = parse_official_pricing(FIXTURE)?;
    assert_eq!(parsed.len(), 29);
    for ((name, std_v), long_v) in TIERED_STD.into_iter().zip(TIERED_LONG) {
        let expected = Val::new(ctx(std_v), Some(ctx(long_v)));
        assert_eq!(parsed.get(&Key::new(name)?), Some(&expected), "{name}");
    }
    for (name, [input, cached, output]) in SIMPLE_EXPECTED {
        assert_eq!(parsed.get(&Key::new(name)?), Some(&simple(input, cached, output)), "{name}");
    }
    let batch = "\nBatch\n\n### Batch pricing data\n| Model | Input | Output | Cached input |\n\
| --- | --- | --- | --- |\n| gpt-4o | $1.25 | $5.00 | - |\n";
    assert_eq!(parse_official_pricing(&format!("{FIXTURE}{batch}"))?, parsed);
    Ok(())
}

#[test]
fn rejects_unknown_columns_units_and_missing_or_non_positive_prices() -> TestResult {
    let p = parse_official_pricing;
    let row_err = |r: &str| p(&format!("{HEAD}{r}\n"));
    let extra_tbl = "| Model | Input | Output | Cached input | Tier |\n\
| --- | --- | --- | --- | --- |\n| gpt-4o | $2.50 | $10.00 | $1.25 | std |\n";
    let miss_tbl = "| Model | Input | Output |\n| --- | --- | --- |\n| o3 | $2 | $8 |\n";
    let (extra, missing) = (format!("{SEC}{extra_tbl}"), format!("{SEC}{miss_tbl}"));
    let row = "| gpt-4o | $2.50 | $10.00 | $1.25 |\n";
    let bad_unit = FIXTURE.replace("Prices per 1M tokens.", "Prices per 1K tokens.");
    assert!(matches!(p(&extra), Err(ParseError::UnknownColumn(_, _))));
    assert!(matches!(p(&missing), Err(ParseError::MissingColumn(_, _))));
    assert!(matches!(p(&bad_unit), Err(ParseError::UnknownUnit(_))));
    let bad_model = "| gpt-4o (beta) | $2.50 | $10.00 | $1.25 |";
    assert!(matches!(row_err(bad_model), Err(ParseError::InvalidModel(_, _))));
    assert!(matches!(row_err(&format!("{row}extra")), Err(ParseError::UnexpectedLine(_, _))));
    assert!(matches!(row_err(&format!("{row}{row}")), Err(ParseError::DuplicateModel(_, _))));
    let short_row = "| gpt-4o | $2.50 | $10.00 |";
    assert!(matches!(row_err(short_row), Err(ParseError::ColumnCountMismatch(_, 4, 3))));
    assert!(matches!(p("# Pricing\n"), Err(ParseError::MissingSection(_))));
    for bad_row in [
        "| tts-1 | $15.00 / 1M characters | $1.00 | - |",
        "| gpt-4o | €2.50 | $10.00 | $1.25 |",
        "| gpt-4o | - | $10.00 | $1.25 |",
        "| gpt-4o | $2.50 | - | $1.25 |",
        "| gpt-4o | $0.00 | $10.00 | $1.25 |",
        "| gpt-4o | $2.50 | $0 | $1.25 |",
        "| gpt-4o | $2.50 | $10.00 | $0.000 |",
        "| gpt-4o | -$2.50 | $10.00 | $1.25 |",
        "| gpt-4o | $-2.50 | $10.00 | $1.25 |",
        "| gpt-4o | $0.0000000001 | $10.00 | $1.25 |",
        "| gpt-4o |  | $10.00 | $1.25 |",
    ] {
        assert!(matches!(row_err(bad_row), Err(ParseError::InvalidPrice(_, _, _))));
    }
    run(async {
        let id = SourceId::new(OPENAI_SOURCE_ID)?;
        let src = OpenAiPricingSource::new(id, || ready(Ok(extra.clone())));
        assert!(matches!(src.fetch().await, Err(SourceError::Parse(_))));
        Ok(())
    })
}

#[test]
fn run_once_skips_unchanged_writes_only_changed_and_reports_failures() -> TestResult {
    run(async {
        let initial = parse_official_pricing(FIXTURE)?;
        let edited = FIXTURE.replace(
            "| gpt-4o-mini | $0.15 | $0.60 | $0.075 |",
            "| gpt-4o-mini | $0.15 | $0.70 | $0.075 |",
        );
        let q = seq(vec![
            Ok(FIXTURE.to_owned()),
            Ok(format!("{edited}| gpt-4o-next | $1.00 | $4.00 | $0.25 |\n")),
            Ok(format!("{HEAD}| gpt-4o | $0.00 | $10.00 | $1.25 |\n")),
            Err("http 503".to_owned()),
        ]);
        let src = OpenAiPricingSource::new(SourceId::new(OPENAI_SOURCE_ID)?, || ready(pop(&q)));
        let sink = MemSink(Mutex::new((initial, Vec::new())));
        let (fs, clk) = (RecordingFailureSink::new(), FixedClock(Mutex::new(1_000)));
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Unchanged { checked: 29 });
        assert!(lock(&sink.0).1.is_empty() && fs.take().is_empty());
        *lock(&clk.0) = 2_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, written(2, 28)?);
        let want = vec![
            (Key::new("gpt-4o-mini")?, simple(150, 75, 700), UnixMillis(2_000)),
            (Key::new("gpt-4o-next")?, simple(1_000, 250, 4_000), UnixMillis(2_000)),
        ];
        assert_eq!(lock(&sink.0).1, want);
        *lock(&clk.0) = 3_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let f1 = fs.take();
        assert_eq!((lock(&sink.0).1.len(), f1.len()), (2, 1));
        assert!(matches!(f1[0].reason, FailureReason::Source(SourceError::Parse(_))));
        *lock(&clk.0) = 4_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let f2 = fs.take();
        let want_err = FailureReason::Source(SourceError::Fetch("http 503".to_owned()));
        assert_eq!((lock(&sink.0).1.len(), f2.len(), &f2[0].reason), (2, 1, &want_err));
        Ok(())
    })
}

#[test]
fn official_price_sink_bridges_price_versions_and_rejects_lossy_categories() -> TestResult {
    use LossyPriceError::UnsupportedCategories;
    use OfficialSinkError::Lossy;
    let e1 = OfficialPriceSink::new(MemPv::default(), VersionOrigin(String::new()));
    let e2 = OfficialPriceSink::new(MemPv::default(), VersionOrigin("a\0b".to_owned()));
    assert_eq!(e1.err(), Some(ConfigError::EmptyOrigin));
    assert_eq!(e2.err(), Some(ConfigError::NulInOrigin));
    run(async {
        let rows = "| gpt-4o | $2.50 | $10.00 | $1.25 |\n\
| gpt-4o-mini | $0.15 | $0.60 | $0.075 |\n| o3-pro | $20.00 | $80.00 | - |\n";
        let base = format!("{HEAD}{rows}");
        let q = seq(vec![
            Ok(base.clone()),
            Ok(base.clone()),
            Ok(base.replace("$10.00", "$12.00")),
            Ok(FIXTURE.to_owned()),
        ]);
        let src = OpenAiPricingSource::new(SourceId::new(OPENAI_SOURCE_ID)?, || ready(pop(&q)));
        let origin = VersionOrigin("openai-pricing-md".to_owned());
        let sink = OfficialPriceSink::new(MemPv::default(), origin)?;
        let (fs, clk) = (RecordingFailureSink::new(), FixedClock(Mutex::new(10_000)));
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, written(3, 0)?);
        assert_eq!(lock(&sink.store().0).len(), 3);
        *lock(&clk.0) = 20_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Unchanged { checked: 3 });
        assert_eq!(lock(&sink.store().0).len(), 3);
        *lock(&clk.0) = 30_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, written(1, 2)?);
        let out = lock(&sink.store().0).clone();
        assert_eq!(out.len(), 4);
        assert_eq!(
            (out[3].platform.0.as_str(), out[3].model.0.as_str(), out[3].prices.output),
            ("openai", "gpt-4o", usd(12_000))
        );
        assert!(fs.take().is_empty());
        *lock(&clk.0) = 40_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let lossy = fs.take();
        assert_eq!(lossy.len(), 1);
        assert!(matches!(lossy[0].reason, FailureReason::Store(Lossy(_, UnsupportedCategories))));
        Ok(())
    })
}
