//! `OpenAI` 官网价适配离线集成测试。

use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::future::{ready, Future};
use std::num::NonZeroUsize;
use std::sync::{Mutex, MutexGuard, PoisonError};

use billing::errors::{PriceVersionError as Pve, PriceVersionRejection as Pvr};
use billing::model::{
    DiscountScope as Ds, DiscountVersion as Dv, OfficialPriceVersion as Ov,
    SellingPriceVersion as Sv, VersionOrigin,
};
use billing::ports::PriceVersions;
use kernel::model::{
    ChannelId as Cid, Currency, ModelId as Mid, Money, PlatformId as Pid, UnixMillis as Ms,
};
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
type Pv<T> = Result<T, Pve<MemErr>>;
type Sr<T> = Result<T, MemErr>;

const FIXTURE: &str = include_str!("fixtures/openai_standard_pricing.md");
const SEC: &str = "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n";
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
    Money::new(Currency::Usd, milli * 1_000_000)
}
fn ctx(v: [u64; 5]) -> ContextTokenPrices {
    let o = |x| (x > 0).then(|| usd(x));
    ContextTokenPrices::new(usd(v[0]), o(v[1]), usd(v[2]), o(v[3]), o(v[4]))
}
fn simple(i: u64, c: u64, o: u64) -> Val {
    Val::new(ctx([i, c, o, 0, 0]), None)
}
fn unch(checked: usize) -> RunOutcome {
    RunOutcome::Unchanged { checked }
}
fn written(n: usize, unchanged: usize) -> Result<RunOutcome, &'static str> {
    let written = NonZeroUsize::new(n).ok_or("nz")?;
    Ok(RunOutcome::Written { written, unchanged })
}
fn rec(k: &str, v: Val, t: u64) -> Result<(Key, Val, Ms), ConfigError> {
    Ok((Key::new(k)?, v, Ms::new(t)))
}
fn chk(input: &str, ok: fn(&ParseError) -> bool) {
    let res = parse_official_pricing(input);
    assert!(res.as_ref().is_err_and(ok));
}
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}
fn unused<T: Send>() -> impl Future<Output = Pv<T>> + Send {
    ready(Err(Pve::Storage(MemErr("unused"))))
}
fn pop(q: &Mutex<VecDeque<Result<String, String>>>) -> Result<String, String> {
    lock(q).pop_front().unwrap_or_else(|| Err("empty".into()))
}
struct FixedClock(Mutex<u64>);
impl Clock for FixedClock {
    fn now(&self) -> Ms {
        Ms::new(*lock(&self.0))
    }
}
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("内存存储错误：{0}")]
struct MemErr(&'static str);
type SinkState = (BTreeMap<Key, Val>, Vec<(Key, Val, Ms)>);
struct MemSink(Mutex<SinkState>);
impl VersionSink<Key, Val> for MemSink {
    type Error = MemErr;
    fn current(&self, k: &Key, _: Ms) -> impl Future<Output = Sr<Option<Val>>> + Send {
        ready(Ok(lock(&self.0).0.get(k).copied()))
    }
    fn write(&self, k: Key, v: Val, at: Ms) -> impl Future<Output = Sr<()>> + Send {
        let mut g = lock(&self.0);
        g.0.insert(k.clone(), v);
        g.1.push((k, v, at));
        ready(Ok(()))
    }
}
#[derive(Default)]
struct MemPv(Mutex<Vec<Ov>>);
impl PriceVersions for MemPv {
    type Error = MemErr;
    fn insert_official(&self, v: Ov) -> impl Future<Output = Pv<()>> + Send {
        let mut g = lock(&self.0);
        let same = |r: &Ov| {
            r.platform == v.platform && r.model == v.model && r.effective_at == v.effective_at
        };
        if g.iter().any(same) {
            return ready(Err(Pve::Rejected(Pvr::DuplicateEffectiveAt)));
        }
        g.push(v);
        ready(Ok(()))
    }
    fn official_at(&self, p: &Pid, m: &Mid, at: Ms) -> impl Future<Output = Pv<Ov>> + Send {
        let found = lock(&self.0)
            .iter()
            .filter(|r| &r.platform == p && &r.model == m && r.effective_at <= at)
            .max_by_key(|r| r.effective_at)
            .cloned();
        ready(found.ok_or(Pve::Rejected(Pvr::NoEffectiveVersion)))
    }
    fn insert_discount(&self, _: Dv) -> impl Future<Output = Pv<()>> + Send {
        unused()
    }
    fn discount_at(&self, _: &Cid, _: &Ds, _: Ms) -> impl Future<Output = Pv<Dv>> + Send {
        unused()
    }
    fn insert_selling(&self, _: Sv) -> impl Future<Output = Pv<()>> + Send {
        unused()
    }
    fn selling_at(&self, _: &Cid, _: &Mid, _: Ms) -> impl Future<Output = Pv<Sv>> + Send {
        unused()
    }
}
#[test]
fn fixture_parses_all_models_and_token_price_categories() -> TestResult {
    assert_eq!(OPENAI_PLATFORM_ID, "openai");
    assert_eq!(OPENAI_SOURCE_ID, "openai-official");
    assert!(OPENAI_PRICING_URL.starts_with("https://developers.openai.com/"));
    let parsed = parse_official_pricing(FIXTURE)?;
    assert_eq!(parsed.len(), 29);
    for ((name, std_v), long_v) in TIERED_STD.into_iter().zip(TIERED_LONG) {
        let expected = Val::new(ctx(std_v), Some(ctx(long_v)));
        assert_eq!(parsed.get(&Key::new(name)?), Some(&expected), "{name}");
    }
    for (name, [input, cached, output]) in SIMPLE_EXPECTED {
        let want = simple(input, cached, output);
        assert_eq!(parsed.get(&Key::new(name)?), Some(&want), "{name}");
    }
    let batch = "\nBatch\n\n### Batch pricing data\n| Model | Input | Output | Cached input |\n\
| --- | --- | --- | --- |\n| gpt-4o | $1.25 | $5.00 | - |\n";
    let with_batch = format!("{FIXTURE}{batch}");
    assert_eq!(parse_official_pricing(&with_batch)?, parsed);
    Ok(())
}
#[test]
fn rejects_unknown_columns_units_and_missing_or_non_positive_prices() -> TestResult {
    use ParseError as Pe;
    let row = |r: &str| format!("{HEAD}{r}\n");
    let extra_tbl = "| Model | Input | Output | Cached input | Tier |\n\
| --- | --- | --- | --- | --- |\n| gpt-4o | $2.50 | $10.00 | $1.25 | std |\n";
    let miss_tbl = "| Model | Input | Output |\n| --- | --- | --- |\n| o3 | $2 | $8 |\n";
    let (extra, missing) = (format!("{SEC}{extra_tbl}"), format!("{SEC}{miss_tbl}"));
    let ok_row = "| gpt-4o | $2.50 | $10.00 | $1.25 |\n";
    let bad_unit = FIXTURE.replace("Prices per 1M tokens.", "Prices per 1K tokens.");
    chk(&extra, |e| matches!(e, Pe::UnknownColumn(_, _)));
    chk(&missing, |e| matches!(e, Pe::MissingColumn(_, _)));
    chk(&bad_unit, |e| matches!(e, Pe::UnknownUnit(_)));
    let bad_m = row("| gpt-4o (beta) | $2.50 | $10.00 | $1.25 |");
    let ext_ln = row(&format!("{ok_row}extra"));
    let dup_ln = row(&format!("{ok_row}{ok_row}"));
    let sr = row("| gpt-4o | $2.50 | $10.00 |");
    chk(&bad_m, |e| matches!(e, Pe::InvalidModel(_, _)));
    chk(&ext_ln, |e| matches!(e, Pe::UnexpectedLine(_, _)));
    chk(&dup_ln, |e| matches!(e, Pe::DuplicateModel(_, _)));
    chk(&sr, |e| matches!(e, Pe::ColumnCountMismatch(_, 4, 3)));
    chk("# Pricing\n", |e| matches!(e, Pe::MissingSection(_)));
    for r in [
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
        chk(&row(r), |e| matches!(e, Pe::InvalidPrice(_, _, _)));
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
    use FailureReason as Fr;
    use SourceError as Se;
    run(async {
        let initial = parse_official_pricing(FIXTURE)?;
        let edited = FIXTURE.replace(
            "| gpt-4o-mini | $0.15 | $0.60 | $0.075 |",
            "| gpt-4o-mini | $0.15 | $0.70 | $0.075 |",
        );
        let edited = edited.trim_end();
        let q = Mutex::new(VecDeque::from([
            Ok(FIXTURE.to_owned()),
            Ok(format!(
                "{edited}\n| gpt-4o-next | $1.00 | $4.00 | $0.25 |\n"
            )),
            Ok(format!("{HEAD}| gpt-4o | $0.00 | $10.00 | $1.25 |\n")),
            Err("http 503".to_owned()),
        ]));
        let src = OpenAiPricingSource::new(SourceId::new(OPENAI_SOURCE_ID)?, || ready(pop(&q)));
        let sink = MemSink(Mutex::new((initial, Vec::new())));
        let (fs, clk) = (RecordingFailureSink::new(), FixedClock(Mutex::new(1_000)));
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, unch(29));
        assert!(lock(&sink.0).1.is_empty() && fs.take().is_empty());
        *lock(&clk.0) = 2_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, written(2, 28)?);
        let want = vec![
            rec("gpt-4o-mini", simple(150, 75, 700), 2_000)?,
            rec("gpt-4o-next", simple(1_000, 250, 4_000), 2_000)?,
        ];
        assert_eq!(lock(&sink.0).1, want);
        *lock(&clk.0) = 3_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let f1 = fs.take();
        assert_eq!((lock(&sink.0).1.len(), f1.len()), (2, 1));
        assert!(matches!(f1[0].reason, Fr::Source(Se::Parse(_))));
        *lock(&clk.0) = 4_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let f2 = fs.take();
        let want_err = Fr::Source(Se::Fetch("http 503".to_owned()));
        assert_eq!((lock(&sink.0).1.len(), f2.len()), (2, 1));
        assert_eq!(f2[0].reason, want_err);
        Ok(())
    })
}
#[test]
fn official_price_sink_bridges_price_versions_and_rejects_lossy_categories() -> TestResult {
    use FailureReason as Fr;
    use LossyPriceError::UnsupportedCategories as Uc;
    use OfficialSinkError::Lossy;
    let empty_res = OfficialPriceSink::new(MemPv::default(), VersionOrigin::new(String::new()));
    let nul_res = OfficialPriceSink::new(MemPv::default(), VersionOrigin::new("a\0b".to_owned()));
    assert_eq!(empty_res.err(), Some(ConfigError::EmptyOrigin));
    assert_eq!(nul_res.err(), Some(ConfigError::NulInOrigin));
    run(async {
        let rows = "| gpt-4o | $2.50 | $10.00 | $1.25 |\n\
| gpt-4o-mini | $0.15 | $0.60 | $0.075 |\n| o3-pro | $20.00 | $80.00 | - |\n";
        let base = format!("{HEAD}{rows}");
        let q = Mutex::new(VecDeque::from([
            Ok(base.clone()),
            Ok(base.clone()),
            Ok(base.replace("$10.00", "$12.00")),
            Ok(FIXTURE.to_owned()),
        ]));
        let src = OpenAiPricingSource::new(SourceId::new(OPENAI_SOURCE_ID)?, || ready(pop(&q)));
        let origin = VersionOrigin::new("openai-pricing-md".to_owned());
        let sink = OfficialPriceSink::new(MemPv::default(), origin)?;
        let (fs, clk) = (RecordingFailureSink::new(), FixedClock(Mutex::new(10_000)));
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, written(3, 0)?);
        assert_eq!(lock(&sink.store().0).len(), 3);
        *lock(&clk.0) = 20_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, unch(3));
        assert_eq!(lock(&sink.store().0).len(), 3);
        *lock(&clk.0) = 30_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, written(1, 2)?);
        let out = lock(&sink.store().0).clone();
        assert_eq!(out.len(), 4);
        let last = &out[3];
        assert_eq!(last.id.0, "openai:gpt-4o:30000");
        assert_eq!(last.platform.0, "openai");
        assert_eq!(last.model.0, "gpt-4o");
        assert_eq!(last.prices.output, usd(12_000));
        assert_eq!(fs.take(), []);
        *lock(&clk.0) = 40_000;
        assert_eq!(run_once(&src, &sink, &fs, &clk).await, RunOutcome::Failed);
        let lossy = fs.take();
        assert_eq!(lossy.len(), 1);
        assert!(matches!(lossy[0].reason, Fr::Store(Lossy(_, Uc))));
        Ok(())
    })
}
#[test]
fn lossy_price_error_discriminants_remain_stable() {
    assert_eq!(LossyPriceError::UnsupportedCategories as isize, 0);
    assert_eq!(LossyPriceError::MixedCurrency as isize, 1);
    assert_eq!(LossyPriceError::UnsupportedCurrency as isize, 2);
}

#[test]
fn sink_preserves_duplicate_error_and_checks_currency_before_eliding_missing_cache() -> TestResult {
    run(async {
        let origin = VersionOrigin::new("openai-pricing-md".to_owned());
        let sink = OfficialPriceSink::new(MemPv::default(), origin)?;
        let (key, value, at) = rec("gpt-4o", simple(100, 0, 200), 1)?;
        sink.write(key.clone(), value, at).await?;
        assert_eq!(sink.current(&key, at).await?, Some(value));
        assert_eq!(
            sink.write(key.clone(), value, at).await,
            Err(OfficialSinkError::Store(Pve::Rejected(
                Pvr::DuplicateEffectiveAt
            )))
        );
        lock(&sink.store().0)[0].prices.cached_input.currency = Currency::Cny;
        assert_eq!(
            sink.current(&key, at).await,
            Err(OfficialSinkError::Lossy(
                key,
                LossyPriceError::MixedCurrency
            ))
        );
        Ok(())
    })
}

#[test]
fn model_key_formatting_and_to_token_prices_reject_each_lossy_and_mixed_case() -> TestResult {
    let key = Key::new("gpt-4o")?;
    assert_eq!(key.as_str(), "gpt-4o");
    assert_eq!(key.to_string(), "gpt-4o");
    let cny = |milli: u64| Money::new(Currency::Cny, milli * 1_000_000);
    let cny_prices = Val::new(
        ContextTokenPrices::new(cny(100), None, cny(200), None, None),
        None,
    )
    .to_token_prices()?;
    assert_eq!(
        (cny_prices.input, cny_prices.cached_input, cny_prices.output),
        (cny(100), cny(0), cny(200))
    );
    let only_long = Val::new(ctx([100, 10, 200, 0, 0]), Some(ctx([200, 20, 400, 0, 0])));
    let with_half_hour = Val::new(ctx([100, 10, 200, 50, 0]), None);
    let with_twelve_hour = Val::new(ctx([100, 10, 200, 0, 80]), None);
    for lossy in [only_long, with_half_hour, with_twelve_hour] {
        assert_eq!(
            lossy.to_token_prices(),
            Err(LossyPriceError::UnsupportedCategories)
        );
    }
    let mixed_cached = Val::new(
        ContextTokenPrices::new(usd(100), Some(cny(10)), usd(200), None, None),
        None,
    );
    let mixed_output = Val::new(
        ContextTokenPrices::new(usd(100), Some(usd(10)), cny(200), None, None),
        None,
    );
    for mixed in [mixed_cached, mixed_output] {
        assert_eq!(mixed.to_token_prices(), Err(LossyPriceError::MixedCurrency));
    }
    let ok = Val::new(
        ContextTokenPrices::new(usd(100), None, usd(200), None, None),
        None,
    )
    .to_token_prices()?;
    assert_eq!(
        (ok.input, ok.cached_input, ok.output),
        (usd(100), usd(0), usd(200))
    );
    Ok(())
}
#[test]
fn parse_usd_precision_bounds_and_malformed_digits() -> TestResult {
    let row = |r: &str| format!("{HEAD}{r}\n");
    let parsed = parse_official_pricing(&row("| gpt-4o | $0.000000001 | $1.123456789 | - |"))?;
    let got = parsed.get(&Key::new("gpt-4o")?).ok_or("missing gpt-4o")?;
    assert_eq!(got.standard.input.minor_units, 1);
    assert_eq!(got.standard.output.minor_units, 1_123_456_789);
    assert_eq!(got.standard.cached_input, None);
    for raw in ["$1.", "$1.0000000001", "$.50", "$+1.50", "$1.5a"] {
        let input = row(&format!("| gpt-4o | {raw} | $10.00 | $1.25 |"));
        assert_eq!(
            parse_official_pricing(&input),
            Err(ParseError::InvalidPrice(8, "Input", raw.to_owned())),
            "{raw}"
        );
    }
    Ok(())
}
#[test]
fn parser_checks_separators_section_order_batch_guard_and_exact_line_numbers() -> TestResult {
    let ok_row = "| gpt-4o | $2.50 | $10.00 | $1.25 |\n";
    let hdr = "| Model | Input | Output | Cached input |\n";
    let aligned = format!("{SEC}{hdr}| :--- | ---: | :---: | --- |\n{ok_row}");
    assert_eq!(parse_official_pricing(&aligned)?.len(), 1);
    let pre_standard = format!(
        "Standard\nFlagship models\nPrices per 1M tokens.\n### Standard pricing data\n\n\
{hdr}| --- | --- | --- | --- |\n{ok_row}"
    );
    assert_eq!(
        parse_official_pricing(&pre_standard),
        Err(ParseError::MissingSection("Standard"))
    );
    assert_eq!(
        parse_official_pricing(&format!("{SEC}Batch\n")),
        Err(ParseError::UnexpectedLine(6, "Batch".to_owned()))
    );
    let extra = format!(
        "{SEC}| Model | Input | Output | Cached input | Tier |\n\
| --- | --- | --- | --- | --- |\n| gpt-4o | $2.50 | $10.00 | $1.25 | std |\n"
    );
    assert_eq!(
        parse_official_pricing(&extra),
        Err(ParseError::UnknownColumn(6, "Tier".to_owned()))
    );
    assert_eq!(
        parse_official_pricing(&format!("{SEC}{hdr}not-a-sep\n{ok_row}")),
        Err(ParseError::UnexpectedLine(7, "not-a-sep".to_owned()))
    );
    assert_eq!(
        parse_official_pricing(&format!("{SEC}{hdr}| --- | --- | --- |\n{ok_row}")),
        Err(ParseError::ColumnCountMismatch(7, 4, 3))
    );
    for sep in ["| ::: | --- | --- | --- |", "| -x- | --- | --- | --- |"] {
        assert_eq!(
            parse_official_pricing(&format!("{SEC}{hdr}{sep}\n{ok_row}")),
            Err(ParseError::UnexpectedLine(7, sep.to_owned())),
            "{sep}"
        );
    }
    assert_eq!(
        parse_official_pricing(&format!("{HEAD}{ok_row}extra\n")),
        Err(ParseError::UnexpectedLine(9, "extra".to_owned()))
    );
    assert_eq!(
        parse_official_pricing(&format!(
            "{HEAD}| gpt-4o (beta) | $2.50 | $10.00 | $1.25 |\n"
        )),
        Err(ParseError::InvalidModel(8, "gpt-4o (beta)".to_owned()))
    );
    assert_eq!(
        parse_official_pricing(&format!("{HEAD}{ok_row}{ok_row}")),
        Err(ParseError::DuplicateModel(9, "gpt-4o".to_owned()))
    );
    Ok(())
}

#[test]
fn standard_ends_only_at_verified_new_document_boundary() -> TestResult {
    let note = r#"<a id="background-completion-windows"></a>"#;
    let current = format!(
        "{FIXTURE}\n{note}\n\nContext policy.\nFast\n### Fast pricing data\n| Model | Input |"
    );
    assert_eq!(
        parse_official_pricing(&current)?,
        parse_official_pricing(FIXTURE)?
    );
    for bad in [
        current.replace("Fast\n", "Other\n"),
        current.replace("Context policy.", "| unexpected |"),
        current.replace(note, "<a id='anything'></a>"),
        format!("{FIXTURE}\n{note}\n"),
        format!("{HEAD}| model | $1 | $2 | - |\n\n{note}\nFast\n### Fast pricing data\n"),
    ] {
        assert!(parse_official_pricing(&bad).is_err());
    }
    Ok(())
}

#[test]
fn unexpected_sections_before_fast_pricing_report_the_exact_source_line() {
    let prefix = format!("{FIXTURE}\n<a id=\"background-completion-windows\"></a>\n\nFast\n");
    for row in ["# Other", "<aside>", "Prices per 1K tokens.", "| heading |"] {
        let doc = format!("{prefix}  {row}  \n### Fast pricing data\n");
        assert_eq!(
            parse_official_pricing(&doc),
            Err(ParseError::UnexpectedLine(
                prefix.lines().count() + 1,
                row.to_owned()
            ))
        );
    }
}
