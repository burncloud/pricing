use billing::model::TokenPrices;
use kernel::model::{Currency, Money};

use crate::{
    check_change_ratio, evaluate, ratio_to_reason, BlockReason, ChangeThreshold, FetchStatus,
    GuardInput, MappingStatus, PriceKind, RatioCheck, ThresholdError, Verdict,
};

struct Case {
    name: &'static str,
    input: GuardInput,
    expected: Verdict,
}

const fn money(currency: Currency, minor_units: u64) -> Money {
    Money::new(currency, minor_units)
}

const fn usd(input: u64, cached_input: u64, output: u64) -> TokenPrices {
    TokenPrices::new(
        money(Currency::Usd, input),
        money(Currency::Usd, cached_input),
        money(Currency::Usd, output),
    )
}

const fn cny(input: u64, cached_input: u64, output: u64) -> TokenPrices {
    TokenPrices::new(
        money(Currency::Cny, input),
        money(Currency::Cny, cached_input),
        money(Currency::Cny, output),
    )
}

fn pct(value: u64) -> ChangeThreshold {
    match ChangeThreshold::new(value) {
        Ok(limit) => limit,
        Err(err) => panic!("expected valid threshold {value}, got {err}"),
    }
}

fn pass(
    name: &'static str,
    previous: Option<TokenPrices>,
    current: Option<TokenPrices>,
    limit: ChangeThreshold,
) -> Case {
    let input = GuardInput::new(
        FetchStatus::Succeeded,
        previous,
        current,
        MappingStatus::Mapped,
        limit,
    );
    Case {
        name,
        input,
        expected: Verdict::Pass,
    }
}

fn block(name: &'static str, input: GuardInput, reasons: impl Into<Vec<BlockReason>>) -> Case {
    Case {
        name,
        input,
        expected: Verdict::Block(reasons.into()),
    }
}

fn ok_in(
    previous: Option<TokenPrices>,
    current: Option<TokenPrices>,
    mapping: MappingStatus,
    limit: ChangeThreshold,
) -> GuardInput {
    GuardInput::new(FetchStatus::Succeeded, previous, current, mapping, limit)
}

const fn chg(
    kind: PriceKind,
    previous: u64,
    current: u64,
    threshold: ChangeThreshold,
) -> BlockReason {
    BlockReason::PriceChange {
        kind,
        previous,
        current,
        threshold,
    }
}

const fn zp(kind: PriceKind) -> BlockReason {
    BlockReason::ZeroPrice { kind }
}

const fn zprev(kind: PriceKind, current: u64) -> BlockReason {
    BlockReason::ZeroPreviousPrice { kind, current }
}

const fn cm(kind: PriceKind, previous: Currency, current: Currency) -> BlockReason {
    BlockReason::CurrencyMismatch {
        kind,
        previous,
        current,
    }
}

fn run_cases(cases: &[Case]) {
    for case in cases {
        let actual = evaluate(&case.input);
        assert_eq!(actual, case.expected, "case: {}", case.name);
        match &case.expected {
            Verdict::Pass => {
                assert!(actual.is_pass(), "case: {}", case.name);
                assert!(actual.reasons().is_empty(), "case: {}", case.name);
            }
            Verdict::Block(reasons) => {
                assert!(!actual.is_pass(), "case: {}", case.name);
                assert_eq!(actual.reasons(), reasons.as_slice(), "case: {}", case.name);
            }
        }
    }
}

#[test]
fn threshold_construction_and_default_bounds() {
    let default = ChangeThreshold::default();
    assert_eq!(default.as_percent(), 50);
    assert_eq!(ChangeThreshold::new(50), Ok(default));
    assert_eq!(ChangeThreshold::MIN_PERCENT, 1);
    assert_eq!(ChangeThreshold::DEFAULT_PERCENT, 50);
    assert_eq!(ChangeThreshold::MAX_PERCENT, 10_000);

    let over = |value| Err(ThresholdError::ExceedsMax { value, max: 10_000 });
    let table = [
        (0, Err(ThresholdError::Zero)),
        (1, Ok(1)),
        (49, Ok(49)),
        (50, Ok(50)),
        (200, Ok(200)),
        (10_000, Ok(10_000)),
        (10_001, over(10_001)),
        (u64::MAX, over(u64::MAX)),
    ];
    for (raw, expected) in table {
        let actual = ChangeThreshold::new(raw).map(ChangeThreshold::as_percent);
        assert_eq!(actual, expected, "raw threshold: {raw}");
    }
}

#[test]
fn table_pass_fetch_failed_mapping_missing_and_first_fetch() {
    let t50 = ChangeThreshold::default();
    let base = usd(1_000_000_000, 200_000_000, 4_000_000_000);
    let mapped = MappingStatus::Mapped;
    let unmapped = MappingStatus::Failed;

    let cases = [
        pass("unchanged_prices_pass", Some(base), Some(base), t50),
        pass("first_fetch_passes", None, Some(base), t50),
        block(
            "first_fetch_mapping_failed",
            ok_in(None, Some(base), unmapped, t50),
            [BlockReason::MappingFailed],
        ),
        block(
            "first_fetch_missing_price",
            ok_in(None, None, mapped, t50),
            [BlockReason::MissingPrice],
        ),
        block(
            "succeeded_missing_price_with_previous",
            ok_in(Some(base), None, mapped, t50),
            [BlockReason::MissingPrice],
        ),
        block(
            "fetch_failed_short_circuits_missing_and_mapping",
            GuardInput::new(FetchStatus::Failed, Some(base), None, unmapped, t50),
            [BlockReason::FetchFailed],
        ),
        block(
            "fetch_failed_short_circuits_zero_currency_and_change",
            GuardInput::new(
                FetchStatus::Failed,
                Some(cny(100, 0, 100)),
                Some(usd(0, 50, 500)),
                unmapped,
                t50,
            ),
            [BlockReason::FetchFailed],
        ),
        block(
            "mapping_failed_with_valid_prices",
            ok_in(Some(base), Some(base), unmapped, t50),
            [BlockReason::MappingFailed],
        ),
    ];
    run_cases(&cases);
}

#[test]
fn table_price_change_boundaries_drops_and_custom_thresholds() {
    let low = pct(1);
    let mid = ChangeThreshold::default();
    let wide = pct(200);
    let cap = pct(10_000);
    let one = 1_000_000_000;
    let base = usd(one, one, one);
    let m = MappingStatus::Mapped;
    let (inp, cad, out) = (PriceKind::Input, PriceKind::CachedInput, PriceKind::Output);

    let cases = [
        pass(
            "one_nano_below_up_and_down_50_percent",
            Some(base),
            Some(usd(1_499_999_999, 500_000_001, one)),
            mid,
        ),
        block(
            "exact_up_50_percent_input",
            ok_in(Some(base), Some(usd(1_500_000_000, one, one)), m, mid),
            [chg(inp, one, 1_500_000_000, mid)],
        ),
        block(
            "exact_down_50_percent_cached_input",
            ok_in(Some(base), Some(usd(one, 500_000_000, one)), m, mid),
            [chg(cad, one, 500_000_000, mid)],
        ),
        block(
            "strictly_above_50_percent_output",
            ok_in(Some(base), Some(usd(one, one, 1_500_000_001)), m, mid),
            [chg(out, one, 1_500_000_001, mid)],
        ),
        block(
            "strictly_below_down_50_percent_output",
            ok_in(Some(base), Some(usd(one, one, 499_999_999)), m, mid),
            [chg(out, one, 499_999_999, mid)],
        ),
        pass(
            "indivisible_101_at_50_percent_diff_50_passes",
            Some(usd(101, 101, 101)),
            Some(usd(151, 51, 101)),
            mid,
        ),
        block(
            "indivisible_101_at_50_percent_diff_51_blocks",
            ok_in(Some(usd(101, 101, 101)), Some(usd(152, 50, 101)), m, mid),
            [chg(inp, 101, 152, mid), chg(cad, 101, 50, mid)],
        ),
        block(
            "min_threshold_1_percent_boundary",
            ok_in(Some(usd(101, 100, 100)), Some(usd(102, 101, 99)), m, low),
            [chg(cad, 100, 101, low), chg(out, 100, 99, low)],
        ),
        block(
            "high_threshold_200_percent_allows_drop_and_299",
            ok_in(Some(usd(100, 100, 100)), Some(usd(299, 1, 300)), m, wide),
            [chg(out, 100, 300, wide)],
        ),
        block(
            "max_threshold_10000_percent_boundary",
            ok_in(Some(usd(1, 1, 1)), Some(usd(100, 101, 1)), m, cap),
            [chg(cad, 1, 101, cap)],
        ),
    ];
    run_cases(&cases);
}

#[test]
fn table_zero_prices_zero_previous_currency_and_order() {
    let t50 = ChangeThreshold::default();
    let base = usd(100, 200, 300);
    let (m, f) = (MappingStatus::Mapped, MappingStatus::Failed);
    let (inp, cad, out) = (PriceKind::Input, PriceKind::CachedInput, PriceKind::Output);
    let mixed_prev = TokenPrices::new(
        money(Currency::Cny, 100),
        money(Currency::Usd, 0),
        money(Currency::Usd, 100),
    );

    let cases = [
        block(
            "zero_input_no_duplicate_price_change",
            ok_in(Some(base), Some(usd(0, 200, 300)), m, t50),
            [zp(inp)],
        ),
        block(
            "zero_cached_input",
            ok_in(Some(base), Some(usd(100, 0, 300)), m, t50),
            [zp(cad)],
        ),
        block(
            "zero_output",
            ok_in(Some(base), Some(usd(100, 200, 0)), m, t50),
            [zp(out)],
        ),
        block(
            "zero_prices_on_first_fetch_ordered",
            ok_in(None, Some(usd(0, 0, 0)), m, t50),
            [zp(inp), zp(out)],
        ),
        pass(
            "no_cache_price_on_first_fetch_passes",
            None,
            Some(usd(100, 0, 300)),
            t50,
        ),
        pass(
            "no_cache_price_unchanged_passes",
            Some(usd(100, 0, 300)),
            Some(usd(100, 0, 300)),
            t50,
        ),
        block(
            "cache_price_appearing_needs_confirmation",
            ok_in(Some(usd(100, 0, 300)), Some(usd(100, 200, 300)), m, t50),
            [zprev(cad, 200)],
        ),
        block(
            "zero_to_zero_only_zero_price",
            ok_in(Some(usd(0, 200, 300)), Some(usd(0, 200, 300)), m, t50),
            [zp(inp)],
        ),
        block(
            "zero_previous_to_nonzero_ordered",
            ok_in(Some(usd(0, 0, 0)), Some(usd(1, 2, 3)), m, t50),
            [zprev(inp, 1), zprev(cad, 2), zprev(out, 3)],
        ),
        block(
            "currency_mismatch_blocks_equal_amounts",
            ok_in(Some(cny(100, 200, 300)), Some(base), m, t50),
            [
                cm(inp, Currency::Cny, Currency::Usd),
                cm(cad, Currency::Cny, Currency::Usd),
                cm(out, Currency::Cny, Currency::Usd),
            ],
        ),
        block(
            "mapping_failed_before_missing_price",
            ok_in(Some(base), None, f, t50),
            [BlockReason::MappingFailed, BlockReason::MissingPrice],
        ),
        block(
            "multi_reason_order_across_all_categories",
            ok_in(Some(mixed_prev), Some(usd(0, 50, 200)), f, t50),
            [
                BlockReason::MappingFailed,
                zp(inp),
                cm(inp, Currency::Cny, Currency::Usd),
                zprev(cad, 50),
                chg(out, 100, 200, t50),
            ],
        ),
        block(
            "all_three_price_changes_ordered",
            ok_in(Some(base), Some(usd(150, 100, 450)), m, t50),
            [
                chg(inp, 100, 150, t50),
                chg(cad, 200, 100, t50),
                chg(out, 300, 450, t50),
            ],
        ),
    ];
    run_cases(&cases);
}

#[test]
fn table_u64_extremes_use_u128_precisely() {
    let (t1, t50, t10k) = (pct(1), ChangeThreshold::default(), pct(10_000));
    let m = MappingStatus::Mapped;
    let (inp, cad, out) = (PriceKind::Input, PriceKind::CachedInput, PriceKind::Output);
    let ten_e19 = 10_000_000_000_000_000_000;
    let all_max = usd(u64::MAX, u64::MAX, u64::MAX);

    let cases = [
        pass(
            "u64_max_unchanged_at_max_threshold",
            Some(all_max),
            Some(all_max),
            t10k,
        ),
        pass(
            "u64_max_minus_one_at_1_percent",
            Some(all_max),
            Some(usd(u64::MAX - 1, u64::MAX, u64::MAX)),
            t1,
        ),
        block(
            "scaled_u64_values_use_u128_precisely",
            ok_in(
                Some(usd(ten_e19, ten_e19, 1)),
                Some(usd(
                    14_999_999_999_999_999_999,
                    15_000_000_000_000_000_000,
                    u64::MAX,
                )),
                m,
                t50,
            ),
            [
                chg(cad, ten_e19, 15_000_000_000_000_000_000, t50),
                chg(out, 1, u64::MAX, t50),
            ],
        ),
        block(
            "u64_max_drop_to_one",
            ok_in(
                Some(usd(u64::MAX, 100, 100)),
                Some(usd(1, 100, 100)),
                m,
                t50,
            ),
            [chg(inp, u64::MAX, 1, t50)],
        ),
    ];
    run_cases(&cases);
}

#[test]
fn table_u128_overflow_boundaries_and_reason_mapping() {
    let (t50, t10k) = (ChangeThreshold::default(), pct(10_000));
    let (inp, cad, out) = (PriceKind::Input, PriceKind::CachedInput, PriceKind::Output);
    let (max_diff, max_p50, max_p10k) = (u128::MAX / 100, u128::MAX / 50, u128::MAX / 10_000);
    let ratio_table = [
        ("lhs_max_ok", 1, max_diff + 1, 50, RatioCheck::Exceeded),
        ("lhs_overflow_up", 1, max_diff + 2, 50, RatioCheck::Overflow),
        (
            "lhs_overflow_down",
            max_diff + 2,
            1,
            50,
            RatioCheck::Overflow,
        ),
        ("rhs_max_ok_50", max_p50, max_p50, 50, RatioCheck::Within),
        (
            "rhs_overflow_50",
            max_p50 + 1,
            max_p50 + 1,
            50,
            RatioCheck::Overflow,
        ),
        (
            "rhs_max_ok_10k",
            max_p10k,
            max_p10k,
            10_000,
            RatioCheck::Within,
        ),
        (
            "rhs_overflow_10k",
            max_p10k + 1,
            max_p10k + 1,
            10_000,
            RatioCheck::Overflow,
        ),
        (
            "lhs_ok_rhs_overflow",
            max_diff + 1,
            1,
            100,
            RatioCheck::Overflow,
        ),
    ];
    for (name, prev, curr, limit, expected) in ratio_table {
        assert_eq!(
            check_change_ratio(prev, curr, limit),
            expected,
            "ratio: {name}"
        );
    }

    assert_eq!(ratio_to_reason(RatioCheck::Within, inp, 10, 12, t50), None);
    assert_eq!(
        ratio_to_reason(RatioCheck::Exceeded, cad, 10, 15, t50),
        Some(chg(cad, 10, 15, t50))
    );
    assert_eq!(
        ratio_to_reason(RatioCheck::Overflow, out, u64::MAX, 1, t10k),
        Some(BlockReason::PriceChangeOverflow {
            kind: out,
            previous: u64::MAX,
            current: 1,
            threshold: t10k,
        })
    );
}

#[test]
fn block_reason_codes_are_stable() {
    let (t50, t10k) = (ChangeThreshold::default(), pct(10_000));
    let (inp, cad, out) = (PriceKind::Input, PriceKind::CachedInput, PriceKind::Output);
    let overflow = |kind| BlockReason::PriceChangeOverflow {
        kind,
        previous: u64::MAX,
        current: 1,
        threshold: t10k,
    };
    let cases = [
        (BlockReason::FetchFailed, "fetch_failed"),
        (BlockReason::MappingFailed, "mapping_failed"),
        (BlockReason::MissingPrice, "missing_price"),
        (
            BlockReason::UnsupportedCurrency {
                kind: inp,
                currency: Currency::Usd,
            },
            "unsupported_currency:input",
        ),
        (zp(inp), "zero_price:input"),
        (zp(cad), "zero_price:cached_input"),
        (zp(out), "zero_price:output"),
        (
            cm(inp, Currency::Cny, Currency::Usd),
            "currency_mismatch:input",
        ),
        (
            cm(cad, Currency::Cny, Currency::Usd),
            "currency_mismatch:cached_input",
        ),
        (
            cm(out, Currency::Cny, Currency::Usd),
            "currency_mismatch:output",
        ),
        (zprev(inp, 50), "zero_previous_price:input"),
        (zprev(cad, 50), "zero_previous_price:cached_input"),
        (zprev(out, 50), "zero_previous_price:output"),
        (chg(inp, 100, 200, t50), "price_change:input"),
        (chg(cad, 100, 200, t50), "price_change:cached_input"),
        (chg(out, 100, 200, t50), "price_change:output"),
        (overflow(inp), "price_change_overflow:input"),
        (overflow(cad), "price_change_overflow:cached_input"),
        (overflow(out), "price_change_overflow:output"),
    ];
    for (reason, expected) in cases {
        assert_eq!(reason.code(), expected);
        assert_eq!(reason.to_string(), expected);
        assert!(!expected.contains(','));
    }
}
