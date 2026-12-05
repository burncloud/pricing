//! 渠道售价纯计算。
//!
//! 售价 = 官网 token 单价 × 渠道售价系数；进价 = 官网单价 × 渠道折扣；售价低于进价拒绝。
//! 输入、缓存输入、输出三类单价分别计算；官网缓存输入单价为 0 表示没有缓存价（T-0068），售价的缓存输入单价仍为 0。全程使用整数纳单位（`10^-9`）与 `u128` 中间乘法，向下取整可能少收，因此统一向上取整到 1 纳单位。

use billing::model::{DiscountRatio, TokenPrices};
use kernel::model::Money;

/// 售价计算失败。
///
/// `ZeroDenominator` 是售价系数或渠道折扣的分母为 0。`ZeroNumerator` 是售价系数分子为 0。
/// `ZeroSellingPrice` 是输入或输出算出的售价为 0（含官网价为 0）；官网缓存输入单价为 0 表示没有缓存价，不算。
/// `MixedCurrency` 是官网价三类单价的币种不一致。
/// `Overflow` 是中间 `u128` 乘法溢出或结果超出 `i64` 纳单位上限。
/// `BelowCost` 是售价低于进价（渠道售价系数低于渠道折扣）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CalcError {
    #[error("售价系数或渠道折扣的分母不能为 0")]
    ZeroDenominator,
    #[error("售价系数分子不能为 0")]
    ZeroNumerator,
    #[error("算出的售价不能为 0")]
    ZeroSellingPrice,
    #[error("官网价三类单价的币种不一致")]
    MixedCurrency,
    #[error("售价计算溢出")]
    Overflow,
    #[error("售价低于进价")]
    BelowCost,
}

/// 售价 = 官网 token 单价 × 渠道售价系数；进价 = 官网单价 × 渠道折扣；售价低于进价拒绝。
///
/// 输入、缓存输入、输出三类单价分别计算，向上取整到 1 纳单位，币种沿用官网价。
/// 渠道无折扣时由调用方给 `discount` 参数传 `1/1`（不是售价系数 `coefficient`）。
///
/// # Errors
///
/// 售价系数或渠道折扣的分母为 0 返回 [`CalcError::ZeroDenominator`]；售价系数分子为 0 返回 [`CalcError::ZeroNumerator`]；
/// 官网价三类币种不一致返回 [`CalcError::MixedCurrency`]；售价低于进价返回 [`CalcError::BelowCost`]；
/// 输入或输出算出的售价为 0（含官网价为 0）返回 [`CalcError::ZeroSellingPrice`]；官网缓存输入单价为 0 表示没有缓存价，售价的缓存输入单价同为 0，不报错；
/// 中间 `u128` 乘法溢出或结果超出 `i64::MAX` 纳单位返回 [`CalcError::Overflow`]。
pub fn selling_prices(
    official: TokenPrices,
    coefficient: DiscountRatio,
    discount: DiscountRatio,
) -> Result<TokenPrices, CalcError> {
    if coefficient.denominator == 0 || discount.denominator == 0 {
        return Err(CalcError::ZeroDenominator);
    }
    if coefficient.numerator == 0 {
        return Err(CalcError::ZeroNumerator);
    }
    let currency = official.input.currency;
    if official.cached_input.currency != currency || official.output.currency != currency {
        return Err(CalcError::MixedCurrency);
    }
    let selling_cross = u128::from(coefficient.numerator)
        .checked_mul(u128::from(discount.denominator))
        .ok_or(CalcError::Overflow)?;
    let cost_cross = u128::from(discount.numerator)
        .checked_mul(u128::from(coefficient.denominator))
        .ok_or(CalcError::Overflow)?;
    if selling_cross < cost_cross {
        return Err(CalcError::BelowCost);
    }
    Ok(TokenPrices {
        input: Money {
            currency,
            minor_units: scale_unit(official.input.minor_units, coefficient)?,
        },
        cached_input: Money {
            currency,
            minor_units: match official.cached_input.minor_units {
                0 => 0,
                units => scale_unit(units, coefficient)?,
            },
        },
        output: Money {
            currency,
            minor_units: scale_unit(official.output.minor_units, coefficient)?,
        },
    })
}

pub(crate) fn cost_prices(
    official: TokenPrices,
    discount: DiscountRatio,
) -> Result<TokenPrices, CalcError> {
    if discount.denominator == 0 {
        return Err(CalcError::ZeroDenominator);
    }
    let cost = |money: Money| -> Result<Money, CalcError> {
        let product = u128::from(money.minor_units)
            .checked_mul(u128::from(discount.numerator))
            .ok_or(CalcError::Overflow)?;
        let units = i64::try_from(product.div_ceil(u128::from(discount.denominator)))
            .map_err(|_| CalcError::Overflow)?;
        Ok(Money {
            currency: money.currency,
            minor_units: units.cast_unsigned(),
        })
    };
    Ok(TokenPrices {
        input: cost(official.input)?,
        cached_input: cost(official.cached_input)?,
        output: cost(official.output)?,
    })
}

fn scale_unit(minor_units: u64, coefficient: DiscountRatio) -> Result<u64, CalcError> {
    let product = u128::from(minor_units)
        .checked_mul(u128::from(coefficient.numerator))
        .ok_or(CalcError::Overflow)?;
    let selling = product.div_ceil(u128::from(coefficient.denominator));
    if selling == 0 {
        return Err(CalcError::ZeroSellingPrice);
    }
    let bounded = i64::try_from(selling).map_err(|_| CalcError::Overflow)?;
    Ok(bounded.cast_unsigned())
}

#[cfg(test)]
mod tests {
    use billing::model::{DiscountRatio, TokenPrices};
    use kernel::model::{Currency, Money};

    use super::{cost_prices, selling_prices, CalcError};

    fn tp(currency: Currency, input: u64, cached: u64, output: u64) -> TokenPrices {
        let m = |minor_units| Money {
            currency,
            minor_units,
        };
        TokenPrices {
            input: m(input),
            cached_input: m(cached),
            output: m(output),
        }
    }

    fn usd(input: u64, cached: u64, output: u64) -> TokenPrices {
        tp(Currency::Usd, input, cached, output)
    }

    const fn ratio(numerator: u64, denominator: u64) -> DiscountRatio {
        DiscountRatio {
            numerator,
            denominator,
        }
    }

    #[test]
    fn selling_prices_table_valid_cases_and_rounding() {
        let base = usd(1_000_000_000, 200_000_000, 4_000_000_000);
        let cny = tp(Currency::Cny, 1_000_000_000, 200_000_000, 4_000_000_000);
        let ninety_five = usd(950_000_000, 190_000_000, 3_800_000_000);
        let eighty = usd(800_000_000, 160_000_000, 3_200_000_000);
        let max_i64 = i64::MAX.cast_unsigned();
        let max_prices = usd(max_i64, max_i64, max_i64);
        let cases = [
            (base, ratio(1, 1), ratio(9, 10), base),
            (cny, ratio(1, 1), ratio(9, 10), cny),
            (base, ratio(95, 100), ratio(9, 10), ninety_five),
            (base, ratio(8, 10), ratio(8, 10), eighty),
            (base, ratio(80, 100), ratio(8, 10), eighty),
            (
                usd(1, 100, 101),
                ratio(95, 100),
                ratio(9, 10),
                usd(1, 95, 96),
            ),
            (base, ratio(1, 1), ratio(0, 10), base),
            (max_prices, ratio(1, 1), ratio(1, 1), max_prices),
        ];
        for (official, coefficient, discount, expected) in cases {
            let got = selling_prices(official, coefficient, discount);
            assert_eq!(got, Ok(expected));
        }
    }

    #[test]
    fn missing_cache_price_stays_missing_in_the_selling_price() {
        let official = usd(1_000, 0, 2_000);
        assert_eq!(
            selling_prices(official, ratio(11, 10), ratio(1, 1)),
            Ok(usd(1_100, 0, 2_200))
        );
        assert_eq!(
            selling_prices(usd(1_000, 1, 2_000), ratio(1, 2), ratio(1, 2)),
            Ok(usd(500, 1, 1_000))
        );
    }

    #[test]
    fn selling_prices_table_below_cost_and_rejections() {
        let valid = usd(1_000, 1_000, 1_000);
        let mut mixed_cached = valid;
        mixed_cached.cached_input.currency = Currency::Cny;
        let mut mixed_output = valid;
        mixed_output.output.currency = Currency::Cny;
        let max_i64 = i64::MAX.cast_unsigned();
        let full = ratio(1, 1);
        let nine_tenths = ratio(9, 10);
        let eight_tenths = ratio(8, 10);
        let zero_in = usd(0, 1_000, 1_000);
        let zero_out = usd(1_000, 1_000, 0);
        let at_max = usd(max_i64, 1_000, 1_000);
        let u64_max = usd(u64::MAX, 1_000, 1_000);
        let above_max = usd(max_i64 + 1, 1_000, 1_000);
        let cases = [
            (valid, ratio(75, 100), eight_tenths, CalcError::BelowCost),
            (valid, ratio(1, 0), nine_tenths, CalcError::ZeroDenominator),
            (valid, full, ratio(9, 0), CalcError::ZeroDenominator),
            (valid, ratio(0, 10), nine_tenths, CalcError::ZeroNumerator),
            (valid, ratio(0, 10), ratio(0, 10), CalcError::ZeroNumerator),
            (zero_in, full, nine_tenths, CalcError::ZeroSellingPrice),
            (zero_out, full, nine_tenths, CalcError::ZeroSellingPrice),
            (mixed_cached, full, nine_tenths, CalcError::MixedCurrency),
            (mixed_output, full, nine_tenths, CalcError::MixedCurrency),
            (
                mixed_output,
                ratio(75, 100),
                eight_tenths,
                CalcError::MixedCurrency,
            ),
            (at_max, ratio(2, 1), full, CalcError::Overflow),
            (u64_max, full, full, CalcError::Overflow),
            (above_max, full, full, CalcError::Overflow),
        ];
        for (official, coefficient, discount, expected) in cases {
            let got = selling_prices(official, coefficient, discount);
            assert_eq!(got, Err(expected));
        }
    }

    #[test]
    fn cost_rounds_each_kind_up_and_keeps_zero() {
        let official = tp(Currency::Usd, 1_000, 101, 0);
        assert_eq!(
            cost_prices(
                official,
                DiscountRatio {
                    numerator: 9,
                    denominator: 10
                }
            ),
            Ok(tp(Currency::Usd, 900, 91, 0))
        );
        assert_eq!(
            cost_prices(
                tp(Currency::Cny, 7, 3, 5),
                DiscountRatio {
                    numerator: 1,
                    denominator: 1
                }
            ),
            Ok(tp(Currency::Cny, 7, 3, 5))
        );
        assert_eq!(
            cost_prices(
                official,
                DiscountRatio {
                    numerator: 1,
                    denominator: 0
                }
            ),
            Err(CalcError::ZeroDenominator)
        );
        let max = tp(Currency::Usd, u64::MAX, 1, 1);
        assert_eq!(
            cost_prices(
                max,
                DiscountRatio {
                    numerator: u64::MAX,
                    denominator: 1
                }
            ),
            Err(CalcError::Overflow)
        );
        let edge = tp(Currency::Usd, i64::MAX.cast_unsigned(), 1, 1);
        assert_eq!(
            cost_prices(
                edge,
                DiscountRatio {
                    numerator: 1,
                    denominator: 1
                }
            )
            .map(|p| p.input.minor_units),
            Ok(i64::MAX.cast_unsigned())
        );
        assert_eq!(
            cost_prices(
                edge,
                DiscountRatio {
                    numerator: 2,
                    denominator: 1
                }
            ),
            Err(CalcError::Overflow)
        );
    }
}
