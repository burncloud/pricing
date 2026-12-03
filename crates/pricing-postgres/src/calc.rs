//! 渠道售价纯计算。
//!
//! 业务公式为 `官网 token 单价 × 渠道对外公开折扣 × 105 / 100`，输入、缓存输入、输出三类单价分别计算。
//! 全程使用整数纳单位（`10^-9`）与 `u128` 中间乘法，向下取整可能少收，因此统一向上取整到 1 纳单位。

use billing::model::{DiscountRatio, TokenPrices};
use kernel::model::Money;

const MARKUP_NUMERATOR: u128 = 105;
const MARKUP_DENOMINATOR: u128 = 100;

/// 售价计算失败。
///
/// `ZeroDenominator` 是折扣分母为 0。`ZeroNumerator` 是折扣分子为 0。`ZeroSellingPrice` 是任一类算出的售价为 0（含官网价任一类为 0）。
/// `MixedCurrency` 是官网价三类单价的币种不一致。`Overflow` 是中间 `u128` 乘法溢出或结果超出 `i64` 纳单位上限。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CalcError {
    #[error("折扣分母不能为 0")]
    ZeroDenominator,
    #[error("折扣分子不能为 0")]
    ZeroNumerator,
    #[error("算出的售价不能为 0")]
    ZeroSellingPrice,
    #[error("官网价三类单价的币种不一致")]
    MixedCurrency,
    #[error("售价计算溢出")]
    Overflow,
}

/// 按 `官网单价 × 折扣 × 105 / 100` 计算三类 token 渠道售价，向上取整到 1 纳单位，币种沿用官网价。
///
/// # Errors
///
/// 折扣分母为 0 返回 [`CalcError::ZeroDenominator`]；折扣分子为 0 返回 [`CalcError::ZeroNumerator`]；
/// 官网价三类币种不一致返回 [`CalcError::MixedCurrency`]；任一类算出的售价为 0（含官网价为 0）返回 [`CalcError::ZeroSellingPrice`]；
/// 中间 `u128` 乘法溢出或结果超出 `i64::MAX` 纳单位返回 [`CalcError::Overflow`]。
pub fn selling_prices(
    official: TokenPrices,
    discount: DiscountRatio,
) -> Result<TokenPrices, CalcError> {
    if discount.denominator == 0 {
        return Err(CalcError::ZeroDenominator);
    }
    if discount.numerator == 0 {
        return Err(CalcError::ZeroNumerator);
    }
    let currency = official.input.currency;
    if official.cached_input.currency != currency || official.output.currency != currency {
        return Err(CalcError::MixedCurrency);
    }
    Ok(TokenPrices {
        input: Money {
            currency,
            minor_units: scale_unit(official.input.minor_units, discount)?,
        },
        cached_input: Money {
            currency,
            minor_units: scale_unit(official.cached_input.minor_units, discount)?,
        },
        output: Money {
            currency,
            minor_units: scale_unit(official.output.minor_units, discount)?,
        },
    })
}

fn scale_unit(minor_units: u64, discount: DiscountRatio) -> Result<u64, CalcError> {
    let product = u128::from(minor_units)
        .checked_mul(u128::from(discount.numerator))
        .and_then(|value| value.checked_mul(MARKUP_NUMERATOR))
        .ok_or(CalcError::Overflow)?;
    let divisor = u128::from(discount.denominator)
        .checked_mul(MARKUP_DENOMINATOR)
        .ok_or(CalcError::Overflow)?;
    let selling = product.div_ceil(divisor);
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

    use super::{selling_prices, CalcError};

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

    fn calc(
        official: TokenPrices,
        numerator: u64,
        denominator: u64,
    ) -> Result<TokenPrices, CalcError> {
        selling_prices(
            official,
            DiscountRatio {
                numerator,
                denominator,
            },
        )
    }

    #[test]
    fn nine_tenths_discount_yields_exact_0945_and_keeps_currency() {
        let p = usd(1_000_000_000, 200_000_000, 4_000_000_000);
        assert_eq!(
            calc(p, 9, 10),
            Ok(usd(945_000_000, 189_000_000, 3_780_000_000))
        );
        assert_eq!(
            calc(tp(Currency::Cny, 1_000, 2_000, 3_000), 9, 10),
            Ok(tp(Currency::Cny, 945, 1_890, 2_835))
        );
    }

    #[test]
    fn indivisible_prices_round_up_by_one_nano_unit_while_exact_stays_exact() {
        let floor_100 = (100u128 * 9 * 105) / (10 * 100);
        let floor_1 = (9u128 * 105) / (10 * 100);
        assert_eq!((floor_100, floor_1), (94, 0));
        assert_eq!(calc(usd(100, 1, 1_000), 9, 10), Ok(usd(95, 1, 945)));
        assert_eq!(calc(usd(2_001, 2_000, 2_001), 1, 105), Ok(usd(21, 20, 21)));
    }

    #[test]
    fn rejects_zero_inputs_mixed_currency_and_overflow_bounds() {
        let valid = usd(1_000, 1_000, 1_000);
        assert_eq!(calc(valid, 9, 0), Err(CalcError::ZeroDenominator));
        assert_eq!(calc(valid, 0, 10), Err(CalcError::ZeroNumerator));
        for z in [
            usd(0, 1_000, 1_000),
            usd(1_000, 0, 1_000),
            usd(1_000, 1_000, 0),
        ] {
            assert_eq!(calc(z, 9, 10), Err(CalcError::ZeroSellingPrice));
        }
        let (mut mc, mut mo) = (valid, valid);
        mc.cached_input.currency = Currency::Cny;
        mo.output.currency = Currency::Cny;
        assert_eq!(calc(mc, 9, 10), Err(CalcError::MixedCurrency));
        assert_eq!(calc(mo, 9, 10), Err(CalcError::MixedCurrency));
        let max_i64 = i64::MAX.cast_unsigned();
        assert_eq!(
            calc(usd(max_i64, max_i64, max_i64), 100, 105),
            Ok(usd(max_i64, max_i64, max_i64))
        );
        for (input, n, d) in [
            (max_i64 + 1, 100, 105),
            (max_i64, 1, 1),
            (u64::MAX, 1, 1),
            (u64::MAX, u64::MAX, u64::MAX),
        ] {
            assert_eq!(
                calc(usd(input, 1_000, 1_000), n, d),
                Err(CalcError::Overflow)
            );
        }
    }
}
