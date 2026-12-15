use std::collections::BTreeMap;
use std::iter::Peekable;

use kernel::model::{Currency, Money, MINOR_UNITS_PER_MAJOR};

use crate::{ContextTokenPrices, OpenAiModelKey, OpenAiTokenPrices};

const UNIT_LINE: &str = "Prices per 1M tokens.";
const SHORT_SUFFIX: &str = " (<272K context length)";
const SIMPLE_COLS: [&str; 4] = ["Model", "Input", "Output", "Cached input"];
const TIERED_COLS: [&str; 11] = [
    "Model",
    "Short context input",
    "Short context output",
    "Short context cached input",
    "Short context 30m write",
    "Short context 12h write",
    "Long context input",
    "Long context output",
    "Long context cached input",
    "Long context 30m write",
    "Long context 12h write",
];

/// 解析 `OpenAI` 官网价格页失败的原因。
///
/// `MissingSection` 缺必需段落或单位声明；`UnknownUnit` 计价单位不是每百万 token；`UnexpectedLine` 含无法识别行；
/// `UnknownColumn` 含未知、重复或混用列；`MissingColumn` 缺必需列；`ColumnCountMismatch` 列数不匹配；
/// `InvalidModel` 模型名非法；`DuplicateModel` 模型重复；`InvalidPrice` 单价缺失、为 0、为负、单位未知或溢出；
/// `EmptyPricingData` 未解析出任何模型。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("缺少必需段落：{0}")]
    MissingSection(&'static str),
    #[error("未知计价单位：{0}")]
    UnknownUnit(String),
    #[error("第 {0} 行出现无法识别的内容：{1}")]
    UnexpectedLine(usize, String),
    #[error("第 {0} 行出现未知或重复列：{1}")]
    UnknownColumn(usize, String),
    #[error("第 {0} 行缺少必需列：{1}")]
    MissingColumn(usize, &'static str),
    #[error("第 {0} 行列数不匹配：期望 {1}，实际 {2}")]
    ColumnCountMismatch(usize, usize, usize),
    #[error("第 {0} 行模型名非法：{1}")]
    InvalidModel(usize, String),
    #[error("第 {0} 行模型重复：{1}")]
    DuplicateModel(usize, String),
    #[error("第 {0} 行列 {1} 单价非法：{2}")]
    InvalidPrice(usize, &'static str, String),
    #[error("未解析出任何模型单价")]
    EmptyPricingData,
}
enum Schema {
    Simple([usize; 4]),
    Tiered([usize; 11]),
}
fn map_cols<const N: usize>(
    headers: &[&str],
    names: [&'static str; N],
    line: usize,
) -> Result<[usize; N], ParseError> {
    for (idx, &col) in headers.iter().enumerate() {
        if headers[..idx].contains(&col) || !names.contains(&col) {
            return Err(ParseError::UnknownColumn(line, col.to_owned()));
        }
    }
    let mut pos = [0_usize; N];
    for (slot, name) in pos.iter_mut().zip(names) {
        let Some(idx) = headers.iter().position(|&col| col == name) else {
            return Err(ParseError::MissingColumn(line, name));
        };
        *slot = idx;
    }
    Ok(pos)
}
fn split_row(raw: &str, line: usize) -> Result<Vec<&str>, ParseError> {
    let Some(inner) = raw.strip_prefix('|').and_then(|s| s.strip_suffix('|')) else {
        return Err(ParseError::UnexpectedLine(line, raw.to_owned()));
    };
    Ok(inner.split('|').map(str::trim).collect())
}
fn parse_usd(raw: &str, line: usize, col: &'static str) -> Result<Money, ParseError> {
    let bad = || ParseError::InvalidPrice(line, col, raw.to_owned());
    let rest = raw.strip_prefix('$').ok_or_else(bad)?;
    let (whole, frac) = rest.split_once('.').unwrap_or((rest, ""));
    let digits = |s: &str| s.as_bytes().iter().all(u8::is_ascii_digit);
    let bad_frac = rest.contains('.') && (frac.is_empty() || frac.len() > 9);
    if whole.is_empty() || bad_frac || !digits(whole) || !digits(frac) {
        return Err(bad());
    }
    let dollars = whole.parse::<u64>().map_err(|_| bad())?;
    let whole_units = dollars.checked_mul(MINOR_UNITS_PER_MAJOR).ok_or_else(bad)?;
    let (mut frac_units, mut scale) = (0_u64, MINOR_UNITS_PER_MAJOR);
    for digit in frac.bytes() {
        scale /= 10;
        frac_units += u64::from(digit - b'0') * scale;
    }
    let minor_units = whole_units.checked_add(frac_units).ok_or_else(bad)?;
    if minor_units == 0 {
        return Err(bad());
    }
    Ok(Money {
        currency: Currency::Usd,
        minor_units,
    })
}
fn parse_opt(raw: &str, line: usize, col: &'static str) -> Result<Option<Money>, ParseError> {
    (raw != "-").then(|| parse_usd(raw, line, col)).transpose()
}
fn cell<'a>(cells: &[&'a str], idx: usize, line: usize) -> Result<&'a str, ParseError> {
    let err = ParseError::ColumnCountMismatch(line, idx + 1, cells.len());
    cells.get(idx).copied().ok_or(err)
}
fn parse_ctx(
    cells: &[&str],
    pos: &[usize],
    labels: &[&'static str],
    line: usize,
) -> Result<ContextTokenPrices, ParseError> {
    let input = parse_usd(cell(cells, pos[0], line)?, line, labels[0])?;
    let output = parse_usd(cell(cells, pos[1], line)?, line, labels[1])?;
    let cached = parse_opt(cell(cells, pos[2], line)?, line, labels[2])?;
    let mut w = [None, None];
    for ((dst, &idx), &label) in w.iter_mut().zip(&pos[3..]).zip(&labels[3..]) {
        *dst = parse_opt(cell(cells, idx, line)?, line, label)?;
    }
    Ok(ContextTokenPrices::new(input, cached, output, w[0], w[1]))
}
fn parse_row(
    cells: &[&str],
    schema: &Schema,
    line: usize,
) -> Result<(OpenAiModelKey, OpenAiTokenPrices), ParseError> {
    let (width, model_idx) = match schema {
        Schema::Simple(pos) => (4, pos[0]),
        Schema::Tiered(pos) => (11, pos[0]),
    };
    if cells.len() != width {
        return Err(ParseError::ColumnCountMismatch(line, width, cells.len()));
    }
    let raw_model = cell(cells, model_idx, line)?;
    let normalized = raw_model.strip_suffix(SHORT_SUFFIX).unwrap_or(raw_model);
    let key = OpenAiModelKey::new(normalized)
        .map_err(|_| ParseError::InvalidModel(line, raw_model.to_owned()))?;
    let prices = match schema {
        Schema::Simple(pos) => {
            let std_ctx = parse_ctx(cells, &pos[1..4], &SIMPLE_COLS[1..4], line)?;
            OpenAiTokenPrices::new(std_ctx, None)
        }
        Schema::Tiered(pos) => {
            let std_ctx = parse_ctx(cells, &pos[1..6], &TIERED_COLS[1..6], line)?;
            let long_ctx = parse_ctx(cells, &pos[6..11], &TIERED_COLS[6..11], line)?;
            OpenAiTokenPrices::new(std_ctx, Some(long_ctx))
        }
    };
    Ok((key, prices))
}
fn is_tiered(header: &str) -> bool {
    header.starts_with("Short ") || header.starts_with("Long ")
}
fn sep_ok(cell: &str) -> bool {
    cell.contains('-') && cell.bytes().all(|b| matches!(b, b'-' | b':'))
}
fn locate_standard<'a, I>(lines: &mut Peekable<I>) -> Result<(), ParseError>
where
    I: Iterator<Item = (usize, &'a str)>,
{
    let (mut flagship, mut unit, mut standard) = (false, false, false);
    for (_, raw) in lines.by_ref() {
        match raw.trim() {
            "Flagship models" => flagship = true,
            "Standard" if flagship => standard = true,
            line if flagship && line.starts_with("Prices per ") => {
                if line != UNIT_LINE {
                    return Err(ParseError::UnknownUnit(line.to_owned()));
                }
                unit = true;
            }
            "### Standard pricing data" => match (flagship, unit, standard) {
                (false, _, _) => return Err(ParseError::MissingSection("Flagship models")),
                (_, false, _) => return Err(ParseError::MissingSection(UNIT_LINE)),
                (_, _, false) => return Err(ParseError::MissingSection("Standard")),
                (true, true, true) => return Ok(()),
            },
            _ => {}
        }
    }
    Err(ParseError::MissingSection("### Standard pricing data"))
}

/// 解析 `OpenAI` 官网价格页（`Markdown` 版本）中的标准档位模型 token 单价。
///
/// 校验 `Flagship models`、`Prices per 1M tokens.`、`Standard` 与 `### Standard pricing data` 段落及每张表头与单元格；
/// 遇到未知列、缺列、未知计价单位、非正单价、非法模型名、重复模型或无法识别的行时一律返回 [`ParseError`]。
///
/// # Errors
///
/// 文档缺少必需段落、计价单位不符、出现未知或缺失列、单价非法或未解析出模型时返回 [`ParseError`]。
pub fn parse_official_pricing(
    markdown: &str,
) -> Result<BTreeMap<OpenAiModelKey, OpenAiTokenPrices>, ParseError> {
    let mut lines = markdown.lines().enumerate().peekable();
    locate_standard(&mut lines)?;
    let (mut prices, mut tables) = (BTreeMap::new(), 0_usize);
    let mut shapes = Vec::new();
    while let Some((idx, raw)) = lines.next() {
        let (line, trimmed) = (idx + 1, raw.trim());
        if trimmed.is_empty() {
            continue;
        }
        if trimmed == "Batch" && tables > 0 {
            break;
        }
        if trimmed == r#"<a id="background-completion-windows"></a>"# {
            if shapes.as_slice() != [true, false] {
                return Err(ParseError::MissingSection(
                    "tiered and simple Standard tables",
                ));
            }
            let mut fast = false;
            for (num, row) in lines.by_ref() {
                match row.trim() {
                    "Fast" => fast = true,
                    "### Fast pricing data" if fast => return Ok(prices),
                    s if s.contains('|')
                        || s.starts_with('#')
                        || s.starts_with('<')
                        || s.starts_with("Prices per ") =>
                    {
                        return Err(ParseError::UnexpectedLine(num + 1, s.to_owned()))
                    }
                    _ => {}
                }
            }
            return Err(ParseError::MissingSection("### Fast pricing data"));
        }
        let headers = split_row(trimmed, line)?;
        let schema = if headers.iter().copied().any(is_tiered) {
            Schema::Tiered(map_cols(&headers, TIERED_COLS, line)?)
        } else {
            Schema::Simple(map_cols(&headers, SIMPLE_COLS, line)?)
        };
        shapes.push(matches!(schema, Schema::Tiered(_)));
        let Some((si, sr)) = lines.next() else {
            return Err(ParseError::UnexpectedLine(line, String::new()));
        };
        let sc = split_row(sr.trim(), si + 1)?;
        if sc.len() != headers.len() {
            let err = ParseError::ColumnCountMismatch(si + 1, headers.len(), sc.len());
            return Err(err);
        }
        if !sc.iter().copied().all(sep_ok) {
            return Err(ParseError::UnexpectedLine(si + 1, sr.trim().to_owned()));
        }
        let mut rows = 0_usize;
        while let Some(&(ri, rr)) = lines.peek() {
            if rr.trim().is_empty() {
                break;
            }
            let _ = lines.next();
            let cells = split_row(rr.trim(), ri + 1)?;
            let (key, value) = parse_row(&cells, &schema, ri + 1)?;
            let model = key.as_str().to_owned();
            if prices.insert(key, value).is_some() {
                return Err(ParseError::DuplicateModel(ri + 1, model));
            }
            rows += 1;
        }
        if rows == 0 {
            return Err(ParseError::EmptyPricingData);
        }
        tables += 1;
    }
    if prices.is_empty() {
        return Err(ParseError::EmptyPricingData);
    }
    Ok(prices)
}

#[cfg(test)]
mod tests {
    use super::{cell, ParseError};

    #[test]
    fn cell_reports_expected_column_count_when_out_of_bounds() {
        assert_eq!(
            cell(&["gpt-4o"], 2, 7),
            Err(ParseError::ColumnCountMismatch(7, 3, 1))
        );
    }
}
