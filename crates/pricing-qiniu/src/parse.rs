use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroU64;

use pricing_mapping::ChannelModelName;
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Map, Number, Value};

/// 七牛云模型清单里单条模型的服务状态。
///
/// `Available` 为 `"available"`（本适配视作在售）；`Unavailable` 为 `"unavailable"`（列在清单中但不视作在售）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QiniuServiceStatus {
    Available,
    Unavailable,
}
/// 七牛清单条目里接口给出的最大输出 token 数（`max_tokens`）。
///
/// - `Known`：大于 0 的值，可作为该模型的最大输出 token 数。
/// - `Zero`：接口给出 0，视为拿不到最大输出 token 数。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MaxOutputTokens {
    Known(NonZeroU64),
    Zero,
}
impl MaxOutputTokens {
    /// 返回最大输出 token 数；`Zero` 返回 `0`。
    #[must_use]
    pub const fn get(self) -> u64 {
        match self {
            Self::Known(value) => value.get(),
            Self::Zero => 0,
        }
    }
}
/// 七牛云模型清单中的单条模型记录。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QiniuModelEntry {
    /// 渠道原始模型名，原样保留大小写与斜杠。
    pub id: ChannelModelName,
    /// 接口返回的服务状态。
    pub service_status: QiniuServiceStatus,
    /// 接口给出的最大输出 token 数。
    pub max_output_tokens: MaxOutputTokens,
}
impl QiniuModelEntry {
    /// 构造单条七牛云模型记录，`max_output_tokens` 默认为 [`MaxOutputTokens::Zero`]。
    #[must_use]
    pub const fn new(id: ChannelModelName, service_status: QiniuServiceStatus) -> Self {
        Self {
            id,
            service_status,
            max_output_tokens: MaxOutputTokens::Zero,
        }
    }
    /// 返回替换了 `max_output_tokens` 字段的模型记录。
    #[must_use]
    pub const fn with_max_output_tokens(mut self, max_output_tokens: MaxOutputTokens) -> Self {
        self.max_output_tokens = max_output_tokens;
        self
    }
}
/// 已解析且按 `id` 字典序排列、无重复的七牛云模型清单。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QiniuModelList {
    entries: Vec<QiniuModelEntry>,
}
impl QiniuModelList {
    /// 返回按 `id` 排序后的全部模型记录。
    #[must_use]
    pub fn entries(&self) -> &[QiniuModelEntry] {
        &self.entries
    }
    /// 返回当前在售（`service_status = "available"`）的渠道模型名，按 `id` 排序。
    #[must_use]
    pub fn offered_ids(&self) -> Vec<ChannelModelName> {
        self.entries
            .iter()
            .filter_map(|entry| match entry.service_status {
                QiniuServiceStatus::Available => Some(entry.id.clone()),
                QiniuServiceStatus::Unavailable => None,
            })
            .collect()
    }
    /// 返回清单中的模型总数（含 `unavailable`）。
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    /// 返回清单是否为空。
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
/// 解析七牛云模型清单响应失败的原因。
///
/// `InvalidJson` 为 JSON 非法或核心字段类型错误；`UnexpectedObject` 顶层 `object` 非 `"list"`；`MissingData` 缺 `data`；
/// `UnexpectedElementObject` 元素 `object` 非 `"model"`；`UnexpectedOwnedBy` 元素 `owned_by` 非 `"system"`；
/// `InvalidId` 模型 `id` 为空或含 `'\0'`；`UnknownServiceStatus` 服务状态未知；
/// `InvalidNumber` 数值字段（`created`、`context_length`、`max_tokens`）缺失、非整数或为负（`max_tokens` 为 `0` 合法，解析为 [`MaxOutputTokens::Zero`]）；`UnknownField` 出现未知字段；`DuplicateId` 出现重复 `id`。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("JSON 格式非法：{0}")]
    InvalidJson(String),
    #[error("顶层 object 期望为 \"list\"，实际为 {found:?}")]
    UnexpectedObject { found: String },
    #[error("缺少 data 字段")]
    MissingData,
    #[error("第 {index} 条模型 object 期望为 \"model\"，实际为 {found:?}")]
    UnexpectedElementObject { index: usize, found: String },
    #[error("第 {index} 条模型 owned_by 期望为 \"system\"，实际为 {found:?}")]
    UnexpectedOwnedBy { index: usize, found: String },
    #[error("第 {index} 条模型 id 非法：{id:?}")]
    InvalidId { index: usize, id: String },
    #[error("第 {index} 条模型 {id:?} 状态未知：{found:?}")]
    UnknownServiceStatus {
        index: usize,
        id: String,
        found: String,
    },
    #[error("第 {index} 条模型 {field} 不是非负整数")]
    InvalidNumber { index: usize, field: &'static str },
    #[error("遇到未知字段：{name:?}")]
    UnknownField { name: String },
    #[error("重复的模型 id：{id:?}")]
    DuplicateId { id: String },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawList {
    object: String,
    data: Option<Vec<RawModel>>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModel {
    id: String,
    object: String,
    created: Option<Value>,
    owned_by: String,
    context_length: Option<Value>,
    max_tokens: Option<Value>,
    service_status: String,
}
const MODEL_FIELDS: [&str; 7] = [
    "id",
    "object",
    "created",
    "owned_by",
    "context_length",
    "max_tokens",
    "service_status",
];
struct UniqueValue(Value);
impl<'de> Deserialize<'de> for UniqueValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueVisitor)
    }
}
struct UniqueVisitor;
impl<'de> Visitor<'de> for UniqueVisitor {
    type Value = UniqueValue;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("无重复字段的 JSON 值")
    }
    fn visit_bool<E>(self, v: bool) -> Result<UniqueValue, E> {
        Ok(UniqueValue(Value::Bool(v)))
    }
    fn visit_i64<E>(self, v: i64) -> Result<UniqueValue, E> {
        Ok(UniqueValue(Value::Number(v.into())))
    }
    fn visit_u64<E>(self, v: u64) -> Result<UniqueValue, E> {
        Ok(UniqueValue(Value::Number(v.into())))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<UniqueValue, E> {
        let Some(num) = Number::from_f64(v) else {
            return Err(de::Error::custom("非法的浮点数"));
        };
        Ok(UniqueValue(Value::Number(num)))
    }
    fn visit_str<E>(self, v: &str) -> Result<UniqueValue, E> {
        Ok(UniqueValue(Value::String(v.to_owned())))
    }
    fn visit_unit<E>(self) -> Result<UniqueValue, E> {
        Ok(UniqueValue(Value::Null))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<UniqueValue, A::Error> {
        let mut items = Vec::new();
        while let Some(UniqueValue(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(UniqueValue(Value::Array(items)))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<UniqueValue, A::Error> {
        let mut obj = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            if obj.contains_key(&key) {
                return Err(de::Error::custom(format!("重复字段：{key:?}")));
            }
            let UniqueValue(val) = map.next_value()?;
            obj.insert(key, val);
        }
        Ok(UniqueValue(Value::Object(obj)))
    }
}
fn check_list_shape(value: &Value) -> Result<(), ParseError> {
    let Value::Object(root) = value else {
        return Err(ParseError::InvalidJson("顶层必须是 JSON 对象".into()));
    };
    for key in root.keys() {
        if key != "object" && key != "data" {
            return Err(ParseError::UnknownField { name: key.clone() });
        }
    }
    if let Some(Value::Array(items)) = root.get("data") {
        for (index, item) in items.iter().enumerate() {
            let Value::Object(obj) = item else {
                let msg = format!("第 {index} 条模型必须是 JSON 对象");
                return Err(ParseError::InvalidJson(msg));
            };
            for key in obj.keys() {
                if !MODEL_FIELDS.contains(&key.as_str()) {
                    return Err(ParseError::UnknownField { name: key.clone() });
                }
            }
        }
    }
    Ok(())
}
/// 解析七牛云 `GET /v1/models` 响应正文为有序、去重的 [`QiniuModelList`]。
///
/// # Errors
///
/// JSON 非法、出现未知字段、字段取值或类型不合法或存在重复 `id` 时返回对应 [`ParseError`]。
pub fn parse_qiniu_model_list(body: &str) -> Result<QiniuModelList, ParseError> {
    let parsed: Result<UniqueValue, _> = serde_json::from_str(body);
    let unique = parsed.map_err(|err| ParseError::InvalidJson(err.to_string()))?;
    check_list_shape(&unique.0)?;
    let decoded: Result<RawList, _> = serde_json::from_value(unique.0);
    let raw = decoded.map_err(|err| ParseError::InvalidJson(err.to_string()))?;
    if raw.object != "list" {
        return Err(ParseError::UnexpectedObject { found: raw.object });
    }
    let Some(data) = raw.data else {
        return Err(ParseError::MissingData);
    };
    let mut by_id = BTreeMap::new();
    for (index, item) in data.into_iter().enumerate() {
        if item.object != "model" {
            let found = item.object;
            return Err(ParseError::UnexpectedElementObject { index, found });
        }
        if item.owned_by != "system" {
            let found = item.owned_by;
            return Err(ParseError::UnexpectedOwnedBy { index, found });
        }
        let Ok(id) = ChannelModelName::new(item.id.as_str()) else {
            let id = item.id;
            return Err(ParseError::InvalidId { index, id });
        };
        for (field, val) in [
            ("created", item.created.as_ref()),
            ("context_length", item.context_length.as_ref()),
        ] {
            if val.and_then(Value::as_u64).is_none() {
                return Err(ParseError::InvalidNumber { index, field });
            }
        }
        let Some(raw_max_tokens) = item.max_tokens.as_ref().and_then(Value::as_u64) else {
            let field = "max_tokens";
            return Err(ParseError::InvalidNumber { index, field });
        };
        let max_output_tokens = match NonZeroU64::new(raw_max_tokens) {
            Some(value) => MaxOutputTokens::Known(value),
            None => MaxOutputTokens::Zero,
        };
        let status = match item.service_status.as_str() {
            "available" => QiniuServiceStatus::Available,
            "unavailable" => QiniuServiceStatus::Unavailable,
            _ => {
                let (id, found) = (id.as_str().to_owned(), item.service_status);
                return Err(ParseError::UnknownServiceStatus { index, id, found });
            }
        };
        match by_id.entry(id) {
            Entry::Vacant(slot) => {
                slot.insert((status, max_output_tokens));
            }
            Entry::Occupied(existing) => {
                let id = existing.key().as_str().to_owned();
                return Err(ParseError::DuplicateId { id });
            }
        }
    }
    let entries = by_id
        .into_iter()
        .map(|(id, (status, limit))| {
            let entry = QiniuModelEntry::new(id, status);
            entry.with_max_output_tokens(limit)
        })
        .collect();
    Ok(QiniuModelList { entries })
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use serde::de::Visitor;
    use serde_json::Value;

    use super::{UniqueValue, UniqueVisitor};

    #[test]
    fn unique_value_matches_serde_json_value() -> Result<(), serde_json::Error> {
        for raw in [
            "true",
            "false",
            "null",
            "-42",
            "-9223372036854775808",
            "0",
            "42",
            "18446744073709551615",
            "1.5",
            "-0.25",
            r#""hello""#,
            r#""a\nb""#,
            "[]",
            "{}",
            r#"[true,false,null,-7,42,1.5,"x"]"#,
            r#"{"a":true,"b":null,"c":[-1,0,2.5,{"d":"ok"}]}"#,
        ] {
            let got = serde_json::from_str::<UniqueValue>(raw)?.0;
            let expected: Value = serde_json::from_str(raw)?;
            assert_eq!(got, expected, "{raw}");
        }
        Ok(())
    }

    #[test]
    fn unique_visitor_expecting_describes_value() {
        struct Expected;
        impl fmt::Display for Expected {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                <UniqueVisitor as Visitor<'static>>::expecting(&UniqueVisitor, f)
            }
        }
        assert_eq!(Expected.to_string(), "无重复字段的 JSON 值");
    }

    #[test]
    fn unique_value_rejects_duplicate_keys_top_level_and_nested() {
        for raw in [
            r#"{"a":1,"a":2}"#,
            r#"{"outer":{"k":true,"k":false}}"#,
            r#"[{"k":1,"k":2}]"#,
        ] {
            let msg = match serde_json::from_str::<UniqueValue>(raw) {
                Ok(_) => String::new(),
                Err(err) => err.to_string(),
            };
            assert!(msg.contains("重复字段"), "{raw}: {msg}");
        }
    }
}
