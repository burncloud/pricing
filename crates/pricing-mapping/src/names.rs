use std::fmt;

use kernel::model::{ModelId, PlatformId};

/// 构造 [`ChannelModelName`] 失败的错误原因。
///
/// - `Empty`：渠道模型名为空字符串。
/// - `ContainsNul`：渠道模型名包含空字符 `'\0'`。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ChannelModelNameError {
    #[error("渠道模型名不能为空")]
    Empty,
    #[error("渠道模型名不能包含空字符")]
    ContainsNul,
}

/// 渠道清单里的原始模型名，构造时按原样保留大小写与空白，不做规范化。
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChannelModelName(String);

impl ChannelModelName {
    /// 校验并构造渠道原始模型名，仅拒绝空字符串和含 `'\0'`，原样保留空白与大小写。
    ///
    /// # Errors
    ///
    /// 空字符串返回 [`ChannelModelNameError::Empty`]；含 `'\0'` 返回 [`ChannelModelNameError::ContainsNul`]。
    pub fn new(value: impl Into<String>) -> Result<Self, ChannelModelNameError> {
        let value = value.into();
        if value.is_empty() {
            return Err(ChannelModelNameError::Empty);
        }
        if value.contains('\0') {
            return Err(ChannelModelNameError::ContainsNul);
        }
        Ok(Self(value))
    }

    /// 返回底层渠道模型名切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ChannelModelName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// 官网模型标识，与官网价查询键 `(platform, model)` 一致。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OfficialModel {
    /// 官网平台标识。
    pub platform: PlatformId,
    /// 官网模型标识。
    pub model: ModelId,
}

impl OfficialModel {
    /// 构造官网模型标识。
    #[must_use]
    pub fn new(platform: PlatformId, model: ModelId) -> Self {
        Self { platform, model }
    }

    pub(crate) fn sort_key(&self) -> (&str, &str) {
        (self.platform.0.as_str(), self.model.0.as_str())
    }
}

pub(crate) fn sort_and_dedup_officials(models: &mut Vec<OfficialModel>) {
    models.sort_by(|left, right| left.sort_key().cmp(&right.sort_key()));
    models.dedup();
}
