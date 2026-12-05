use kernel::model::ChannelId;

use crate::names::sort_and_dedup_officials;
use crate::{ChannelModelName, OfficialModel};

/// 映射成功时命中的精确规则种类。
///
/// - `Identical`：渠道模型名与已知官网模型的 `ModelId` 逐字相同。
/// - `Explicit`：命中事先登记的 `(channel, channel_model)` 显式精确规则。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MapRule {
    Identical,
    Explicit,
}

/// 歧义映射结果的官网模型候选集合：去重、按 `(platform, model)` 排序且至少包含 2 个元素。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmbiguousCandidates(Vec<OfficialModel>);

impl AmbiguousCandidates {
    /// 规范化并构造歧义候选集合：去重并按 `(platform, model)` 排序；去重后不足 2 个不同
    /// 候选时返回 `None`。
    pub fn new(models: impl IntoIterator<Item = OfficialModel>) -> Option<Self> {
        let mut items: Vec<OfficialModel> = models.into_iter().collect();
        sort_and_dedup_officials(&mut items);
        if items.len() < 2 {
            return None;
        }
        Some(Self(items))
    }

    /// 返回去重并按 `(platform, model)` 排序后的候选切片（长度至少为 2）。
    #[must_use]
    pub fn as_slice(&self) -> &[OfficialModel] {
        &self.0
    }

    /// 消耗自身并返回去重、按 `(platform, model)` 排序后的候选列表（长度至少为 2）。
    #[must_use]
    pub fn into_vec(self) -> Vec<OfficialModel> {
        self.0
    }
}

impl IntoIterator for AmbiguousCandidates {
    type Item = OfficialModel;
    type IntoIter = std::vec::IntoIter<OfficialModel>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// 渠道模型名映射失败的原因，三种原因互斥。
///
/// - `NoExactMatch`：渠道模型名在已知官网模型集合里没有逐字相同的 `ModelId`，也没有对应的
///   显式规则。
/// - `Ambiguous { candidates }`：命中的已知官网模型候选不唯一（只统计已知官网模型：包括渠道
///   模型名在多个平台下都有逐字相同的已知官网模型，或同名已知官网模型与已知显式规则目标不是
///   同一个）；显式规则的目标不在已知官网模型集合里时优先返回 `OfficialModelUnknown`，不会
///   把未知目标算进 `Ambiguous` 候选。`candidates` 经 [`AmbiguousCandidates`] 保证去重、按
///   `(platform, model)` 排序且至少包含 2 个元素。
/// - `OfficialModelUnknown { official }`：命中显式规则，但目标官网模型 `official` 不在已知
///   官网模型集合里（即使同时存在同名已知官网模型，也优先返回本变体而非 `Ambiguous`）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnmappedReason {
    NoExactMatch,
    Ambiguous { candidates: AmbiguousCandidates },
    OfficialModelUnknown { official: OfficialModel },
}

/// 单个渠道模型名的精确映射结果。
///
/// - `Mapped { official, rule }`：精确命中唯一已知官网模型 `official`，`rule` 为命中的规则种类。
/// - `Unmapped { channel, channel_model, reason }`：映射失败，始终带上调用方传入的 `channel` 与 `channel_model` 原值以及失败原因 `reason`，供 `T-0012-8` 写结构化日志或进入待确认队列。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MappingOutcome {
    Mapped {
        official: OfficialModel,
        rule: MapRule,
    },
    Unmapped {
        channel: ChannelId,
        channel_model: ChannelModelName,
        reason: UnmappedReason,
    },
}

impl MappingOutcome {
    /// 返回是否映射成功；`T-0012-8` 侧可将其对应到 `pricing_guard::MappingStatus::Mapped` /
    /// `Failed`。
    #[must_use]
    #[allow(
        clippy::match_like_matches_macro,
        reason = "保持对本 crate 变体穷尽，新增变体时提醒"
    )]
    pub const fn is_mapped(&self) -> bool {
        match self {
            Self::Mapped { .. } => true,
            Self::Unmapped { .. } => false,
        }
    }
}

/// 批量映射结果中的单条成功映射条目。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedEntry {
    /// 渠道原始模型名。
    pub channel_model: ChannelModelName,
    /// 映射到的唯一已知官网模型。
    pub official: OfficialModel,
    /// 命中的精确规则种类。
    pub rule: MapRule,
}

impl MappedEntry {
    /// 构造单条成功映射条目。
    #[must_use]
    pub fn new(channel_model: ChannelModelName, official: OfficialModel, rule: MapRule) -> Self {
        Self {
            channel_model,
            official,
            rule,
        }
    }
}

/// 批量映射结果中的单条未映射条目，只能表示映射失败结果，无法容纳已映射条目。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnmappedEntry {
    /// 渠道标识。
    pub channel: ChannelId,
    /// 渠道原始模型名。
    pub channel_model: ChannelModelName,
    /// 映射失败原因。
    pub reason: UnmappedReason,
}

impl UnmappedEntry {
    /// 构造单条未映射条目。
    #[must_use]
    pub fn new(
        channel: ChannelId,
        channel_model: ChannelModelName,
        reason: UnmappedReason,
    ) -> Self {
        Self {
            channel,
            channel_model,
            reason,
        }
    }
}

impl From<UnmappedEntry> for MappingOutcome {
    fn from(entry: UnmappedEntry) -> Self {
        Self::Unmapped {
            channel: entry.channel,
            channel_model: entry.channel_model,
            reason: entry.reason,
        }
    }
}

/// 渠道模型清单的批量映射结果，保持输入顺序且不去重。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingBatch {
    /// 映射成功的条目列表。
    pub mapped: Vec<MappedEntry>,
    /// 映射失败的条目列表，每项均为未映射记录 [`UnmappedEntry`]。
    pub unmapped: Vec<UnmappedEntry>,
}

impl MappingBatch {
    /// 构造批量映射结果。
    #[must_use]
    pub fn new(mapped: Vec<MappedEntry>, unmapped: Vec<UnmappedEntry>) -> Self {
        Self { mapped, unmapped }
    }
}
