use kernel::model::ChannelId;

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

/// 渠道模型名映射失败的原因，三种原因互斥。
///
/// - `NoExactMatch`：渠道模型名在已知官网模型集合里没有逐字相同的 `ModelId`，也没有对应的显式规则。
/// - `Ambiguous { candidates }`：命中的官网模型候选不唯一（包括渠道模型名在多个平台下都有逐字相同的官网模型，或同名官网模型与显式规则目标不是同一个）；`candidates` 去重后按 `(platform, model)` 排序，至少包含 2 个元素。
/// - `OfficialModelUnknown { official }`：命中显式规则，但目标官网模型 `official` 不在已知官网模型集合里。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnmappedReason {
    NoExactMatch,
    Ambiguous {
        candidates: Vec<OfficialModel>,
    },
    OfficialModelUnknown {
        official: OfficialModel,
    },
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
    /// 返回是否映射成功；`T-0012-8` 侧可将其对应到 `pricing_guard::MappingStatus::Mapped` / `Failed`。
    #[must_use]
    pub const fn is_mapped(&self) -> bool {
        matches!(self, Self::Mapped { .. })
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

/// 渠道模型清单的批量映射结果，保持输入顺序且不去重。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingBatch {
    /// 映射成功的条目列表。
    pub mapped: Vec<MappedEntry>,
    /// 映射失败的结果列表，每项均为 [`MappingOutcome::Unmapped`]。
    pub unmapped: Vec<MappingOutcome>,
}

impl MappingBatch {
    /// 构造批量映射结果。
    #[must_use]
    pub fn new(mapped: Vec<MappedEntry>, unmapped: Vec<MappingOutcome>) -> Self {
        Self { mapped, unmapped }
    }
}
