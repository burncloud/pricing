use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

use kernel::model::ChannelId;

use crate::names::sort_and_dedup_officials;
use crate::{
    AmbiguousCandidates, ChannelModelName, MapRule, MappedEntry, MappingBatch, MappingOutcome,
    OfficialModel, UnmappedEntry, UnmappedReason,
};

/// 已知官网模型集合，去重后按 `(platform, model)` 字符串字典序存储。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfficialModels(Vec<OfficialModel>);

impl OfficialModels {
    /// 构造已知官网模型集合（去重并按 `(platform, model)` 排序），调用方可从 `billing::model::OfficialPriceVersion` 组装。
    #[must_use]
    pub fn new(models: impl IntoIterator<Item = OfficialModel>) -> Self {
        let mut items: Vec<OfficialModel> = models.into_iter().collect();
        sort_and_dedup_officials(&mut items);
        Self(items)
    }

    /// 返回去重并按 `(platform, model)` 排序后的官网模型切片。
    #[must_use]
    pub fn as_slice(&self) -> &[OfficialModel] {
        &self.0
    }

    pub(crate) fn contains(&self, target: &OfficialModel) -> bool {
        self.0
            .binary_search_by(|entry| entry.sort_key().cmp(&target.sort_key()))
            .is_ok()
    }

    pub(crate) fn find_by_model_name(&self, name: &str) -> Vec<OfficialModel> {
        self.0
            .iter()
            .filter(|entry| entry.model.0 == name)
            .cloned()
            .collect()
    }
}

/// 单条显式精确映射规则：将 `(channel, channel_model)` 映射到指定官网模型。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingRule {
    /// 渠道标识。
    pub channel: ChannelId,
    /// 渠道模型名，按原样精确匹配。
    pub channel_model: ChannelModelName,
    /// 目标官网模型。
    pub official: OfficialModel,
}

impl MappingRule {
    /// 构造单条显式精确映射规则。
    #[must_use]
    pub fn new(
        channel: ChannelId,
        channel_model: ChannelModelName,
        official: OfficialModel,
    ) -> Self {
        Self {
            channel,
            channel_model,
            official,
        }
    }
}

/// 构造 [`MappingRules`] 失败的错误原因。
///
/// - `Conflict { channel, channel_model }`：同一 `(channel, channel_model)` 重复登记且目标官网模型不同。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RulesError {
    #[error("显式规则冲突：{}/{}", channel.0, channel_model.as_str())]
    Conflict {
        channel: ChannelId,
        channel_model: ChannelModelName,
    },
}

/// 按 `(channel, channel_model)` 精确索引的显式映射规则表。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingRules(BTreeMap<String, BTreeMap<String, OfficialModel>>);

impl MappingRules {
    /// 校验并构造显式规则表，完全相同条目去重。
    ///
    /// # Errors
    ///
    /// 同一 `(channel, channel_model)` 指向不同官网模型时返回 [`RulesError::Conflict`]。
    pub fn new(entries: impl IntoIterator<Item = MappingRule>) -> Result<Self, RulesError> {
        let mut map: BTreeMap<String, BTreeMap<String, OfficialModel>> = BTreeMap::new();
        for rule in entries {
            let channel_map = map.entry(rule.channel.0.clone()).or_default();
            match channel_map.entry(rule.channel_model.as_str().to_owned()) {
                Entry::Vacant(slot) => {
                    slot.insert(rule.official);
                }
                Entry::Occupied(existing) => {
                    if existing.get() != &rule.official {
                        return Err(RulesError::Conflict {
                            channel: rule.channel,
                            channel_model: rule.channel_model,
                        });
                    }
                }
            }
        }
        Ok(Self(map))
    }

    pub(crate) fn lookup(
        &self,
        channel: &ChannelId,
        name: &ChannelModelName,
    ) -> Option<&OfficialModel> {
        self.0.get(channel.0.as_str())?.get(name.as_str())
    }
}

/// 渠道模型名到官网模型的精确规则映射表。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappingTable {
    officials: OfficialModels,
    rules: MappingRules,
}

impl MappingTable {
    /// 由已知官网模型集合与显式规则表构造映射表。
    #[must_use]
    pub fn new(officials: OfficialModels, rules: MappingRules) -> Self {
        Self { officials, rules }
    }

    /// 按精确规则映射单个渠道模型名：先查显式规则（目标未知报 [`UnmappedReason::OfficialModelUnknown`]，已知则与同名合并去重，唯一得 [`MapRule::Explicit`]，多个报 [`UnmappedReason::Ambiguous`]）；无显式规则时按逐字同名得 [`MapRule::Identical`]、[`UnmappedReason::Ambiguous`] 或 [`UnmappedReason::NoExactMatch`]。
    #[must_use]
    pub fn map(&self, channel: &ChannelId, channel_model: &ChannelModelName) -> MappingOutcome {
        let mut candidates = self.officials.find_by_model_name(channel_model.as_str());
        let Some(target) = self.rules.lookup(channel, channel_model) else {
            return resolve_candidates(channel, channel_model, candidates, MapRule::Identical);
        };
        if !self.officials.contains(target) {
            let official = target.clone();
            let reason = UnmappedReason::OfficialModelUnknown { official };
            return unmapped(channel, channel_model, reason);
        }
        candidates.push(target.clone());
        resolve_candidates(channel, channel_model, candidates, MapRule::Explicit)
    }

    /// 批量映射渠道模型清单，保持输入顺序且不去重。
    #[must_use]
    pub fn map_all(&self, channel: &ChannelId, names: &[ChannelModelName]) -> MappingBatch {
        let mut mapped = Vec::new();
        let mut unmapped = Vec::new();
        for name in names {
            match self.map(channel, name) {
                MappingOutcome::Mapped { official, rule } => {
                    mapped.push(MappedEntry::new(name.clone(), official, rule));
                }
                MappingOutcome::Unmapped {
                    channel,
                    channel_model,
                    reason,
                } => {
                    unmapped.push(UnmappedEntry::new(channel, channel_model, reason));
                }
            }
        }
        MappingBatch::new(mapped, unmapped)
    }
}

fn unmapped(
    channel: &ChannelId,
    channel_model: &ChannelModelName,
    reason: UnmappedReason,
) -> MappingOutcome {
    MappingOutcome::Unmapped {
        channel: channel.clone(),
        channel_model: channel_model.clone(),
        reason,
    }
}

fn resolve_candidates(
    channel: &ChannelId,
    channel_model: &ChannelModelName,
    candidates: Vec<OfficialModel>,
    rule: MapRule,
) -> MappingOutcome {
    if let Some(candidates) = AmbiguousCandidates::new(candidates.iter().cloned()) {
        let reason = UnmappedReason::Ambiguous { candidates };
        return unmapped(channel, channel_model, reason);
    }
    match candidates.into_iter().next() {
        Some(official) => MappingOutcome::Mapped { official, rule },
        None => unmapped(channel, channel_model, UnmappedReason::NoExactMatch),
    }
}
