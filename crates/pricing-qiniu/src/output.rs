use std::collections::BTreeMap;
use std::num::NonZeroU64;

use kernel::model::ChannelId;
use pricing_mapping::{ChannelModelName, MapRule, MappingOutcome, MappingTable, OfficialModel};

use crate::{map_offered_models, MaxOutputTokens, QiniuModelList, QINIU_CHANNEL_ID};

/// 映射成功且具有非零最大输出 token 数的七牛云模型条目，可供目录写入 `max_output_tokens`。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputLimitEntry {
    /// 渠道原始模型名。
    pub channel_model: ChannelModelName,
    /// 映射到的唯一已知官网模型。
    pub official: OfficialModel,
    /// 命中的精确规则种类。
    pub rule: MapRule,
    /// 大于 0 的最大输出 token 数。
    pub max_output_tokens: NonZeroU64,
}

impl OutputLimitEntry {
    /// 构造带有效最大输出 token 数的已映射模型条目。
    #[must_use]
    pub const fn new(
        channel_model: ChannelModelName,
        official: OfficialModel,
        rule: MapRule,
        max_output_tokens: NonZeroU64,
    ) -> Self {
        Self {
            channel_model,
            official,
            rule,
            max_output_tokens,
        }
    }
}

/// 映射成功但缺少有效最大输出 token 数（接口返回 `0`）的模型记录，不上架并交给 `T-0012-8`。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingMaxOutput {
    /// 渠道标识。
    pub channel: ChannelId,
    /// 渠道原始模型名。
    pub channel_model: ChannelModelName,
    /// 映射到的唯一已知官网模型。
    pub official: OfficialModel,
}

impl MissingMaxOutput {
    /// 构造缺少有效最大输出 token 数的已映射模型记录。
    #[must_use]
    pub const fn new(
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

/// 在售模型的最大输出 token 数分类结果，三个列表均按 `channel_model` 字典序排列。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputLimitBatch {
    /// 映射成功且最大输出大于 0 的模型条目，可交给目录上架。
    pub with_limit: Vec<OutputLimitEntry>,
    /// 映射成功但拿不到有效最大输出（接口给出 `0`）的模型，不上架并交给 `T-0012-8`。
    pub missing_max_output: Vec<MissingMaxOutput>,
    /// 映射失败的结果列表，每项均为 [`MappingOutcome::Unmapped`]，已由映射阶段交给 `T-0012-8`。
    pub unmapped: Vec<MappingOutcome>,
}

impl OutputLimitBatch {
    /// 构造最大输出 token 数分类结果。
    #[must_use]
    pub const fn new(
        with_limit: Vec<OutputLimitEntry>,
        missing_max_output: Vec<MissingMaxOutput>,
        unmapped: Vec<MappingOutcome>,
    ) -> Self {
        Self {
            with_limit,
            missing_max_output,
            unmapped,
        }
    }
}

/// 对当前清单中在售（`service_status = "available"`）的七牛云模型做精确映射，并按最大输出 token 数分类。
///
/// 三个输出列表均按 `channel_model` 字典序排列：映射成功且最大输出大于 0 的进入 `with_limit`；
/// 映射成功但最大输出为 0（或无法从清单查得）的进入 `missing_max_output`，不上架并交给 `T-0012-8`；
/// 映射失败的保持在 `unmapped`；`unavailable` 模型不出现在任何列表中。
#[must_use]
pub fn classify_output_limits(table: &MappingTable, current: &QiniuModelList) -> OutputLimitBatch {
    let channel = ChannelId(QINIU_CHANNEL_ID.to_owned());
    let batch = map_offered_models(table, current);
    let limits: BTreeMap<&ChannelModelName, MaxOutputTokens> = current
        .entries()
        .iter()
        .map(|entry| (&entry.id, entry.max_output_tokens))
        .collect();
    let mut with_limit = Vec::new();
    let mut missing_max_output = Vec::new();
    for entry in batch.mapped {
        let limit = limits
            .get(&entry.channel_model)
            .copied()
            .unwrap_or(MaxOutputTokens::Zero);
        match limit {
            MaxOutputTokens::Known(max_output_tokens) => {
                let item = OutputLimitEntry::new(
                    entry.channel_model,
                    entry.official,
                    entry.rule,
                    max_output_tokens,
                );
                with_limit.push(item);
            }
            MaxOutputTokens::Zero => {
                let ch = channel.clone();
                let item = MissingMaxOutput::new(ch, entry.channel_model, entry.official);
                missing_max_output.push(item);
            }
        }
    }
    let mut unmapped = Vec::new();
    for entry in batch.unmapped {
        unmapped.push(MappingOutcome::from(entry));
    }
    OutputLimitBatch::new(with_limit, missing_max_output, unmapped)
}
