//! 渠道模型名到官网模型的精确规则映射。
//!
//! 纯逻辑、无 IO、无异步、无数据库：
//! - 仅支持同名规则（与已知官网模型 `ModelId` 逐字相同，区分大小写、不去空白）和显式规则（`(channel, channel_model)` 精确条目）；
//! - 不做模糊、前缀、后缀、包含、大小写折叠或去厂商前缀猜测；
//! - 未命中、显式目标未知或候选不唯一均返回 [`MappingOutcome::Unmapped`]，带原始 `channel` 与 `channel_model` 交由 `T-0012-8`。

#![forbid(unsafe_code)]

mod names;
mod outcome;
mod table;

#[cfg(test)]
mod tests;

pub use names::{ChannelModelName, ChannelModelNameError, OfficialModel};
pub use outcome::{
    AmbiguousCandidates, MapRule, MappedEntry, MappingBatch, MappingOutcome, UnmappedEntry,
    UnmappedReason,
};
pub use table::{MappingRule, MappingRules, MappingTable, OfficialModels, RulesError};
