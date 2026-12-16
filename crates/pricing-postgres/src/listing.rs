use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::num::NonZeroU64;

use kernel::model::{ChannelId, ModelId, UnixMillis};

use crate::store::texts;
use crate::{PostgresPriceVersions, SnapshotError, StoreError};

/// 模型因映射成功且具有可用生效售价而上架时，写入上下架记录的原因码。
pub const REASON_LISTED: &str = "mapped_with_price";

/// 模型因从渠道在售清单中消失而下架时，写入上下架记录的原因码。
pub const REASON_DELISTED: &str = "removed_from_channel";

/// 上下架动作：`Listed` 为上架（可调用），`Delisted` 为下架（明确拒绝）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListingAction {
    Listed,
    Delisted,
}

/// 参与上下架决策的候选模型。
///
/// `model` 是渠道模型名原文（目录的键、用户请求里的模型名），`official` 是映射到的官网模型名（生效售价的键），`max_output_tokens` 来自 `OutputLimitEntry`；调用方只传 `OutputLimitBatch.with_limit` 里的条目。
#[allow(missing_docs, reason = "字段说明写在结构体文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListingCandidate {
    pub model: ModelId,
    pub official: ModelId,
    pub max_output_tokens: NonZeroU64,
}

impl ListingCandidate {
    /// 构造参与上下架决策的候选模型。
    #[must_use]
    pub const fn new(model: ModelId, official: ModelId, max_output_tokens: NonZeroU64) -> Self {
        Self {
            model,
            official,
            max_output_tokens,
        }
    }
}

/// 计划中需要写入目录的一条上下架变更：`model` 为渠道模型名原文，`action` 为目标上下架动作，`max_output_tokens` 为大于 0 的最大输出 token 数（下架时沿用上次上架时的值）。
#[allow(missing_docs, reason = "字段说明写在结构体文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListingChange {
    pub model: ModelId,
    pub action: ListingAction,
    pub max_output_tokens: NonZeroU64,
}

/// 候选模型未上架的原因：`NameDiffers` 为渠道模型名与官网模型名不同（本项不上架）；`NoPrice` 为请求时刻没有生效售价（含只有候选）；`InvalidPrice` 为生效售价单价为 0、币种不是 USD 或缓存输入单价高于输入单价。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkipReason {
    NameDiffers,
    NoPrice,
    InvalidPrice,
}

/// 计划中未上架的候选模型及其原因（`model` 为渠道模型名原文，`reason` 为未上架原因），供调用方交给 `T-0012-8` 告警。
#[allow(missing_docs, reason = "字段说明写在结构体文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedModel {
    pub model: ModelId,
    pub reason: SkipReason,
}

/// 一次上下架决策产出的计划。
///
/// `changes` 只含需要改目录的项（下架在前、上架在后，各自保持确定顺序）；`skipped` 是没上架的候选及原因，按传入顺序排列，调用方交给 `T-0012-8` 告警；已经是目标状态的项不出现在任何一个列表里。
#[allow(missing_docs, reason = "字段说明写在结构体文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListingPlan {
    pub changes: Vec<ListingChange>,
    pub skipped: Vec<SkippedModel>,
}

/// 交给目录写端口的一次写入：`channel` 为渠道，`model` 为渠道模型名原文，`action` 为上下架动作，`max_output_tokens` 为大于 0 的最大输出 token 数（下架时是该模型上次上架时的值），`at` 为执行时刻。
#[allow(missing_docs, reason = "字段说明写在结构体文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogEntry {
    pub channel: ChannelId,
    pub model: ModelId,
    pub action: ListingAction,
    pub max_output_tokens: NonZeroU64,
    pub at: UnixMillis,
}

/// 持久化在 `listing_records` 表中的一条上下架记录：`entry` 为本次写入目录的内容，`reason` 为原因码（见 [`REASON_LISTED`]、[`REASON_DELISTED`]）。
#[allow(missing_docs, reason = "字段说明写在结构体文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListingRecord {
    pub entry: CatalogEntry,
    pub reason: String,
}

/// 目录写端口。
///
/// 实现应按 `entry.action` 把 `(entry.model, entry.channel)` 写成上架或下架，重复写同一条要成功（幂等）；本 crate 不提供真实实现，接 `supply-postgres` 的适配器在后续任务中提供。下架只能对当前属于 `entry.channel` 的目录行生效；目录里这个模型已属于别的渠道时，下架必须不改动该行（本 crate 不处理一个模型对应多个渠道，见 T-0012-9）。
pub trait CatalogSink {
    /// 写目录失败时返回的错误类型。
    type Error;

    /// 将一条上下架写入应用到目录。
    fn apply(&self, entry: &CatalogEntry) -> impl Future<Output = Result<(), Self::Error>> + Send;
}

/// 计算上下架计划失败：`Store` 为读取上下架记录失败，`Price` 为读取生效售价时存储层失败，`Input` 为输入不合法（`candidates` 中同一 `model` 重复，或 `offered` 非空时存在不在 `offered` 中的候选 `model`）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum PlanError {
    #[error("读取上下架记录失败：{0}")]
    Store(#[source] StoreError),
    #[error("读取生效售价失败：{0}")]
    Price(#[source] SnapshotError),
    #[error("上下架计划输入不合法：候选模型重复或不在在售清单中")]
    Input,
}

/// 执行上下架计划失败：`Store` 为执行前参数校验失败（时刻或上限越界）或写入上下架记录失败，`Sink` 为调用 [`CatalogSink::apply`] 写目录失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug)]
pub enum ApplyError<E> {
    Store(StoreError),
    Sink(E),
}

pub(crate) fn latest_state(
    records: &[ListingRecord],
) -> BTreeMap<String, (ListingAction, NonZeroU64)> {
    let mut state = BTreeMap::new();
    for record in records {
        state.insert(
            record.entry.model.0.clone(),
            (record.entry.action, record.entry.max_output_tokens),
        );
    }
    state
}

fn check_inputs(offered: &[ModelId], candidates: &[ListingCandidate]) -> Result<(), PlanError> {
    let mut seen = BTreeSet::new();
    for item in candidates {
        if !seen.insert(item.model.0.as_str()) {
            return Err(PlanError::Input);
        }
        if !offered.is_empty() && !offered.contains(&item.model) {
            return Err(PlanError::Input);
        }
    }
    Ok(())
}

impl PostgresPriceVersions {
    /// 按当前在售清单、候选模型、请求时刻的生效售价与上下架记录计算上下架计划。
    ///
    /// 只读，不写任何表。读库前先校验输入：`candidates` 中同一 `model` 不得重复（不论 `offered` 是否为空）；`offered` 非空时，每个候选的 `model` 都必须出现在 `offered` 中（按 `ModelId` 字符串精确比较，区分大小写）；不满足则返回 [`PlanError::Input`]，不读取上下架记录与售价。`offered` 为空时当作拉取异常（交给 `T-0012-8`），不下架任何模型，此时不做子集检查，仍按生效售价处理 `candidates`（重复模型检查同样生效）。在 `offered` 里但没进 `candidates` 的已上架模型保持上架，不自动下架。`changes` 中下架在前、上架在后，各自保持确定顺序。每个模型的当前状态按 `listing_records` 中 `id` 最大的最近一条记录决定。时间 `at` 由调用方给，本模块不读时钟。
    ///
    /// # Errors
    ///
    /// `candidates` 中同一 `model` 重复，或 `offered` 非空时存在不在 `offered` 中的候选 `model`，在读库前返回 [`PlanError::Input`]；读取上下架记录失败返回 [`PlanError::Store`]；读取生效售价遇到存储层失败（[`SnapshotError::Store`]）整体中止并返回 [`PlanError::Price`]。
    pub async fn plan_listing(
        &self,
        channel: &ChannelId,
        offered: &[ModelId],
        candidates: &[ListingCandidate],
        at: UnixMillis,
    ) -> Result<ListingPlan, PlanError> {
        check_inputs(offered, candidates)?;
        let records = self
            .latest_listing_records(channel)
            .await
            .map_err(PlanError::Store)?;
        let state = latest_state(&records);
        let mut changes = Vec::new();
        if !offered.is_empty() {
            for (model, &(action, max_output_tokens)) in &state {
                let still_offered = offered.iter().any(|item| item.0 == *model);
                if action == ListingAction::Listed && !still_offered {
                    let model = ModelId::new(model.clone());
                    let action = ListingAction::Delisted;
                    changes.push(ListingChange {
                        model,
                        action,
                        max_output_tokens,
                    });
                }
            }
        }
        let mut skipped = Vec::new();
        for item in candidates {
            if item.model != item.official {
                let (model, reason) = (item.model.clone(), SkipReason::NameDiffers);
                skipped.push(SkippedModel { model, reason });
                continue;
            }
            match self.selling_snapshot(channel, &item.official, at).await {
                Ok(_) => {
                    let want = (ListingAction::Listed, item.max_output_tokens);
                    if state.get(&item.model.0) != Some(&want) {
                        changes.push(ListingChange {
                            model: item.model.clone(),
                            action: ListingAction::Listed,
                            max_output_tokens: item.max_output_tokens,
                        });
                    }
                }
                Err(SnapshotError::NoPrice) => {
                    let (model, reason) = (item.model.clone(), SkipReason::NoPrice);
                    skipped.push(SkippedModel { model, reason });
                }
                Err(error @ SnapshotError::Store(_)) => return Err(PlanError::Price(error)),
                Err(_) => {
                    let (model, reason) = (item.model.clone(), SkipReason::InvalidPrice);
                    skipped.push(SkippedModel { model, reason });
                }
            }
        }
        Ok(ListingPlan { changes, skipped })
    }

    /// 执行上下架计划：先校验全部变更与时刻，再按顺序逐条先经 [`CatalogSink`] 写目录、后写 `listing_records`。
    ///
    /// 校验全部通过之前不调用 `sink`、不写表。遇到第一个失败就停下返回，之前成功的保留。
    /// 因 [`Self::plan_listing`] 的状态来自 `listing_records` 而非目录，未写上记录的变更
    /// 只在下列条件成立时重做（要求 `sink` 幂等）并补上记录：
    /// - 上架重做：模型仍在 `candidates` 中，库中无记录或最近一条记录与目标
    ///   `(Listed, max_output_tokens)` 不同，且重做时 `model == official` 并有可用生效售价；
    /// - 下架重做：未写上记录的下架在 `offered` 非空且模型未回到 `offered` 时，
    ///   会据旧 `Listed` 记录重做下架。
    ///
    /// 若因 `max_output_tokens` 变化重上架但记录写失败，模型随后从非空 `offered` 消失时，
    /// 不会重做原上架，而是据库中旧 `Listed` 记录生成后续下架（执行后写 `Delisted` 记录）。
    ///
    /// 目录写成功但记录写失败时，下列情形不会重做，目录与记录会产生残留：
    /// - 首次上架或最近为 `Delisted`（库中无当前 `Listed` 记录）写记录失败后，模型离开
    ///   非空 `offered`（或不再满足上架重做条件），规划不生成变更，目录里的上架残留；
    /// - 上限变化把目录改成新值、写记录失败后，下一次候选又要求改回旧上限：库中旧 `Listed`
    ///   记录已与目标 `(Listed, max_output_tokens)` 相同，规划不生成变更，目录仍是新上限；
    /// - 上限变化写记录失败后，模型仍在 `offered` 却不在 `candidates` 中：仍在 `offered`
    ///   中不会下架，不在候选中也不会上架，目录保留新上限、记录保留旧 `Listed`；
    /// - 上限变化写记录失败后，`offered` 为空且没有可触发上架的候选（空清单不下架；无满足
    ///   上架条件的候选也不生成上架），目录保留新上限、记录保留旧 `Listed`；
    /// - 下架写记录失败后，模型以与旧 `Listed` 记录相同的 `max_output_tokens` 回到
    ///   `candidates`：目标与旧记录相同，规划不生成上架，目录里的下架残留；
    /// - 下架写记录失败后，模型回到非空 `offered` 却不在 `candidates` 中：仍在 `offered`
    ///   中不会自动下架，不在候选中也不会上架，目录里的下架残留；
    /// - 下架写记录失败后，`offered` 为空且没有可触发上架的候选（空清单不下架；若回到
    ///   `candidates` 但目标与旧 `Listed` 记录相同也不生成上架），目录里的下架残留。
    ///
    /// 上述残留均需对账（后续任务实现，见 T-0053）。时间 `at` 由调用方给，本模块不读时钟。
    ///
    /// # Errors
    ///
    /// `at` 超出 `BIGINT` 范围返回 [`ApplyError::Store`]（[`StoreError::ClockOutOfRange`]）；任一变更的 `max_output_tokens` 超出 `BIGINT` 范围返回 [`ApplyError::Store`]（[`StoreError::MinorOutOfRange`]）；渠道名或模型名为空返回 [`ApplyError::Store`]（[`StoreError::Empty`]），含 `NUL` 返回 [`ApplyError::Store`]（[`StoreError::Nul`]），都在调用 `sink` 之前；目录写入失败返回 [`ApplyError::Sink`]；写入上下架记录失败返回 [`ApplyError::Store`]。
    pub async fn apply_listing<S: CatalogSink>(
        &self,
        sink: &S,
        channel: &ChannelId,
        plan: &ListingPlan,
        at: UnixMillis,
    ) -> Result<(), ApplyError<S::Error>> {
        if i64::try_from(at.0).is_err() {
            return Err(ApplyError::Store(StoreError::ClockOutOfRange));
        }
        for change in &plan.changes {
            if i64::try_from(change.max_output_tokens.get()).is_err() {
                return Err(ApplyError::Store(StoreError::MinorOutOfRange));
            }
        }
        texts(&[&channel.0]).map_err(ApplyError::Store)?;
        for change in &plan.changes {
            texts(&[&change.model.0]).map_err(ApplyError::Store)?;
        }
        for change in &plan.changes {
            let entry = CatalogEntry {
                channel: channel.clone(),
                model: change.model.clone(),
                action: change.action,
                max_output_tokens: change.max_output_tokens,
                at,
            };
            let reason = match change.action {
                ListingAction::Listed => REASON_LISTED,
                ListingAction::Delisted => REASON_DELISTED,
            };
            sink.apply(&entry).await.map_err(ApplyError::Sink)?;
            self.insert_listing(&entry, reason)
                .await
                .map_err(ApplyError::Store)?;
        }
        Ok(())
    }
}
