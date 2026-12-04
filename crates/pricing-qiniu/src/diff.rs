use std::collections::BTreeSet;

use pricing_mapping::ChannelModelName;

use crate::QiniuModelList;

/// 两次七牛云模型清单之间的在售变动结果。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelListDiff {
    /// 本次变为在售（上次不在售）的模型名，按 `id` 字典序排列。
    pub discovered: Vec<ChannelModelName>,
    /// 上次在售、本次不在售（消失或变为 `unavailable`）的下架候选模型名，按 `id` 字典序排列。
    pub delisting_candidates: Vec<ChannelModelName>,
}
impl ModelListDiff {
    /// 构造模型清单变动结果。
    #[must_use]
    pub const fn new(
        discovered: Vec<ChannelModelName>,
        delisting_candidates: Vec<ChannelModelName>,
    ) -> Self {
        Self {
            discovered,
            delisting_candidates,
        }
    }
}
/// 比较前后两份七牛云模型清单，按在售（`service_status = "available"`）集合产出新上模型与下架候选。
#[must_use]
pub fn diff_model_lists(
    previous: Option<&QiniuModelList>,
    current: &QiniuModelList,
) -> ModelListDiff {
    let prev_ids = previous.map_or_else(Vec::new, QiniuModelList::offered_ids);
    let prev: BTreeSet<ChannelModelName> = prev_ids.into_iter().collect();
    let curr: BTreeSet<ChannelModelName> = current.offered_ids().into_iter().collect();
    let discovered = curr.difference(&prev).cloned().collect();
    let delisting_candidates = prev.difference(&curr).cloned().collect();
    ModelListDiff::new(discovered, delisting_candidates)
}
