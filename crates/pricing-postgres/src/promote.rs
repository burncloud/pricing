use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{SellingPriceVersion, TokenPrices};
use kernel::model::{ChannelId, ModelId, UnixMillis};
use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, GuardInput, MappingStatus};

use crate::{PostgresPriceVersions, PromoteError};

/// 候选售价自动转生效的结果。
///
/// - `Promoted`：通过 `pricing_guard` 全部规则，已写入生效售价（返回写入的版本）。
/// - `Blocked`：命中至少一条拦截规则，没有写入，沿用旧价；列表是 `pricing_guard` 给出的原因，顺序固定、非空。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromoteOutcome {
    Promoted(SellingPriceVersion),
    Blocked(Vec<BlockReason>),
}

fn guard_reasons(
    previous: Option<TokenPrices>,
    current: TokenPrices,
    threshold: ChangeThreshold,
) -> Option<Vec<BlockReason>> {
    let input = GuardInput::new(
        FetchStatus::Succeeded,
        previous,
        Some(current),
        MappingStatus::Mapped,
        threshold,
    );
    let verdict = pricing_guard::evaluate(&input);
    (!verdict.is_pass()).then(|| verdict.reasons().to_vec())
}

pub(crate) enum CandidateDecision {
    Pass(SellingPriceVersion),
    Blocked(Vec<BlockReason>),
}

impl PostgresPriceVersions {
    async fn exact_candidate(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<SellingPriceVersion, PromoteError> {
        let candidate = self
            .candidate_at(channel, model, at)
            .await
            .map_err(PromoteError::Store)?;
        if candidate.effective_at != at {
            let err = PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion);
            return Err(PromoteError::Store(err));
        }
        Ok(candidate)
    }

    pub(crate) async fn evaluate_candidate(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
        threshold: ChangeThreshold,
    ) -> Result<CandidateDecision, PromoteError> {
        let candidate = self.exact_candidate(channel, model, at).await?;
        let previous = match self.selling_at(channel, model, at).await {
            Ok(version) => Some(version.selling),
            Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => None,
            Err(error) => return Err(PromoteError::Store(error)),
        };
        if let Some(reasons) = guard_reasons(previous, candidate.selling, threshold) {
            return Ok(CandidateDecision::Blocked(reasons));
        }
        Ok(CandidateDecision::Pass(candidate))
    }

    /// 检查 `at` 时刻的候选售价并决定是否转为生效售价。通过则写入 `selling_price_versions` 返回 [`PromoteOutcome::Promoted`]；拦截则不写入、旧价不变并返回 [`PromoteOutcome::Blocked`]。与 [`Self::confirm_candidate`] 不同，本方法按 `threshold` 与旧价（首次上架为 `None`）对比。本方法不写自动生效审计；已有待确认记录的候选要自动生效并留审计，应走 [`Self::review_candidate`]。
    ///
    /// # Errors
    ///
    /// 无精确匹配候选（`PriceVersionRejection::NoEffectiveVersion`）或读写存储失败返回 [`PromoteError::Store`]。
    pub async fn promote_candidate(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
        threshold: ChangeThreshold,
    ) -> Result<PromoteOutcome, PromoteError> {
        match self
            .evaluate_candidate(channel, model, at, threshold)
            .await?
        {
            CandidateDecision::Blocked(reasons) => Ok(PromoteOutcome::Blocked(reasons)),
            CandidateDecision::Pass(candidate) => {
                self.insert_selling(candidate.clone())
                    .await
                    .map_err(PromoteError::Store)?;
                Ok(PromoteOutcome::Promoted(candidate))
            }
        }
    }

    /// 将人工确认后的候选售价按 `effective_at` 写入 `selling_price_versions`。以 `previous = None` 调 `pricing_guard::evaluate`，价格突变等被 [`Self::promote_candidate`] 拦截的候选可放行，缺价或输入、输出单价为 0 一律拒绝（缓存输入单价为 0 表示没有缓存价，放行）；不读时钟，不校验时刻先后。
    ///
    /// # Errors
    ///
    /// 缺价或有单价为 0 返回 [`PromoteError::Rejected`] 且不写入；`candidate_at` 无精确匹配候选（`PriceVersionRejection::NoEffectiveVersion`）或读写存储失败返回 [`PromoteError::Store`]。
    pub async fn confirm_candidate(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        candidate_at: UnixMillis,
        effective_at: UnixMillis,
    ) -> Result<SellingPriceVersion, PromoteError> {
        let mut candidate = self.exact_candidate(channel, model, candidate_at).await?;
        if let Some(reasons) = guard_reasons(None, candidate.selling, ChangeThreshold::default()) {
            return Err(PromoteError::Rejected(reasons));
        }
        candidate.effective_at = effective_at;
        self.insert_selling(candidate.clone())
            .await
            .map_err(PromoteError::Store)?;
        Ok(candidate)
    }
}
