use std::io::Write;
use std::sync::{Mutex, PoisonError};

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::SellingPriceVersion;
use kernel::model::{ChannelId, ModelId, UnixMillis};
use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, GuardInput, MappingStatus};

use crate::{PostgresPriceVersions, PromoteError, PromoteOutcome};

pub use crate::store::PendingConfirmation;

/// 一次候选检查的输入。`id` 是待确认记录的唯一 ID（调用方生成）；`at` 既是候选的生效时刻，也记为入队时刻（本模块不读时钟）。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateCheck {
    /// 待确认记录的唯一 ID（由调用方生成）。
    pub id: String,
    /// 渠道。
    pub channel: ChannelId,
    /// 模型。
    pub model: ModelId,
    /// 候选的生效时刻，也是入队记录的 `created_at`。
    pub at: UnixMillis,
    /// 本次抓取状态。
    pub fetch: FetchStatus,
    /// 本次映射状态。
    pub mapping: MappingStatus,
    /// 价格突变拦截阈值。
    pub threshold: ChangeThreshold,
}

impl CandidateCheck {
    /// 构造一次候选检查输入。
    #[must_use]
    pub const fn new(
        id: String,
        channel: ChannelId,
        model: ModelId,
        at: UnixMillis,
        fetch: FetchStatus,
        mapping: MappingStatus,
        threshold: ChangeThreshold,
    ) -> Self {
        Self {
            id,
            channel,
            model,
            at,
            fetch,
            mapping,
            threshold,
        }
    }
}

/// 一次候选检查的结果。
///
/// - `Promoted`：通过 pricing-guard 全部规则，已写入生效售价。
/// - `Queued`：被拦截，没有写入生效售价（沿用旧价），已写入待确认队列并写出告警。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewOutcome {
    Promoted(SellingPriceVersion),
    Queued(PendingConfirmation),
}

/// 告警出口：每条入队记录对应一次 `alert` 调用。实现要自己处理写失败，不能影响入队结果。
pub trait AlertSink: Send + Sync {
    /// 接收一条已写入待确认队列的记录并输出告警。
    fn alert(&self, entry: &PendingConfirmation);
}

/// 把入队记录格式化成一行可检索的结构化日志：键值对、固定键序、字符串值用 Debug 引号转义，没有候选时 `candidate_at=none`。
#[must_use]
pub fn format_alert(entry: &PendingConfirmation) -> String {
    let candidate = entry
        .candidate_at
        .map_or_else(|| "none".to_owned(), |at| at.0.to_string());
    let id = &entry.id;
    let channel = &entry.channel.0;
    let model = &entry.model.0;
    let at = entry.created_at.0;
    let reasons = entry.reasons.join(",");
    format!(
        "event=\"price_confirmation_pending\" id={id:?} channel={channel:?} model={model:?} at={at} candidate_at={candidate} reasons={reasons:?}"
    )
}

/// 把告警写成一行一条日志的 `Write` 实现（例如传 `std::io::stderr()`；测试传 `Vec<u8>`）。写失败被忽略。
#[derive(Debug)]
pub struct WriteAlertSink<W> {
    writer: Mutex<W>,
}

impl<W> WriteAlertSink<W> {
    /// 用给定的写入目标构造告警出口。
    #[must_use]
    pub const fn new(writer: W) -> Self {
        Self {
            writer: Mutex::new(writer),
        }
    }

    /// 消费本告警出口并取出底层写入目标。
    #[must_use]
    pub fn into_inner(self) -> W {
        self.writer
            .into_inner()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl<W: Write + Send> AlertSink for WriteAlertSink<W> {
    fn alert(&self, entry: &PendingConfirmation) {
        let mut writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let _ = writeln!(writer, "{}", format_alert(entry));
    }
}

impl PostgresPriceVersions {
    /// 检查并处理一个候选售价：通过则自动转生效；被拦截则不写生效价、沿用旧价，写入待确认队列并写告警。
    ///
    /// 三类入队情形：
    /// 1. `check.fetch == FetchStatus::Failed` 或 `check.mapping == MappingStatus::Failed`：不查候选、不转生效，直接以 `candidate_at = None` 入队并告警；
    /// 2. 经 [`Self::promote_candidate`] 判定被拦截：以 `candidate_at = Some(check.at)` 与全部拦截原因编码入队并告警，旧价保持不变；
    /// 3. `check.at` 时刻没有精确匹配的候选（例如查不到官网价而未生成候选）：以 `candidate_at = None` 与 `missing_price` 入队并告警。
    ///
    /// 告警只在待确认记录成功写入数据库之后才调用 `sink.alert`；入队失败时返回错误且不写告警。
    ///
    /// # Errors
    ///
    /// 重复 `check.id` 返回 [`PromoteError::Store`]（内含 `StoreError::DuplicateId`）且不写告警；空字符串、含 `NUL`、时刻越界或数据库失败同样返回 [`PromoteError::Store`]。
    pub async fn review_candidate(
        &self,
        check: &CandidateCheck,
        sink: &impl AlertSink,
    ) -> Result<ReviewOutcome, PromoteError> {
        if check.fetch == FetchStatus::Failed || check.mapping == MappingStatus::Failed {
            let reasons = blocked_without_candidate(check.fetch, check.mapping, check.threshold);
            return self.enqueue(check, None, &reasons, sink).await;
        }
        match self
            .promote_candidate(&check.channel, &check.model, check.at, check.threshold)
            .await
        {
            Ok(PromoteOutcome::Promoted(version)) => Ok(ReviewOutcome::Promoted(version)),
            Ok(PromoteOutcome::Blocked(reasons)) => {
                self.enqueue(check, Some(check.at), &reasons, sink).await
            }
            Err(PromoteError::Store(PriceVersionError::Rejected(
                PriceVersionRejection::NoEffectiveVersion,
            ))) => {
                let reasons = blocked_without_candidate(
                    FetchStatus::Succeeded,
                    MappingStatus::Mapped,
                    check.threshold,
                );
                self.enqueue(check, None, &reasons, sink).await
            }
            Err(error) => Err(error),
        }
    }

    async fn enqueue(
        &self,
        check: &CandidateCheck,
        candidate_at: Option<UnixMillis>,
        reasons: &[BlockReason],
        sink: &impl AlertSink,
    ) -> Result<ReviewOutcome, PromoteError> {
        let entry = PendingConfirmation {
            id: check.id.clone(),
            channel: check.channel.clone(),
            model: check.model.clone(),
            candidate_at,
            created_at: check.at,
            reasons: reasons.iter().map(BlockReason::code).collect(),
        };
        self.insert_pending(&entry)
            .await
            .map_err(PromoteError::Store)?;
        sink.alert(&entry);
        Ok(ReviewOutcome::Queued(entry))
    }
}

fn blocked_without_candidate(
    fetch: FetchStatus,
    mapping: MappingStatus,
    threshold: ChangeThreshold,
) -> Vec<BlockReason> {
    let input = GuardInput::new(fetch, None, None, mapping, threshold);
    pricing_guard::evaluate(&input).reasons().to_vec()
}
