use std::fmt::Write as _;
use std::io::Write;
use std::sync::{Mutex, PoisonError};

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::SellingPriceVersion;
use kernel::model::{ChannelId, ModelId, UnixMillis};
use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, GuardInput, MappingStatus};

use crate::promote::CandidateDecision;
use crate::store::CandidateEnqueue;
use crate::{PostgresPriceVersions, PromoteError, StoreError};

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
/// - `Promoted`：通过 pricing-guard 全部规则，本次已写入生效售价；或该候选此前已转为生效价（当前生效行与候选逐字段相等），返回该已有生效行，不重复写入、不补写审计（判定被拦截进入带候选时刻的入队分支时，只有没有待确认记录命中才会返回这一路径，且不入队、不告警）。
/// - `Queued`：被拦截，本次调用没有写入新的生效售价。分两种情形：新写入待确认队列并写出告警（含 `candidate_at = None` 的情形，当前生效售价不变）；或复用已有记录，即同一候选键已有 ID 不同的待确认记录，返回该已有记录，不写新记录、不告警——即使该候选此时已转为生效价（此时生效价已是该候选，而非沿用旧价）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReviewOutcome {
    Promoted(SellingPriceVersion),
    Queued(PendingConfirmation),
}

/// 告警出口：每条新写入待确认队列的记录对应一次 `alert` 调用。实现要自己处理写失败，不能影响入队结果。
pub trait AlertSink: Send + Sync {
    /// 接收一条已写入待确认队列的记录并输出告警。
    fn alert(&self, entry: &PendingConfirmation);
}

fn logfmt_value(value: &str) -> String {
    let mut out = String::new();
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() || c == '\u{2028}' || c == '\u{2029}' => {
                let _ = write!(out, "\\u{:04x}", u32::from(c));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// 字符串值按 logfmt 转义（引号、反斜线、换行、回车、制表、其他控制字符与 Unicode 行/段分隔符），所以一条记录永远是一行；键值对、固定键序，没有候选时 `candidate_at=none`。
#[must_use]
pub fn format_alert(entry: &PendingConfirmation) -> String {
    let candidate = entry
        .candidate_at
        .map_or_else(|| "none".to_owned(), |at| at.0.to_string());
    let id = logfmt_value(&entry.id);
    let channel = logfmt_value(&entry.channel.0);
    let model = logfmt_value(&entry.model.0);
    let at = entry.created_at.0;
    let reasons = logfmt_value(&entry.reasons.join(","));
    format!(
        "event=\"price_confirmation_pending\" id={id} channel={channel} model={model} at={at} candidate_at={candidate} reasons={reasons}"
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
    /// 检查并处理一个候选售价：通过则自动转生效（或该候选此前已转生效时幂等返回已有生效行）；被拦截（含抓取/映射失败或无精确候选）时本次不写生效价，进入待确认处理——按下面情形与去重、幂等规则，可能新写入待确认队列并告警、返回已有待确认记录（不写新记录、不告警）、返回已有生效行（仅带候选时刻且无待确认记录命中时，不入队、不告警），或返回错误（不告警）。
    ///
    /// 三类进入入队分支的情形：
    /// 1. `check.fetch == FetchStatus::Failed` 或 `check.mapping == MappingStatus::Failed`：不查候选、不转生效，直接以 `candidate_at = None` 尝试写入待确认队列（写入成功时告警并返回 [`ReviewOutcome::Queued`]，失败时返回错误且不告警）；
    /// 2. 经内部 `evaluate_candidate`（与 [`Self::promote_candidate`] 共用 `pricing_guard::evaluate` 判定逻辑，但本步不写入生效价）判定被拦截：本次不写生效价，携带 `candidate_at = Some(check.at)` 与全部拦截原因编码进入带候选时刻的入队分支；并非必然新入队或告警，按下面「幂等与去重」的顺序，可能返回 `StoreError::DuplicateId`（不告警）、返回已有待确认记录 [`ReviewOutcome::Queued`]（不写新记录、不告警，即使该候选已转生效）、返回已有生效行 [`ReviewOutcome::Promoted`]（不入队、不告警），或新写入待确认记录并在写入成功后告警；
    /// 3. `check.at` 时刻没有精确匹配的候选（例如查不到官网价而未生成候选）：以 `candidate_at = None` 与 `missing_price` 尝试写入待确认队列（写入成功时告警并返回 [`ReviewOutcome::Queued`]，失败时返回错误且不告警）。
    ///
    /// 告警只在待确认记录成功写入数据库之后才调用 `sink.alert`；复用已有记录、命中已有生效行或入队失败时均不写告警。
    ///
    /// 幂等与去重（带候选时刻的入队，在一个数据库事务内先取候选键咨询锁，再按下面的顺序检查）：
    /// 1. 先查待确认记录，一条语句，条件是 `id = $1 OR (channel, model, candidate_at 匹配)`，排序是 `ORDER BY (id = $1) DESC, created_at, id LIMIT 1`：ID 命中的行优先，命中的是另一个候选的行时也优先。ID 命中返回 `StoreError::DuplicateId`；只有候选键命中（ID 不同）返回该已有记录 [`ReviewOutcome::Queued`]，不写新记录、不重复调用 `sink.alert`；
    /// 2. ID 和候选键都未命中，才查生效价：当前生效行与该候选逐字段相等时返回该生效行 [`ReviewOutcome::Promoted`]，不入队、不告警；
    /// 3. 前两步都未命中，才插入待确认记录并告警。
    ///
    /// 所以该候选已有待确认记录时，即使它此时已被转为生效价，被拦截判定之后进入入队分支的调用仍返回 [`ReviewOutcome::Queued`]（原待确认记录），不会返回 [`ReviewOutcome::Promoted`]；ID 命中时返回 `StoreError::DuplicateId` 而不是 `Queued`，该 ID 属于另一个候选的待确认记录、或该候选此时已转为生效价，也一样。数据库部分唯一索引 `pending_confirmations_candidate_key`（`WHERE candidate_at IS NOT NULL`）是最后一道防线：不取锁的写入者在检查之后、插入之前抢先写入同一候选键导致唯一索引冲突时，经内部 `pending_after_conflict` 调用 `pending_for_check` 用同一条语句、同一快照回读，规则同第 1 步（ID 命中返回 `StoreError::DuplicateId`，仅候选键命中返回 [`ReviewOutcome::Queued`] 已有记录）；回读返回 `Ok(None)`（未命中任何行）时保留原冲突错误，回读返回 `Err` 时返回该回读错误，两种情况（以及命中已有记录或重复 ID 时）均不告警。
    ///
    /// 其他幂等规则：
    /// - 已有待确认记录的候选若换了阈值等条件重新检查并通过，会在同一个数据库事务内写入生效售价并向只插入审计表 `pending_auto_promotions` 写入一条审计记录（记录原待确认记录 ID、生效价版本 ID、本次 `check.id` 与复查时刻 `check.at`，按 `(channel, model, candidate_at)` 唯一），原待确认记录保留；写审计失败（例如 `check.id` 为空或含 `NUL`）时整个事务回滚，生效价也不会写入；没有待审记录的候选一次通过时不写审计；
    /// - 生效价与自动生效审计在同一个数据库事务内写入，要么都提交要么都回滚。已转生效的同一候选再次复查命中幂等分支返回 [`ReviewOutcome::Promoted`] 时不补写审计；这同时保证若候选先经 [`Self::confirm_candidate`] 以 `effective_at == candidate_at` 人工确认后再被调用 `review_candidate`，不会把人工确认误写入自动生效审计表 `pending_auto_promotions`（审计表只记录自动生效路径）；
    /// - `candidate_at` 为 `None` 的入队（抓取失败、映射失败、缺价）不受唯一索引约束、不去重，也不视为待审候选（同一 `(channel, model)` 后续候选一次通过时不写审计）；
    /// - 判定通过的路径（不经入队分支）在该候选此前已转为生效价时（本方法的并发调用先转，或已由 [`Self::confirm_candidate`] 以 `effective_at == candidate_at` 确认，当前生效行与该候选逐字段相等）返回该生效行 [`ReviewOutcome::Promoted`]，不重复写入、不报错、不入队，返回值不取决于有没有待确认记录，所以这一路径上有没有待确认记录都返回 `Promoted`；只有判定为被拦截、进入带候选时刻的入队分支时，才按上面的顺序：没有待确认记录命中、且生效行与该候选逐字段相等，才返回 `Promoted`。若生效行不是该候选转出来的（例如同一时刻另有手工生效行，或候选 ID 已被其他生效时刻占用），判定通过的路径保留写入时的原错误（`DuplicateEffectiveAt` 或候选 ID 重复的 `StoreError::DuplicateId`），入队分支（被拦截）不报这个错，按上面的顺序入队或返回已有记录。
    ///
    /// 返回路径（与代码逐条对应）：
    /// - [`ReviewOutcome::Promoted`]：判定通过，本次写入生效价；判定通过但候选此前已转生效，返回已有生效行（见上）；判定为被拦截、进入带候选时刻的入队分支，在没有待确认记录命中时发现候选已转生效，返回该生效行，不入队、不告警；
    /// - [`ReviewOutcome::Queued`]：新写入待确认记录并告警（含 `candidate_at = None` 的情形）；或复用已有记录，即同一候选键已有 ID 不同的待确认记录，返回该已有记录，不写新记录、不告警（锁内检查与唯一索引冲突后的回读都是这样）；
    /// - `StoreError::DuplicateId`：只在入队路径上因 `check.id` 已被某条待确认记录占用而返回（带候选时刻的入队里，ID 命中先于候选键与生效价检查；`candidate_at = None` 的入队是主键冲突），不写告警；判定通过的路径不检查 `check.id` 是否重复，只在已有待确认记录时把它写进审计；判定通过的路径还可能因候选 ID 被占用返回同名错误，见上；
    /// - 其余错误：空字符串、含 `NUL`、时刻越界、数据库失败，以及上面保留原错误的情形。
    ///
    /// 并发保证与部署前提：
    /// - 保证只对本版本及以后的构建之间成立，前提是：入队与自动生效两条路径都由本版本代码自己把事务设为 `READ COMMITTED`、取同一把候选键咨询锁（`pg_advisory_xact_lock`）。键由固定命名空间 `pricing.candidate` 加带长度前缀的渠道、模型、候选时刻组成，不依赖 `search_path`、`current_schema()` 或任何表的解析结果，不同连接池、不同搜索路径取到同一把锁；加锁语句里的函数名和类型转换（`text`、`int8`）全部带 `pg_catalog.` 限定，搜索路径里排在前面的 schema 即使建了同名的 `text` 域也不会截断键。取锁后的每条语句都能看到上一个持锁者已提交的写入，所以在这个前提下，同一候选的入队与自动生效不会交错，「通过阈值」与「被拦截阈值」两个调用并发检查同一候选，也不会留下「待确认记录加已写入的生效价」却缺审计行的结果。不同 schema 里恰好同键只会多串行一次，不影响正确性；
    /// - 不取候选键锁的写入者（例如 `candidate_at` 为 `None` 的入队、[`Self::confirm_candidate`]、直接插入生效价）不在上述保证范围内；
    /// - 不支持与 pricing#55（ef0ef9a）构建同时连接同一个库运行，部署本版本前必须先排空所有 #55 构建；#55 之前的版本没有任何候选键锁，同样不支持混跑。混跑时不对互斥、不交错或审计完整性做任何承诺；
    /// - 旧锁只是尽力而为的缓解，代码里每条加锁路径仍先取旧锁、再取新锁（本版本各路径之间顺序固定，不会死锁）。旧锁的键与 #55 相同（`current_schema()` 加同样的带长度前缀的渠道、模型、候选时刻）。它不提供保护的情形包括：各实例 `current_schema()` 不同或为 NULL（NULL 时 #55 实际不取锁）；#55 会话的隔离级别高于 `READ COMMITTED`（它在等锁的语句开始时已取得快照，取到锁后仍看不到本版本已提交的写入）。待确认池里的旧构建都退役后，会在后续版本移除旧锁（暂缓项，未登记任务号）。
    ///
    /// # Errors
    ///
    /// 入队路径上 `check.id` 重复返回 [`PromoteError::Store`]（内含 `StoreError::DuplicateId`）且不写告警，判定通过的路径除外，见「返回路径」；空字符串、含 `NUL`、时刻越界或数据库失败同样返回 [`PromoteError::Store`]。
    pub async fn review_candidate(
        &self,
        check: &CandidateCheck,
        sink: &impl AlertSink,
    ) -> Result<ReviewOutcome, PromoteError> {
        if check.fetch == FetchStatus::Failed || check.mapping == MappingStatus::Failed {
            let reasons = blocked_without_candidate(check.fetch, check.mapping, check.threshold);
            return self.enqueue(check, None, &reasons, sink).await;
        }
        let candidate = match self
            .evaluate_candidate(&check.channel, &check.model, check.at, check.threshold)
            .await
        {
            Ok(CandidateDecision::Pass(candidate)) => candidate,
            Ok(CandidateDecision::Blocked(reasons)) => {
                return self.enqueue(check, Some(check.at), &reasons, sink).await;
            }
            Err(PromoteError::Store(PriceVersionError::Rejected(
                PriceVersionRejection::NoEffectiveVersion,
            ))) => {
                let reasons = blocked_without_candidate(
                    FetchStatus::Succeeded,
                    MappingStatus::Mapped,
                    check.threshold,
                );
                return self.enqueue(check, None, &reasons, sink).await;
            }
            Err(error) => return Err(error),
        };
        match self
            .promote_selling_with_audit(candidate, &check.id, check.at)
            .await
        {
            Ok(version) => Ok(ReviewOutcome::Promoted(version)),
            Err(error) => match error {
                PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt)
                | PriceVersionError::Storage(StoreError::DuplicateId) => {
                    self.already_promoted(check, PromoteError::Store(error))
                        .await
                }
                other @ (PriceVersionError::Rejected(_) | PriceVersionError::Storage(_)) => {
                    Err(PromoteError::Store(other))
                }
            },
        }
    }

    async fn already_promoted(
        &self,
        check: &CandidateCheck,
        error: PromoteError,
    ) -> Result<ReviewOutcome, PromoteError> {
        let live = self
            .selling_at(&check.channel, &check.model, check.at)
            .await;
        let Ok(row) = live else {
            return Err(error);
        };
        let candidate = self
            .candidate_at(&check.channel, &check.model, check.at)
            .await;
        match candidate {
            Ok(found) if found == row => Ok(ReviewOutcome::Promoted(row)),
            _ => Err(error),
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
        let Some(at) = candidate_at else {
            return self.insert_pending_or_existing(entry, sink).await;
        };
        match self.enqueue_candidate(&entry, at).await {
            Ok(CandidateEnqueue::Inserted) => {
                sink.alert(&entry);
                Ok(ReviewOutcome::Queued(entry))
            }
            Ok(CandidateEnqueue::Existing(found)) => Ok(ReviewOutcome::Queued(found)),
            Ok(CandidateEnqueue::Promoted(live)) => Ok(ReviewOutcome::Promoted(live)),
            Err(
                error @ PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt),
            ) => {
                let (channel, model) = (&entry.channel, &entry.model);
                self.pending_after_conflict(&entry.id, channel, model, at, error)
                    .await
            }
            Err(error) => Err(PromoteError::Store(error)),
        }
    }

    pub(crate) async fn insert_pending_or_existing(
        &self,
        entry: PendingConfirmation,
        sink: &impl AlertSink,
    ) -> Result<ReviewOutcome, PromoteError> {
        match self.insert_pending(&entry).await {
            Ok(()) => {
                sink.alert(&entry);
                Ok(ReviewOutcome::Queued(entry))
            }
            Err(error) => match (&error, entry.candidate_at) {
                (
                    PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt),
                    Some(at),
                ) => {
                    let (channel, model) = (&entry.channel, &entry.model);
                    self.pending_after_conflict(&entry.id, channel, model, at, error)
                        .await
                }
                _ => Err(PromoteError::Store(error)),
            },
        }
    }

    pub(crate) async fn pending_after_conflict(
        &self,
        id: &str,
        channel: &ChannelId,
        model: &ModelId,
        candidate_at: UnixMillis,
        original: PriceVersionError<StoreError>,
    ) -> Result<ReviewOutcome, PromoteError> {
        match self
            .pending_for_check(id, channel, model, candidate_at)
            .await
        {
            Ok(Some(existing)) if existing.id == id => Err(PromoteError::Store(
                PriceVersionError::Storage(StoreError::DuplicateId),
            )),
            Ok(Some(existing)) => Ok(ReviewOutcome::Queued(existing)),
            Ok(None) => Err(PromoteError::Store(original)),
            Err(error) => Err(PromoteError::Store(error)),
        }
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
