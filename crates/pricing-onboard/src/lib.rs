//! 渠道登记后自动首次抓取：内置地址与适配器，仅传 `KeyRef`，七牛按官网全价入库并幂等上架。
//! 同一渠道的 `fetch_failed` 待确认按「渠道 + 模型占位符」去重，触发时刻不进入键，因此不重复入队、不重复告警。
//! 升级前由 #62 写入的旧键 `onboard:fetch:{渠道字节数}:{渠道}:*:{时刻}` 视为同一条渠道级 `fetch_failed`：仍存在这种行时不再插入新键、不再告警，且通过条件与部分索引查询判断，不扫描 `pending_confirmations` 全表。`pending_confirmations` 拒绝改写与删除，旧行保留。

#![forbid(unsafe_code)]

use std::future::Future;

use billing::errors::{PriceVersionError as Pve, PriceVersionRejection as Pvr};
use billing::model::{DiscountRatio, SellingPriceVersionId, VersionOrigin};
use channel_registry::{
    AdapterId, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef,
    StoreError as RegistryError,
};
use kernel::model::{ChannelId, ModelId, PlatformId, UnixMillis};
use kernel::ports::Clock;
use pricing_fetch::{FailureReason, FailureSink, FetchFailure, SourceError, SourceId, VersionSink};
use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, MappingStatus};
use pricing_mapping::{MappingOutcome, MappingRules, MappingTable, OfficialModel, OfficialModels};
use pricing_openai::{
    parse_official_pricing, OfficialPriceSink, OPENAI_PLATFORM_ID, OPENAI_PRICING_URL,
    OPENAI_SOURCE_ID,
};
use pricing_postgres::{
    AlertSink, ApplyError, CandidateCheck, CatalogSink, ListingCandidate, PlanError,
    PostgresPriceVersions, PromoteError, ProposeError, ReviewOutcome, StoreError,
};
use pricing_qiniu::{
    parse_qiniu_model_list, MaxOutputTokens, QiniuModelList, QiniuServiceStatus,
    QINIU_MODEL_LIST_SOURCE_ID,
};

/// 渠道级抓取失败入待确认队列时使用的模型占位符。
pub const CHANNEL_FETCH_MODEL: &str = "*";

const FULL: DiscountRatio = DiscountRatio {
    numerator: 1,
    denominator: 1,
};
const FETCH_ERR: &str = "upstream fetch failed";
const PARSE_ERR: &str = "invalid upstream payload";
const STORE_ERR: &str = "store write failed";

/// 上游拉取端口（对接 `T-0006-9-1`）：仅接收内置适配器、地址与 `KeyRef`，不读出明文。
pub trait FetchTransport: Send + Sync {
    /// 拉取渠道模型清单原文；原始错误文本会被丢弃脱敏。
    fn fetch_models(
        &self,
        adapter: AdapterId,
        url: &str,
        key_ref: &KeyRef,
    ) -> impl Future<Output = Result<String, String>> + Send;

    /// 拉取官网价格页原文（公开页面，无需密钥）。
    fn fetch_official(&self, url: &str) -> impl Future<Output = Result<String, String>> + Send;
}

/// 首次抓取结果。`Failed` 表示抓取、解析或写入失败并已转交失败出口与 `T-0012-8` 待确认队列；`Completed` 汇总本次新增生效售价数、新入队数与目录变更数。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OnboardOutcome {
    Failed,
    Completed {
        promoted: usize,
        queued: usize,
        listed: usize,
    },
}

/// 登记或首次抓取错误（不含密钥）。`Config` 内置标识非法；`Registry` 登记失败；`Price` 查价失败；`Propose` 生成候选失败；`Promote` 审核入队失败；`Plan` 规划上下架失败；`Apply` 写目录失败。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum OnboardError<C> {
    #[error("内置抓取源配置非法")]
    Config,
    #[error("渠道登记失败：{0}")]
    Registry(#[from] RegistryError),
    #[error("读取价格版本失败：{0:?}")]
    Price(Pve<StoreError>),
    #[error("生成候选售价失败：{0}")]
    Propose(#[from] ProposeError),
    #[error("审核或入队失败：{0}")]
    Promote(#[from] PromoteError),
    #[error("规划上下架失败：{0}")]
    Plan(#[from] PlanError),
    #[error("写入目录失败")]
    Apply(ApplyError<C>),
}

/// 渠道登记后自动首次抓取编排器。
pub struct Onboarder<'a, T, M, C, F, A> {
    registry: &'a ChannelRegistry,
    prices: &'a PostgresPriceVersions,
    models: &'a M,
    catalog: &'a C,
    transport: &'a T,
    failures: &'a F,
    alerts: &'a A,
}

impl<'a, T, M, C, F, A> Onboarder<'a, T, M, C, F, A>
where
    T: FetchTransport,
    M: VersionSink<ChannelId, QiniuModelList>,
    C: CatalogSink,
    F: FailureSink<String>,
    A: AlertSink,
{
    /// 组装登记表、价格库、清单写入端、目录写入端、上游端口与失败/告警通道。
    #[must_use]
    pub const fn new(
        registry: &'a ChannelRegistry,
        prices: &'a PostgresPriceVersions,
        models: &'a M,
        catalog: &'a C,
        transport: &'a T,
        failures: &'a F,
        alerts: &'a A,
    ) -> Self {
        Self {
            registry,
            prices,
            models,
            catalog,
            transport,
            failures,
            alerts,
        }
    }

    /// 登记渠道并立即自动触发首次抓取；重复登记幂等。
    ///
    /// # Errors
    ///
    /// 渠道登记失败返回 [`OnboardError::Registry`]，其余错误见 [`Self::trigger`]。
    pub async fn register(
        &self,
        rec: &ChannelRegistration,
        rules: &MappingRules,
        clock: &impl Clock,
    ) -> Result<OnboardOutcome, OnboardError<C::Error>> {
        self.registry.upsert(rec).await?;
        self.trigger(rec, rules, clock).await
    }

    /// 对已登记渠道触发幂等首次抓取：地址与适配器由类型内置，七牛按官网全价（不抓折扣），抓取失败不写入并转交 `T-0012-8`。
    ///
    /// 渠道级 `fetch_failed` 待确认的去重键是 `onboard:fetch:{渠道字节数}:{渠道}:*`（[`CHANNEL_FETCH_MODEL`]），不含触发时刻。
    /// 同一渠道在同一时刻重试，或时钟前进后再次失败，都命中这条主键：不插入第二行，也不重复告警。
    /// 升级前由 #62 写入的旧键 `onboard:fetch:{渠道字节数}:{渠道}:*:{时刻}`（时刻为一段十进制数字）与新键等价：
    /// 该渠道仍有模型为 [`CHANNEL_FETCH_MODEL`]、`candidate_at` 为空、原因仅为 `fetch_failed` 的这种行时，通过带条件与部分索引的查询直接判断，不再全表扫描、不再插入新键、不再告警。
    /// `pending_confirmations` 拒绝 `UPDATE` 与 `DELETE`，旧行保留，不改写成新键。
    /// 映射失败（`onboard:map:`）、候选（`onboard:cand:`）和带候选时刻的价格拦截（`onboard:price:`）仍用各自的键，不受这条去重影响。
    ///
    /// # Errors
    ///
    /// 内置配置、价格/队列读写或目录写入失败返回对应 [`OnboardError`]。
    pub async fn trigger(
        &self,
        rec: &ChannelRegistration,
        rules: &MappingRules,
        clock: &impl Clock,
    ) -> Result<OnboardOutcome, OnboardError<C::Error>> {
        let (at, ep) = (clock.now(), rec.endpoint());
        let (adp, url) = match rec.kind {
            ChannelKind::Qiniu => (rec.model_list_adapter(), format!("{ep}/models")),
        };
        let Ok(models_body) = self.transport.fetch_models(adp, &url, &rec.key_ref).await else {
            return self
                .fail(QINIU_MODEL_LIST_SOURCE_ID, &rec.id, at, src_err(false))
                .await;
        };
        let Ok(list) = parse_qiniu_model_list(&models_body) else {
            return self
                .fail(QINIU_MODEL_LIST_SOURCE_ID, &rec.id, at, src_err(true))
                .await;
        };
        let Ok(official_body) = self.transport.fetch_official(OPENAI_PRICING_URL).await else {
            return self
                .fail(OPENAI_SOURCE_ID, &rec.id, at, src_err(false))
                .await;
        };
        let Ok(off_map) = parse_official_pricing(&official_body) else {
            return self
                .fail(OPENAI_SOURCE_ID, &rec.id, at, src_err(true))
                .await;
        };
        if off_map.values().any(|v| v.to_token_prices().is_err()) {
            return self
                .fail(OPENAI_SOURCE_ID, &rec.id, at, src_err(true))
                .await;
        }
        let origin = VersionOrigin("pricing-onboard:openai".to_owned());
        let sink = OfficialPriceSink::new(self.prices.clone(), origin)
            .map_err(|_| OnboardError::Config)?;
        for (key, val) in &off_map {
            if !write_if_new(&sink, key, val, at).await {
                let reason = FailureReason::Store(STORE_ERR.to_owned());
                return self.fail(OPENAI_SOURCE_ID, &rec.id, at, reason).await;
            }
        }
        if !write_if_new(self.models, &rec.id, &list, at).await {
            let reason = FailureReason::Store(STORE_ERR.to_owned());
            return self
                .fail(QINIU_MODEL_LIST_SOURCE_ID, &rec.id, at, reason)
                .await;
        }
        let plat = PlatformId(OPENAI_PLATFORM_ID.to_owned());
        let known = off_map
            .keys()
            .map(|k| OfficialModel::new(plat.clone(), k.to_model_id()));
        let table = MappingTable::new(OfficialModels::new(known), rules.clone());
        let (offered, cands, promoted, queued) =
            self.sync_models(&rec.id, &list, &table, at).await?;
        let listing = self
            .prices
            .plan_listing(&rec.id, &offered, &cands, at)
            .await?;
        self.prices
            .apply_listing(self.catalog, &rec.id, &listing, at)
            .await
            .map_err(OnboardError::Apply)?;
        Ok(OnboardOutcome::Completed {
            promoted,
            queued,
            listed: listing.changes.len(),
        })
    }

    async fn sync_models(
        &self,
        ch: &ChannelId,
        list: &QiniuModelList,
        table: &MappingTable,
        at: UnixMillis,
    ) -> Result<(Vec<ModelId>, Vec<ListingCandidate>, usize, usize), OnboardError<C::Error>> {
        let (mut offered, mut cands, mut promoted, mut queued) = (vec![], vec![], 0, 0);
        for entry in list.entries() {
            if entry.service_status != QiniuServiceStatus::Available {
                continue;
            }
            let mid = ModelId(entry.id.as_str().to_owned());
            offered.push(mid.clone());
            let MappingOutcome::Mapped { official: tgt, .. } = table.map(ch, &entry.id) else {
                let id = key_id("map", &ch.0, entry.id.as_str(), None);
                let st = (FetchStatus::Succeeded, MappingStatus::Failed);
                queued += usize::from(self.review(id, ch, mid, at, st).await?.is_some());
                continue;
            };
            let (p, q) = self.sync_price(ch, &tgt, at).await?;
            promoted += p;
            queued += q;
            if let MaxOutputTokens::Known(max_output_tokens) = entry.max_output_tokens {
                cands.push(ListingCandidate::new(mid, tgt.model, max_output_tokens));
            }
        }
        Ok((offered, cands, promoted, queued))
    }

    async fn fail(
        &self,
        src: &str,
        ch: &ChannelId,
        at: UnixMillis,
        reason: FailureReason<String>,
    ) -> Result<OnboardOutcome, OnboardError<C::Error>> {
        let sid = SourceId::new(src).map_err(|_| OnboardError::Config)?;
        self.failures
            .report(FetchFailure::new(sid, at, reason))
            .await;
        if self.legacy_channel_fetch_pending(ch).await? {
            return Ok(OnboardOutcome::Failed);
        }
        let id = key_id("fetch", &ch.0, CHANNEL_FETCH_MODEL, None);
        let model = ModelId(CHANNEL_FETCH_MODEL.to_owned());
        let st = (FetchStatus::Failed, MappingStatus::Mapped);
        let _ = self.review(id, ch, model, at, st).await?;
        Ok(OnboardOutcome::Failed)
    }

    async fn legacy_channel_fetch_pending(
        &self,
        ch: &ChannelId,
    ) -> Result<bool, OnboardError<C::Error>> {
        let model = ModelId(CHANNEL_FETCH_MODEL.to_owned());
        let prefix = legacy_channel_fetch_prefix(&ch.0);
        self.prices
            .has_pending_without_candidate_numeric_suffix(
                ch,
                &model,
                &[BlockReason::FetchFailed],
                &prefix,
            )
            .await
            .map_err(OnboardError::Price)
    }

    async fn sync_price(
        &self,
        ch: &ChannelId,
        tgt: &OfficialModel,
        at: UnixMillis,
    ) -> Result<(usize, usize), OnboardError<C::Error>> {
        let off = self
            .prices
            .official_at(&tgt.platform, &tgt.model, at)
            .await
            .map_err(OnboardError::Price)?;
        match self.prices.selling_at(ch, &tgt.model, at).await {
            Ok(live) if live.official == off.id => return Ok((0, 0)),
            Ok(_) | Err(Pve::Rejected(Pvr::NoEffectiveVersion)) => {}
            Err(err @ (Pve::Rejected(Pvr::DuplicateEffectiveAt) | Pve::Storage(_))) => {
                return Err(OnboardError::Price(err));
            }
        }
        let cand_at = match self.prices.candidate_at(ch, &tgt.model, at).await {
            Ok(cand) if cand.official == off.id => cand.effective_at,
            Ok(_) | Err(Pve::Rejected(Pvr::NoEffectiveVersion)) => {
                let cid = SellingPriceVersionId(key_id("cand", &ch.0, &tgt.model.0, Some(at.0)));
                self.prices
                    .propose_selling(ch, &tgt.platform, &tgt.model, FULL, at, cid)
                    .await?;
                at
            }
            Err(err @ (Pve::Rejected(Pvr::DuplicateEffectiveAt) | Pve::Storage(_))) => {
                return Err(OnboardError::Price(err));
            }
        };
        let id = key_id("price", &ch.0, &tgt.model.0, Some(cand_at.0));
        let st = (FetchStatus::Succeeded, MappingStatus::Mapped);
        Ok(
            match self.review(id, ch, tgt.model.clone(), cand_at, st).await? {
                Some(true) => (1, 0),
                Some(false) => (0, 1),
                None => (0, 0),
            },
        )
    }

    async fn review(
        &self,
        id: String,
        ch: &ChannelId,
        model: ModelId,
        at: UnixMillis,
        st: (FetchStatus, MappingStatus),
    ) -> Result<Option<bool>, OnboardError<C::Error>> {
        let chk = CandidateCheck::new(
            id,
            ch.clone(),
            model,
            at,
            st.0,
            st.1,
            ChangeThreshold::default(),
        );
        match self.prices.review_candidate(&chk, self.alerts).await {
            Ok(out) => Ok(Some(matches!(out, ReviewOutcome::Promoted(_)))),
            Err(PromoteError::Store(Pve::Storage(StoreError::DuplicateId))) => Ok(None),
            Err(err) => Err(OnboardError::Promote(err)),
        }
    }
}

async fn write_if_new<K: Clone, V: Clone + PartialEq>(
    sink: &impl VersionSink<K, V>,
    key: &K,
    val: &V,
    at: UnixMillis,
) -> bool {
    let Ok(cur) = sink.current(key, at).await else {
        return false;
    };
    cur.as_ref() == Some(val) || sink.write(key.clone(), val.clone(), at).await.is_ok()
}

fn src_err(parse: bool) -> FailureReason<String> {
    let err = if parse {
        SourceError::Parse(PARSE_ERR.to_owned())
    } else {
        SourceError::Fetch(FETCH_ERR.to_owned())
    };
    FailureReason::Source(err)
}

fn key_id(tag: &str, ch: &str, name: &str, at: Option<u64>) -> String {
    match at {
        Some(ts) => format!("onboard:{tag}:{}:{ch}:{name}:{ts}", ch.len()),
        None => format!("onboard:{tag}:{}:{ch}:{name}", ch.len()),
    }
}

fn legacy_channel_fetch_prefix(channel: &str) -> String {
    format!("onboard:fetch:{}:{channel}:*:", channel.len())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::future::{ready, Future};
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, PoisonError};

    use channel_registry::{
        Account, AdapterId, ChannelKind, ChannelRegistration, ChannelRegistry, KeyRef,
    };
    use kernel::model::{ChannelId, ModelId, PlatformId, UnixMillis};
    use kernel::ports::Clock;
    use pricing_fetch::{FailureReason, RecordingFailureSink, SourceError, VersionSink};
    use pricing_guard::BlockReason;
    use pricing_mapping::{ChannelModelName, MappingRule, MappingRules, OfficialModel};
    use pricing_openai::{OPENAI_PLATFORM_ID, OPENAI_PRICING_URL, OPENAI_SOURCE_ID};
    use pricing_postgres::{
        CatalogEntry, CatalogSink, PendingConfirmation, PostgresPriceVersions, WriteAlertSink,
        NO_DISCOUNT_VERSION_ID,
    };
    use pricing_qiniu::{QiniuModelList, QINIU_MODELS_URL, QINIU_MODEL_LIST_SOURCE_ID};
    use sqlx::postgres::PgPoolOptions;

    use super::{
        FetchTransport, OnboardError, OnboardOutcome, Onboarder, CHANNEL_FETCH_MODEL, FETCH_ERR,
        PARSE_ERR, STORE_ERR,
    };

    const QINIU_JSON: &str = concat!(
        r#"{"object":"list","data":["#,
        r#"{"id":"gpt-5","object":"model","created":1,"owned_by":"system","context_length":1,"max_tokens":16384,"service_status":"available"},"#,
        r#"{"id":"gpt-5-mini","object":"model","created":1,"owned_by":"system","context_length":1,"max_tokens":0,"service_status":"available"},"#,
        r#"{"id":"openai/gpt-5-nano","object":"model","created":1,"owned_by":"system","context_length":1,"max_tokens":8192,"service_status":"available"},"#,
        r#"{"id":"unknown-x","object":"model","created":1,"owned_by":"system","context_length":1,"max_tokens":4096,"service_status":"available"},"#,
        r#"{"id":"deepseek-v3","object":"model","created":1,"owned_by":"system","context_length":1,"max_tokens":8192,"service_status":"unavailable"}]}"#,
    );
    const OFF_HEAD: &str = concat!(
        "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n",
        "| Model | Input | Output | Cached input |\n| --- | --- | --- | --- |\n",
    );
    const TIERED_MD: &str = concat!(
        "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n",
        "| Model | Short context input | Short context output | Short context cached input | ",
        "Short context 30m write | Short context 12h write | Long context input | ",
        "Long context output | Long context cached input | Long context 30m write | ",
        "Long context 12h write |\n",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
        "| gpt-5.4 | $2.50 | $15.00 | $0.25 | - | - | $5.00 | $22.50 | $0.50 | - | - |\n",
    );

    fn off_md(gpt5_in: &str, gpt5_out: &str) -> String {
        let rest = "| gpt-5-mini | $0.25 | $2.00 | - |\n| gpt-5-nano | $0.05 | $0.40 | $0.005 |\n";
        format!("{OFF_HEAD}| gpt-5 | {gpt5_in} | {gpt5_out} | $0.125 |\n{rest}")
    }

    struct MemModels(Mutex<(BTreeMap<String, QiniuModelList>, usize, bool)>);
    impl VersionSink<ChannelId, QiniuModelList> for MemModels {
        type Error = ();
        fn current(
            &self,
            key: &ChannelId,
            _: UnixMillis,
        ) -> impl Future<Output = Result<Option<QiniuModelList>, ()>> + Send {
            let guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            ready(if guard.2 {
                Err(())
            } else {
                Ok(guard.0.get(&key.0).cloned())
            })
        }
        fn write(
            &self,
            key: ChannelId,
            val: QiniuModelList,
            _: UnixMillis,
        ) -> impl Future<Output = Result<(), ()>> + Send {
            let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.2 {
                return ready(Err(()));
            }
            guard.0.insert(key.0, val);
            guard.1 += 1;
            ready(Ok(()))
        }
    }

    struct MemCat(Mutex<Vec<CatalogEntry>>);
    impl CatalogSink for MemCat {
        type Error = ();
        fn apply(&self, entry: &CatalogEntry) -> impl Future<Output = Result<(), ()>> + Send {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(entry.clone());
            ready(Ok(()))
        }
    }

    type Calls = Vec<(AdapterId, String, String)>;
    type FetchResult = Result<String, String>;
    struct MockNet(Mutex<(FetchResult, FetchResult, Calls)>);
    impl FetchTransport for MockNet {
        fn fetch_models(
            &self,
            adapter: AdapterId,
            url: &str,
            key_ref: &KeyRef,
        ) -> impl Future<Output = Result<String, String>> + Send {
            let mut guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            guard.2.push((adapter, url.to_owned(), key_ref.0.clone()));
            ready(guard.0.clone())
        }
        fn fetch_official(&self, url: &str) -> impl Future<Output = Result<String, String>> + Send {
            assert_eq!(url, OPENAI_PRICING_URL);
            let guard = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            ready(guard.1.clone())
        }
    }

    struct TestClk(AtomicU64);
    impl Clock for TestClk {
        fn now(&self) -> UnixMillis {
            UnixMillis(self.0.load(Ordering::Relaxed))
        }
    }

    fn reg(id: &str, key_ref: &str, at: u64) -> ChannelRegistration {
        ChannelRegistration {
            id: ChannelId(id.to_owned()),
            kind: ChannelKind::Qiniu,
            account: Account("acct-1".to_owned()),
            key_ref: KeyRef(key_ref.to_owned()),
            updated_at: UnixMillis(at),
        }
    }

    fn done(promoted: usize, queued: usize, listed: usize) -> OnboardOutcome {
        OnboardOutcome::Completed {
            promoted,
            queued,
            listed,
        }
    }

    async fn open_pool() -> (sqlx::PgPool, ChannelRegistry, PostgresPriceVersions) {
        open_pool_with_max(4).await
    }

    async fn open_pool_with_max(
        max_connections: u32,
    ) -> (sqlx::PgPool, ChannelRegistry, PostgresPriceVersions) {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let schema = format!("s_onb_{}_{seq:x}", std::process::id());
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        admin.close().await;
        let pool = PgPoolOptions::new()
            .max_connections(max_connections)
            .after_connect(move |conn, _| {
                let target = schema.clone();
                Box::pin(async move {
                    sqlx::query(sqlx::AssertSqlSafe(format!("SET search_path TO {target}")))
                        .execute(&mut *conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .unwrap();
        let registry = ChannelRegistry::new(pool.clone());
        let prices = PostgresPriceVersions::new(pool.clone());
        registry.migrate().await.unwrap();
        prices.migrate().await.unwrap();
        (pool, registry, prices)
    }

    async fn count(pool: &sqlx::PgPool, table: &str) -> i64 {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
            .fetch_one(pool)
            .await
            .unwrap()
    }

    fn run_rt<F: Future<Output = ()>>(fut: F) {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(fut);
    }

    #[test]
    fn failures_do_not_write_and_redact_sensitive_details() {
        run_rt(async {
            let (pool, registry, prices) = open_pool().await;
            let models = MemModels(Mutex::new((BTreeMap::new(), 0, false)));
            let cat = MemCat(Mutex::new(vec![]));
            let net = MockNet(Mutex::new((
                Err("raw-auth-detail vault/qiniu-1".to_owned()),
                Ok(off_md("$1.25", "$10.00")),
                vec![],
            )));
            let failures = RecordingFailureSink::new();
            let alerts = WriteAlertSink::new(Vec::<u8>::new());
            let ob = Onboarder::new(&registry, &prices, &models, &cat, &net, &failures, &alerts);
            let rules = MappingRules::new([]).unwrap();
            let clk = TestClk(AtomicU64::new(100));
            let ch1 = reg("ch-qiniu-1", "vault/qiniu-1", 100);

            let bad = ob.register(&reg("ch-bad", "", 99), &rules, &clk).await;
            assert!(matches!(bad, Err(OnboardError::Registry(_))));
            assert_eq!(net.0.lock().unwrap().2, Calls::new());

            let out = ob.register(&ch1, &rules, &clk).await.unwrap();
            assert_eq!(out, OnboardOutcome::Failed);
            let want_call = (
                AdapterId::QiniuModelList,
                QINIU_MODELS_URL.to_owned(),
                "vault/qiniu-1".to_owned(),
            );
            assert_eq!(net.0.lock().unwrap().2, vec![want_call]);
            let got = failures.take();
            let fetch_r = FailureReason::Source(SourceError::Fetch(FETCH_ERR.to_owned()));
            let parse_r = FailureReason::Source(SourceError::Parse(PARSE_ERR.to_owned()));
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].source.as_str(), QINIU_MODEL_LIST_SOURCE_ID);
            assert_eq!((got[0].at, &got[0].reason), (UnixMillis(100), &fetch_r));
            let dbg = format!("{got:?}");
            assert!(!dbg.contains("raw-auth-detail") && !dbg.contains("vault/qiniu-1"));

            let retry = ob.trigger(&ch1, &rules, &clk).await.unwrap();
            assert_eq!(retry, OnboardOutcome::Failed);
            let _ = failures.take();
            let pend = prices.pending_confirmations().await.unwrap();
            assert_eq!(pend.len(), 1);
            assert_eq!(pend[0].reasons, vec!["fetch_failed"]);

            let ok_md = off_md("$1.25", "$10.00");
            let cases = [
                (
                    101_u64,
                    "{bad",
                    Ok(ok_md),
                    QINIU_MODEL_LIST_SOURCE_ID,
                    &parse_r,
                ),
                (
                    102,
                    QINIU_JSON,
                    Err("raw-auth-detail"),
                    OPENAI_SOURCE_ID,
                    &fetch_r,
                ),
                (
                    103,
                    QINIU_JSON,
                    Ok("bad-md".to_owned()),
                    OPENAI_SOURCE_ID,
                    &parse_r,
                ),
                (
                    104,
                    QINIU_JSON,
                    Ok(TIERED_MD.to_owned()),
                    OPENAI_SOURCE_ID,
                    &parse_r,
                ),
            ];
            for (ts, m_body, o_res, src, reason) in cases {
                clk.0.store(ts, Ordering::Relaxed);
                {
                    let mut guard = net.0.lock().unwrap();
                    guard.0 = Ok(m_body.to_owned());
                    guard.1 = o_res.map_err(str::to_owned);
                }
                let res = ob.trigger(&ch1, &rules, &clk).await.unwrap();
                assert_eq!(res, OnboardOutcome::Failed);
                let rec = failures.take();
                assert_eq!((rec[0].source.as_str(), &rec[0].reason), (src, reason));
            }
            assert_eq!(models.0.lock().unwrap().1, 0);
            assert_eq!(count(&pool, "official_price_versions").await, 0);
            assert_eq!(count(&pool, "selling_price_versions").await, 0);
            assert!(cat.0.lock().unwrap().is_empty());
            let log = String::from_utf8(alerts.into_inner()).unwrap();
            assert!(log.contains("fetch_failed"));
            assert!(!log.contains("raw-auth-detail") && !log.contains("vault/qiniu-1"));
        });
    }

    #[test]
    fn fetch_failed_pending_stays_one_row_after_the_clock_advances() {
        run_rt(async {
            let (pool, registry, prices) = open_pool().await;
            let models = MemModels(Mutex::new((BTreeMap::new(), 0, false)));
            let cat = MemCat(Mutex::new(vec![]));
            let net = MockNet(Mutex::new((
                Err("down".to_owned()),
                Ok(off_md("$1.25", "$10.00")),
                vec![],
            )));
            let failures = RecordingFailureSink::new();
            let alerts = WriteAlertSink::new(Vec::<u8>::new());
            let ob = Onboarder::new(&registry, &prices, &models, &cat, &net, &failures, &alerts);
            let rules = MappingRules::new([]).unwrap();
            let clk = TestClk(AtomicU64::new(100));
            let ch1 = reg("ch-qiniu-1", "vault/qiniu-1", 100);

            let first = ob.register(&ch1, &rules, &clk).await.unwrap();
            assert_eq!(first, OnboardOutcome::Failed);
            let pend = prices.pending_confirmations().await.unwrap();
            assert_eq!(pend.len(), 1);
            assert_eq!(pend[0].channel, ch1.id);
            assert_eq!(pend[0].model.0, CHANNEL_FETCH_MODEL);
            assert_eq!(pend[0].candidate_at, None);
            assert_eq!(pend[0].created_at, UnixMillis(100));
            assert_eq!(pend[0].reasons, vec!["fetch_failed"]);
            let kept = pend[0].id.clone();
            assert_eq!(kept, "onboard:fetch:10:ch-qiniu-1:*");

            let retry = ob.trigger(&ch1, &rules, &clk).await.unwrap();
            assert_eq!(retry, OnboardOutcome::Failed);
            assert_eq!(prices.pending_confirmations().await.unwrap().len(), 1);

            for ts in [2_000_u64, 3_000] {
                clk.0.store(ts, Ordering::Relaxed);
                let again = ob.trigger(&ch1, &rules, &clk).await.unwrap();
                assert_eq!(again, OnboardOutcome::Failed);
                let rows = prices.pending_confirmations().await.unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0].id, kept);
                assert_eq!(rows[0].created_at, UnixMillis(100));
            }

            let ch2 = reg("ch-qiniu-2", "vault/qiniu-2", 3_000);
            let other = ob.register(&ch2, &rules, &clk).await.unwrap();
            assert_eq!(other, OnboardOutcome::Failed);
            clk.0.store(4_000, Ordering::Relaxed);
            assert_eq!(
                ob.trigger(&ch1, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            assert_eq!(
                ob.trigger(&ch2, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            let rows = prices.pending_confirmations().await.unwrap();
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].id, kept);
            assert_eq!(rows[1].id, "onboard:fetch:10:ch-qiniu-2:*");
            assert_eq!(rows[1].channel, ch2.id);
            assert_eq!(rows[1].created_at, UnixMillis(3_000));
            assert_eq!(count(&pool, "official_price_versions").await, 0);
            assert_eq!(count(&pool, "selling_price_versions").await, 0);
            assert_eq!(failures.take().len(), 7);

            let log = String::from_utf8(alerts.into_inner()).unwrap();
            assert_eq!(log.lines().count(), 2);
            assert!(log.lines().all(|line| line.contains("fetch_failed")));
            assert_eq!(
                log.lines()
                    .filter(|line| line.contains("ch-qiniu-1"))
                    .count(),
                1
            );
            assert_eq!(
                log.lines()
                    .filter(|line| line.contains("ch-qiniu-2"))
                    .count(),
                1
            );
            assert!(!log.contains("vault/"));
        });
    }

    #[test]
    fn register_fetches_idempotently_and_queues_anomalies() {
        run_rt(async {
            let (pool, registry, prices) = open_pool().await;
            let models = MemModels(Mutex::new((BTreeMap::new(), 0, false)));
            let cat = MemCat(Mutex::new(vec![]));
            let net = MockNet(Mutex::new((
                Ok(QINIU_JSON.to_owned()),
                Ok(off_md("$1.25", "$10.00")),
                vec![],
            )));
            let failures = RecordingFailureSink::new();
            let alerts = WriteAlertSink::new(Vec::<u8>::new());
            let ob = Onboarder::new(&registry, &prices, &models, &cat, &net, &failures, &alerts);
            let ch1 = reg("ch-qiniu-1", "vault/qiniu-1", 1_000);
            let plat = PlatformId(OPENAI_PLATFORM_ID.to_owned());
            let rule = MappingRule::new(
                ch1.id.clone(),
                ChannelModelName::new("openai/gpt-5-nano").unwrap(),
                OfficialModel::new(plat.clone(), ModelId("gpt-5-nano".to_owned())),
            );
            let rules = MappingRules::new([rule]).unwrap();
            let clk = TestClk(AtomicU64::new(1_000));

            let first = ob.register(&ch1, &rules, &clk).await.unwrap();
            assert_eq!(first, done(3, 1, 1));
            assert_eq!(registry.get(&ch1.id).await.unwrap(), ch1);
            assert_eq!(models.0.lock().unwrap().0["ch-qiniu-1"].len(), 5);
            let gpt5 = ModelId("gpt-5".to_owned());
            let sv = prices
                .selling_at(&ch1.id, &gpt5, UnixMillis(1_000))
                .await
                .unwrap();
            let ov = prices
                .official_at(&plat, &gpt5, UnixMillis(1_000))
                .await
                .unwrap();
            assert_eq!((sv.selling, sv.cost), (ov.prices, ov.prices));
            assert_eq!(sv.discount.0.as_str(), NO_DISCOUNT_VERSION_ID);
            let nano = ModelId("gpt-5-nano".to_owned());
            assert!(prices
                .selling_at(&ch1.id, &nano, UnixMillis(1_000))
                .await
                .is_ok());
            assert_eq!(cat.0.lock().unwrap().len(), 1);
            assert_eq!(cat.0.lock().unwrap()[0].model.0, "gpt-5");

            assert_eq!(
                ob.register(&ch1, &rules, &clk).await.unwrap(),
                done(0, 0, 0)
            );
            clk.0.store(2_000, Ordering::Relaxed);
            assert_eq!(ob.trigger(&ch1, &rules, &clk).await.unwrap(), done(0, 0, 0));
            assert_eq!(count(&pool, "official_price_versions").await, 3);
            assert_eq!(count(&pool, "selling_candidate_versions").await, 3);
            assert_eq!(count(&pool, "selling_price_versions").await, 3);
            assert_eq!(count(&pool, "listing_records").await, 1);
            assert_eq!(models.0.lock().unwrap().1, 1);

            clk.0.store(3_000, Ordering::Relaxed);
            net.0.lock().unwrap().1 = Ok(off_md("$10.00", "$20.00"));
            assert_eq!(ob.trigger(&ch1, &rules, &clk).await.unwrap(), done(0, 1, 0));
            let kept = prices
                .selling_at(&ch1.id, &gpt5, UnixMillis(3_000))
                .await
                .unwrap();
            assert_eq!(kept.selling, ov.prices);
            clk.0.store(4_000, Ordering::Relaxed);
            assert_eq!(ob.trigger(&ch1, &rules, &clk).await.unwrap(), done(0, 0, 0));
            assert_eq!(count(&pool, "selling_candidate_versions").await, 4);

            clk.0.store(5_000, Ordering::Relaxed);
            models.0.lock().unwrap().2 = true;
            let ch2 = reg("ch-qiniu-2", "vault/qiniu-2", 5_000);
            let fail = ob.register(&ch2, &rules, &clk).await.unwrap();
            assert_eq!(fail, OnboardOutcome::Failed);
            assert_eq!(
                failures.take()[0].reason,
                FailureReason::Store(STORE_ERR.to_owned())
            );
            models.0.lock().unwrap().2 = false;
            clk.0.store(5_001, Ordering::Relaxed);
            assert_eq!(ob.trigger(&ch2, &rules, &clk).await.unwrap(), done(2, 2, 1));

            let log = String::from_utf8(alerts.into_inner()).unwrap();
            assert!(log.contains("mapping_failed") && log.contains("price_change:input"));
            assert!(!log.contains("vault/qiniu-1") && !log.contains("vault/qiniu-2"));
        });
    }

    async fn insert_fetch_id(pool: &sqlx::PgPool, id: &str, channel: &str) {
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "VALUES ($1, $2, '*', NULL, 100, 'fetch_failed')",
        ))
        .bind(id)
        .bind(channel)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn has_legacy_fetch(prices: &PostgresPriceVersions, channel: &str) -> bool {
        let ch = ChannelId(channel.to_owned());
        let model = ModelId(CHANNEL_FETCH_MODEL.to_owned());
        let prefix = super::legacy_channel_fetch_prefix(channel);
        prices
            .has_pending_without_candidate_numeric_suffix(
                &ch,
                &model,
                &[BlockReason::FetchFailed],
                &prefix,
            )
            .await
            .unwrap()
    }

    #[test]
    fn legacy_fetch_id_matches_only_timestamped_channel_keys() {
        assert_eq!(
            super::legacy_channel_fetch_prefix("ch-qiniu-1"),
            "onboard:fetch:10:ch-qiniu-1:*:"
        );
        assert_eq!(
            super::legacy_channel_fetch_prefix("a:b"),
            "onboard:fetch:3:a:b:*:"
        );
        assert_eq!(
            super::legacy_channel_fetch_prefix("渠"),
            "onboard:fetch:3:渠:*:"
        );
        run_rt(async {
            let (pool, _, prices) = open_pool().await;
            let no = [
                "onboard:fetch:10:ch-qiniu-1:*",
                "onboard:map:10:ch-qiniu-1:unknown-x",
                "onboard:cand:10:ch-qiniu-1:gpt-5:1000",
                "onboard:price:10:ch-qiniu-1:gpt-5:1000",
                "onboard:fetch:10:ch-qiniu-2:*:100",
                "onboard:fetch:9:ch-qiniu-1:*:100",
                "onboard:fetch:11:ch-qiniu-1:*:100",
                "onboard:fetch:10:ch-qiniu-1:*:",
                "onboard:fetch:10:ch-qiniu-1:*:100a",
                "onboard:fetch:10:ch-qiniu-1:*:a100",
                "onboard:fetch:10:ch-qiniu-1:gpt-5:100",
                "onboard:fetch:10:ch-qiniu-1:*:100:1",
                "onboard:fetch:10:ch-qiniu-1:*:+100",
                "fetch:10:ch-qiniu-1:*:100",
                "onboard:fetch:10ch-qiniu-1:*:100",
            ];
            for id in no {
                insert_fetch_id(&pool, id, "ch-qiniu-1").await;
            }
            assert!(!has_legacy_fetch(&prices, "ch-qiniu-1").await);
            insert_fetch_id(&pool, "onboard:fetch:10:ch-qiniu-1:*:100", "ch-qiniu-1").await;
            assert!(has_legacy_fetch(&prices, "ch-qiniu-1").await);

            insert_fetch_id(&pool, "onboard:fetch:10:ch-qiniu-0:*:0", "ch-qiniu-0").await;
            assert!(has_legacy_fetch(&prices, "ch-qiniu-0").await);

            insert_fetch_id(&pool, "onboard:fetch:1:a:b:*:7", "a:b").await;
            assert!(!has_legacy_fetch(&prices, "a:b").await);
            insert_fetch_id(&pool, "onboard:fetch:3:a:b:*:7", "a:b").await;
            assert!(has_legacy_fetch(&prices, "a:b").await);

            insert_fetch_id(&pool, "onboard:fetch:1:渠:*:7", "渠").await;
            assert!(!has_legacy_fetch(&prices, "渠").await);
            insert_fetch_id(&pool, "onboard:fetch:3:渠:*:7", "渠").await;
            assert!(has_legacy_fetch(&prices, "渠").await);
        });
    }

    #[test]
    fn legacy_timestamped_fetch_failed_does_not_duplicate_after_the_clock_advances() {
        run_rt(async {
            let (pool, registry, prices) = open_pool().await;
            for row in legacy_seed() {
                insert_pending(&pool, &row).await;
            }
            let before = prices.pending_confirmations().await.unwrap();
            assert_fetch_row(&before, LEGACY_ID, "ch-qiniu-1", 100);
            assert_eq!(null_fetch_ids(&before, "ch-qiniu-1"), [LEGACY_ID]);

            let models = MemModels(Mutex::new((BTreeMap::new(), 0, false)));
            let cat = MemCat(Mutex::new(vec![]));
            let net = MockNet(Mutex::new((
                Err("down".to_owned()),
                Ok(off_md("$1.25", "$10.00")),
                vec![],
            )));
            let failures = RecordingFailureSink::new();
            let alerts = WriteAlertSink::new(Vec::<u8>::new());
            let ob = Onboarder::new(&registry, &prices, &models, &cat, &net, &failures, &alerts);
            let rules = MappingRules::new([]).unwrap();
            let clk = TestClk(AtomicU64::new(2_000));
            let ch1 = reg("ch-qiniu-1", "vault/qiniu-1", 100);
            registry.upsert(&ch1).await.unwrap();
            assert_eq!(
                ob.trigger(&ch1, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            clk.0.store(3_000, Ordering::Relaxed);
            assert_eq!(
                ob.trigger(&ch1, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            assert_eq!(prices.pending_confirmations().await.unwrap(), before);

            let ch2 = reg("ch-qiniu-2", "vault/qiniu-2", 4_000);
            registry.upsert(&ch2).await.unwrap();
            clk.0.store(4_000, Ordering::Relaxed);
            assert_eq!(
                ob.trigger(&ch2, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            let mid = prices.pending_confirmations().await.unwrap();
            assert_eq!(added_ids(&before, &mid), vec![NEW_FETCH_ID.to_owned()]);
            assert_fetch_row(&mid, NEW_FETCH_ID, "ch-qiniu-2", 4_000);
            clk.0.store(5_000, Ordering::Relaxed);
            assert_eq!(
                ob.trigger(&ch1, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            assert_eq!(
                ob.trigger(&ch2, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            let final_rows = prices.pending_confirmations().await.unwrap();
            assert_eq!(final_rows, mid);
            assert_eq!(null_fetch_ids(&final_rows, "ch-qiniu-1"), [LEGACY_ID]);
            assert_eq!(
                null_fetch_ids(&final_rows, "ch-qiniu-2"),
                ["onboard:fetch:10:ch-qiniu-2:*:abc", NEW_FETCH_ID]
            );
            for tag in ["onboard:map:", "onboard:cand:", "onboard:price:"] {
                assert_eq!(count_prefix(&final_rows, tag), count_prefix(&before, tag));
            }
            assert_eq!(count(&pool, "official_price_versions").await, 0);
            assert_eq!(count(&pool, "selling_price_versions").await, 0);
            let log = String::from_utf8(alerts.into_inner()).unwrap();
            assert_eq!(log, NEW_FETCH_ALERT);
        });
    }

    const LEGACY_ID: &str = "onboard:fetch:10:ch-qiniu-1:*:100";
    const NEW_FETCH_ID: &str = "onboard:fetch:10:ch-qiniu-2:*";
    const NEW_FETCH_ALERT: &str = concat!(
        "event=\"price_confirmation_pending\" ",
        "id=\"onboard:fetch:10:ch-qiniu-2:*\" ",
        "channel=\"ch-qiniu-2\" model=\"*\" at=4000 ",
        "candidate_at=none reasons=\"fetch_failed\"\n",
    );

    fn assert_fetch_row(rows: &[PendingConfirmation], id: &str, channel: &str, at: u64) {
        let row = rows.iter().find(|row| row.id == id).unwrap();
        assert_eq!(row.channel.0, channel);
        assert_eq!(row.model.0, CHANNEL_FETCH_MODEL);
        assert_eq!(row.candidate_at, None);
        assert_eq!(row.created_at, UnixMillis(at));
        assert_eq!(row.reasons, vec!["fetch_failed"]);
    }

    fn null_fetch_ids<'a>(rows: &'a [PendingConfirmation], channel: &str) -> Vec<&'a str> {
        rows.iter()
            .filter(|row| {
                row.channel.0 == channel
                    && row.model.0 == CHANNEL_FETCH_MODEL
                    && row.candidate_at.is_none()
                    && row.reasons == vec!["fetch_failed"]
            })
            .map(|row| row.id.as_str())
            .collect()
    }

    struct Seed {
        id: &'static str,
        channel: &'static str,
        model: &'static str,
        candidate_at: Option<i64>,
        reasons: &'static str,
    }

    const fn legacy_seed() -> [Seed; 13] {
        [
            Seed {
                id: LEGACY_ID,
                channel: "ch-qiniu-1",
                model: "*",
                candidate_at: None,
                reasons: "fetch_failed",
            },
            Seed {
                id: "onboard:map:10:ch-qiniu-1:unknown-x",
                channel: "ch-qiniu-1",
                model: "unknown-x",
                candidate_at: None,
                reasons: "mapping_failed",
            },
            Seed {
                id: "onboard:cand:10:ch-qiniu-1:gpt-5:1000",
                channel: "ch-qiniu-1",
                model: "gpt-5",
                candidate_at: Some(1_000),
                reasons: "price_change:input",
            },
            Seed {
                id: "onboard:price:10:ch-qiniu-1:gpt-5-mini:1001",
                channel: "ch-qiniu-1",
                model: "gpt-5-mini",
                candidate_at: Some(1_001),
                reasons: "price_change:output",
            },
            Seed {
                id: "onboard:map:10:ch-qiniu-2:unknown-x",
                channel: "ch-qiniu-2",
                model: "unknown-x",
                candidate_at: None,
                reasons: "mapping_failed",
            },
            Seed {
                id: "onboard:cand:10:ch-qiniu-2:gpt-5:1000",
                channel: "ch-qiniu-2",
                model: "gpt-5",
                candidate_at: Some(1_000),
                reasons: "price_change:input",
            },
            Seed {
                id: "onboard:price:10:ch-qiniu-2:gpt-5-mini:1001",
                channel: "ch-qiniu-2",
                model: "gpt-5-mini",
                candidate_at: Some(1_001),
                reasons: "price_change:output",
            },
            Seed {
                id: "onboard:fetch:10:ch-qiniu-2:*:abc",
                channel: "ch-qiniu-2",
                model: "*",
                candidate_at: None,
                reasons: "fetch_failed",
            },
            Seed {
                id: "onboard:fetch:10:ch-qiniu-2:gpt-5:100",
                channel: "ch-qiniu-2",
                model: "gpt-5",
                candidate_at: None,
                reasons: "fetch_failed",
            },
            Seed {
                id: "onboard:fetch:10:ch-qiniu-2:*:100",
                channel: "ch-qiniu-2",
                model: "*",
                candidate_at: Some(100),
                reasons: "fetch_failed",
            },
            Seed {
                id: "onboard:fetch:10:ch-qiniu-2:*:200",
                channel: "ch-qiniu-2",
                model: "*",
                candidate_at: None,
                reasons: "mapping_failed",
            },
            Seed {
                id: "onboard:fetch:10:ch-qiniu-2:*:300",
                channel: "ch-other",
                model: "*",
                candidate_at: None,
                reasons: "fetch_failed",
            },
            Seed {
                id: "onboard:fetch:10:ch-qiniu-2:*:400",
                channel: "ch-qiniu-2",
                model: "*",
                candidate_at: None,
                reasons: "fetch_failed,mapping_failed",
            },
        ]
    }

    async fn insert_pending(pool: &sqlx::PgPool, row: &Seed) {
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "VALUES ($1, $2, $3, $4, 100, $5)",
        ))
        .bind(row.id)
        .bind(row.channel)
        .bind(row.model)
        .bind(row.candidate_at)
        .bind(row.reasons)
        .execute(pool)
        .await
        .unwrap();
    }

    fn added_ids(before: &[PendingConfirmation], after: &[PendingConfirmation]) -> Vec<String> {
        after
            .iter()
            .filter(|row| before.iter().all(|old| old.id != row.id))
            .map(|row| row.id.clone())
            .collect()
    }

    fn count_prefix(rows: &[PendingConfirmation], tag: &str) -> usize {
        rows.iter().filter(|row| row.id.starts_with(tag)).count()
    }

    async fn seed_unrelated_pending(pool: &sqlx::PgPool) {
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "SELECT 'onboard:price:10:ch-qiniu-1:gpt-' || g::text || ':' || (10000 + g)::text, ",
            "'ch-qiniu-1', 'gpt-' || g::text, 10000 + g, 10000 + g, 'price_change:input' ",
            "FROM generate_series(1, 1000) AS g",
        ))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "SELECT 'onboard:map:10:ch-qiniu-1:unknown-' || g::text, ",
            "'ch-qiniu-1', 'unknown-' || g::text, NULL, 20000 + g, 'mapping_failed' ",
            "FROM generate_series(1, 500) AS g",
        ))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "SELECT 'onboard:fetch:13:ch-noise-' || lpad(g::text, 4, '0') || ':*:100', ",
            "'ch-noise-' || lpad(g::text, 4, '0'), '*', NULL, 30000 + g, 'fetch_failed' ",
            "FROM generate_series(1, 500) AS g",
        ))
        .execute(pool)
        .await
        .unwrap();
    }

    async fn pending_scan_stats(pool: &sqlx::PgPool) -> (i64, i64) {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query("SELECT pg_stat_clear_snapshot()")
            .execute(pool)
            .await
            .unwrap();
        sqlx::query_as(concat!(
            "SELECT COALESCE(seq_scan, 0)::bigint, COALESCE(idx_scan, 0)::bigint ",
            "FROM pg_stat_user_tables ",
            "WHERE schemaname = current_schema() AND relname = 'pending_confirmations'",
        ))
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn count_id_prefix(pool: &sqlx::PgPool, prefix: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT COUNT(*) FROM pending_confirmations WHERE pg_catalog.starts_with(id, $1)",
        )
        .bind(prefix)
        .fetch_one(pool)
        .await
        .unwrap()
    }

    async fn count_id_exact(pool: &sqlx::PgPool, id: &str) -> i64 {
        sqlx::query_scalar("SELECT COUNT(*) FROM pending_confirmations WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[test]
    fn fetch_failed_legacy_compat_avoids_full_table_scan_and_preserves_other_types() {
        run_rt(async {
            let (pool, registry, prices) = open_pool_with_max(1).await;
            for row in legacy_seed() {
                insert_pending(&pool, &row).await;
            }
            seed_unrelated_pending(&pool).await;
            sqlx::query("ANALYZE pending_confirmations")
                .execute(&pool)
                .await
                .unwrap();

            let models = MemModels(Mutex::new((BTreeMap::new(), 0, false)));
            let cat = MemCat(Mutex::new(vec![]));
            let net = MockNet(Mutex::new((
                Err("down".to_owned()),
                Ok(off_md("$1.25", "$10.00")),
                vec![],
            )));
            let failures = RecordingFailureSink::new();
            let alerts = WriteAlertSink::new(Vec::<u8>::new());
            let ob = Onboarder::new(&registry, &prices, &models, &cat, &net, &failures, &alerts);
            let rules = MappingRules::new([]).unwrap();
            let clk = TestClk(AtomicU64::new(2_000));
            let ch1 = reg("ch-qiniu-1", "vault/qiniu-1", 100);
            let ch2 = reg("ch-qiniu-2", "vault/qiniu-2", 100);
            registry.upsert(&ch1).await.unwrap();
            registry.upsert(&ch2).await.unwrap();

            let (seq_before, idx_before) = pending_scan_stats(&pool).await;
            assert_eq!(
                ob.trigger(&ch1, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            clk.0.store(3_000, Ordering::Relaxed);
            assert_eq!(
                ob.trigger(&ch2, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            clk.0.store(4_000, Ordering::Relaxed);
            assert_eq!(
                ob.trigger(&ch2, &rules, &clk).await.unwrap(),
                OnboardOutcome::Failed
            );
            let (seq_after, idx_after) = pending_scan_stats(&pool).await;
            assert_eq!(seq_after, seq_before);
            assert!(
                idx_after >= idx_before + 3,
                "before={idx_before}, after={idx_after}"
            );

            assert_eq!(count(&pool, "pending_confirmations").await, 2_014);
            assert_eq!(count_id_prefix(&pool, "onboard:map:").await, 502);
            assert_eq!(count_id_prefix(&pool, "onboard:cand:").await, 2);
            assert_eq!(count_id_prefix(&pool, "onboard:price:").await, 1_002);
            assert_eq!(
                count_id_prefix(&pool, "onboard:fetch:10:ch-qiniu-1:").await,
                1
            );
            assert_eq!(count_id_exact(&pool, LEGACY_ID).await, 1);
            assert_eq!(count_id_exact(&pool, NEW_FETCH_ID).await, 1);
            let log = String::from_utf8(alerts.into_inner()).unwrap();
            assert_eq!(
                log,
                concat!(
                    "event=\"price_confirmation_pending\" ",
                    "id=\"onboard:fetch:10:ch-qiniu-2:*\" ",
                    "channel=\"ch-qiniu-2\" model=\"*\" at=3000 ",
                    "candidate_at=none reasons=\"fetch_failed\"\n",
                )
            );

            let (seq_before_full, _) = pending_scan_stats(&pool).await;
            assert_eq!(prices.pending_confirmations().await.unwrap().len(), 2_014);
            let (seq_after_full, _) = pending_scan_stats(&pool).await;
            assert!(
                seq_after_full > seq_before_full,
                "before={seq_before_full}, after={seq_after_full}"
            );
        });
    }
}
