use std::future::Future;
use std::num::NonZeroU64;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, OfficialPriceVersion,
    OfficialPriceVersionId, SellingPriceVersion, SellingPriceVersionId, TokenPrices, VersionOrigin,
};
use billing::ports::PriceVersions;
use kernel::model::{ChannelId, Currency, ModelId, Money, PlatformId, UnixMillis};
use pricing_guard::BlockReason;
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{Row, SqlSafeStr};

use crate::calc::{cost_prices, selling_prices};
use crate::listing::{CatalogEntry, ListingAction, ListingRecord};
use crate::{ProposeError, StoreError, MIGRATIONS_TABLE};

/// 渠道在该时刻没有任何折扣版本（模型范围与渠道范围都没有）时，候选售价 `discount` 字段写入的标识，表示进价按官网价（折扣 `1/1`）计算。
///
/// 它不对应 `discount_versions` 里的任何一行；`insert_discount` 与库级 CHECK `discount_versions_id_reserved_check` 拒绝把它用作真实折扣 ID；读取候选请用 [`decode_candidate_discount`]。
pub const NO_DISCOUNT_VERSION_ID: &str = "pricing:no-discount";

/// 候选售价 `discount` 字段的解读结果。
///
/// - `Version`：真实折扣版本，ID 对应 `discount_versions` 里的一行。
/// - `NoDiscount`：该渠道当时没有任何折扣版本，进价按官网价（折扣 `1/1`）。
#[allow(missing_docs, reason = "变体说明写在枚举文档里")]
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CandidateDiscount {
    Version(DiscountVersionId),
    NoDiscount,
}

/// 把候选售价的折扣 ID 解读为真实折扣或无折扣。只认 [`NO_DISCOUNT_VERSION_ID`]（精确相等）；`insert_discount` 与库级约束拒绝该 ID，所以它不会与真实折扣撞名。不校验 ID 是否存在。
#[must_use]
pub fn decode_candidate_discount(id: &DiscountVersionId) -> CandidateDiscount {
    if id.0 == NO_DISCOUNT_VERSION_ID {
        CandidateDiscount::NoDiscount
    } else {
        CandidateDiscount::Version(id.clone())
    }
}

pub(crate) const OFFICIAL_ID: &str = "official_price_versions_pkey";
pub(crate) const OFFICIAL_AT: &str = "official_price_versions_effective_key";
pub(crate) const DISCOUNT_ID: &str = "discount_versions_pkey";
pub(crate) const DISCOUNT_AT: &str = "discount_versions_effective_key";
pub(crate) const SELLING_ID: &str = "selling_price_versions_pkey";
pub(crate) const SELLING_AT: &str = "selling_price_versions_effective_key";
pub(crate) const CANDIDATE_ID: &str = "selling_candidate_versions_pkey";
pub(crate) const CANDIDATE_AT: &str = "selling_candidate_versions_effective_key";
pub(crate) const COEFFICIENT_ID: &str = "channel_sale_coefficient_versions_pkey";
pub(crate) const COEFFICIENT_AT: &str = "channel_sale_coefficient_versions_effective_key";
const PENDING_ID: &str = "pending_confirmations_pkey";
pub(crate) const PENDING_CANDIDATE: &str = "pending_confirmations_candidate_key";

const INSERT_OFFICIAL: &str = concat!(
    "INSERT INTO official_price_versions (id, platform, model, ",
    "input_currency, input_minor, cached_input_currency, cached_input_minor, ",
    "output_currency, output_minor, effective_at, origin) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
);
const SELECT_OFFICIAL: &str = concat!(
    "SELECT id, platform, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, origin FROM official_price_versions ",
    "WHERE platform = $1 AND model = $2 AND effective_at <= $3 ",
    "ORDER BY effective_at DESC LIMIT 1",
);
const INSERT_DISCOUNT: &str = concat!(
    "INSERT INTO discount_versions (id, channel, scope_kind, scope_model, ",
    "numerator, denominator, effective_at, origin) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
);
const SELECT_DISCOUNT: &str = concat!(
    "SELECT id, channel, scope_kind, scope_model, numerator, denominator, ",
    "effective_at, origin FROM discount_versions WHERE channel = $1 ",
    "AND scope_kind = $2 AND scope_model = $3 AND effective_at <= $4 ",
    "ORDER BY effective_at DESC LIMIT 1",
);
const INSERT_SELLING: &str = concat!(
    "INSERT INTO selling_price_versions (id, channel, model, input_currency, ",
    "input_minor, cached_input_currency, cached_input_minor, output_currency, ",
    "output_minor, effective_at, official, discount, cost_currency, ",
    "cost_input_minor, cost_cached_input_minor, cost_output_minor) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
);
const SELECT_SELLING: &str = concat!(
    "SELECT id, channel, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, official, discount, cost_currency, cost_input_minor, ",
    "cost_cached_input_minor, cost_output_minor FROM selling_price_versions ",
    "WHERE channel = $1 AND model = $2 AND effective_at <= $3 ",
    "ORDER BY effective_at DESC LIMIT 1",
);
const SELECT_SELLING_TABLE: &str = concat!(
    "SELECT DISTINCT ON (model COLLATE \"C\") id, channel, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, official, discount, cost_currency, cost_input_minor, ",
    "cost_cached_input_minor, cost_output_minor FROM selling_price_versions ",
    "WHERE channel = $1 AND effective_at <= $2 ",
    "ORDER BY model COLLATE \"C\", effective_at DESC",
);
const INSERT_CANDIDATE: &str = concat!(
    "INSERT INTO selling_candidate_versions (id, channel, model, input_currency, ",
    "input_minor, cached_input_currency, cached_input_minor, output_currency, ",
    "output_minor, effective_at, official, discount, cost_currency, ",
    "cost_input_minor, cost_cached_input_minor, cost_output_minor) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
);
const SELECT_CANDIDATE: &str = concat!(
    "SELECT id, channel, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, official, discount, cost_currency, cost_input_minor, ",
    "cost_cached_input_minor, cost_output_minor FROM selling_candidate_versions ",
    "WHERE channel = $1 AND model = $2 AND effective_at <= $3 ",
    "ORDER BY effective_at DESC LIMIT 1",
);
const INSERT_COEFFICIENT: &str = concat!(
    "INSERT INTO channel_sale_coefficient_versions (id, channel, ",
    "numerator, denominator, effective_at, origin) ",
    "VALUES ($1, $2, $3, $4, $5, $6)",
);
const SELECT_COEFFICIENT: &str = concat!(
    "SELECT id, channel, numerator, denominator, effective_at, origin ",
    "FROM channel_sale_coefficient_versions ",
    "WHERE channel = $1 AND effective_at <= $2 ",
    "ORDER BY effective_at DESC LIMIT 1",
);
const INSERT_PENDING: &str = concat!(
    "INSERT INTO pending_confirmations (id, channel, model, ",
    "candidate_at, created_at, reasons) ",
    "VALUES ($1, $2, $3, $4, $5, $6)",
);
const SELECT_PENDING: &str = concat!(
    "SELECT id, channel, model, candidate_at, created_at, reasons ",
    "FROM pending_confirmations ORDER BY created_at, id",
);
pub(crate) const SELECT_LATEST_PENDING_CANDIDATE: &str = concat!(
    "SELECT id, channel, model, candidate_at, created_at, reasons ",
    "FROM pending_confirmations ",
    "WHERE channel = $1 AND model = $2 ",
    "AND candidate_at IS NOT NULL AND candidate_at <= $3 ",
    "ORDER BY candidate_at DESC LIMIT 1",
);
const SELECT_PENDING_FOR_CHECK: &str = concat!(
    "SELECT id, channel, model, candidate_at, created_at, reasons ",
    "FROM pending_confirmations WHERE id = $1 OR ",
    "(channel = $2 AND model = $3 AND candidate_at = $4) ",
    "ORDER BY (id = $1) DESC, created_at, id LIMIT 1",
);
const SELECT_PENDING_BY_CANDIDATE: &str = concat!(
    "SELECT id, channel, model, candidate_at, created_at, reasons ",
    "FROM pending_confirmations ",
    "WHERE channel = $1 AND model = $2 AND candidate_at = $3",
);
pub(crate) const SELECT_PENDING_NUMERIC_ID_EXISTS: &str = concat!(
    "SELECT EXISTS (",
    "SELECT 1 FROM pending_confirmations ",
    "WHERE channel = $1 AND model = $2 AND candidate_at IS NULL ",
    "AND reasons = $3 ",
    "AND id COLLATE \"C\" >= $4 AND id COLLATE \"C\" < $5 ",
    "AND pg_catalog.substr(id, pg_catalog.length($6::pg_catalog.text) + 1) <> '' ",
    "AND pg_catalog.ltrim(",
    "pg_catalog.substr(id, pg_catalog.length($6::pg_catalog.text) + 1), ",
    "'0123456789'::pg_catalog.text",
    ") = ''",
    ")",
);
const INSERT_PENDING_AUTO_PROMOTION: &str = concat!(
    "INSERT INTO pending_auto_promotions (pending_id, channel, model, ",
    "candidate_at, selling_version_id, check_id, promoted_at) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7) ",
    "ON CONFLICT (channel, model, candidate_at) DO NOTHING",
);
const LOCK_CANDIDATE: &str = concat!(
    "SELECT pg_catalog.pg_advisory_xact_lock(",
    "pg_catalog.hashtextextended($1::pg_catalog.text, 0::pg_catalog.int8))",
);
const LOCK_LEGACY_CANDIDATE: &str = concat!(
    "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(",
    "pg_catalog.concat(pg_catalog.current_schema(), ':', $1::pg_catalog.text), ",
    "0::pg_catalog.int8))",
);
const CANDIDATE_LOCK_NAMESPACE: &str = "pricing.candidate";
const READ_COMMITTED: &str = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED";
const INSERT_LISTING: &str = concat!(
    "INSERT INTO listing_records (channel, model, action, reason, ",
    "max_output_tokens, acted_at) ",
    "VALUES ($1, $2, $3, $4, $5, $6)",
);
const SELECT_LISTING: &str = concat!(
    "SELECT channel, model, action, reason, max_output_tokens, acted_at ",
    "FROM listing_records WHERE channel = $1 ORDER BY id",
);
const SELECT_LATEST_LISTING: &str = concat!(
    "SELECT DISTINCT ON (model) channel, model, action, reason, ",
    "max_output_tokens, acted_at FROM listing_records ",
    "WHERE channel = $1 ORDER BY model, id DESC",
);

/// 渠道售价系数版本。
///
/// 售价 = 官网 token 单价 × 该渠道在对应时刻生效的售价系数；同一渠道按 `effective_at` 形成只插入的版本链。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SaleCoefficientVersion {
    /// 版本标识，全表唯一。
    pub id: String,
    /// 渠道。
    pub channel: ChannelId,
    /// 售价系数，整数比例 `numerator/denominator`。
    pub coefficient: DiscountRatio,
    /// 生效时刻。
    pub effective_at: UnixMillis,
    /// 版本来源（配置来源名称，不含密钥）。
    pub origin: VersionOrigin,
}

impl SaleCoefficientVersion {
    /// 构造一条渠道售价系数版本。
    #[must_use]
    pub const fn new(
        id: String,
        channel: ChannelId,
        coefficient: DiscountRatio,
        effective_at: UnixMillis,
        origin: VersionOrigin,
    ) -> Self {
        Self {
            id,
            channel,
            coefficient,
            effective_at,
            origin,
        }
    }
}

/// 待确认队列里的一条记录。`candidate_at` 是被拦截候选的生效时刻（可交给 [`PostgresPriceVersions::confirm_candidate`]）；抓取失败、映射失败或没有候选时为 `None`，没有候选可确认。`reasons` 是 pricing-guard 的稳定编码（`BlockReason::code`），顺序与判定一致。
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingConfirmation {
    /// 待确认记录标识，全表唯一。
    pub id: String,
    /// 渠道。
    pub channel: ChannelId,
    /// 模型。
    pub model: ModelId,
    /// 被拦截候选的生效时刻；抓取失败、映射失败或无候选时为 `None`。
    pub candidate_at: Option<UnixMillis>,
    /// 入队时刻。
    pub created_at: UnixMillis,
    /// 拦截原因的稳定编码列表，顺序与判定一致。
    pub reasons: Vec<String>,
}

/// 官网价的 Postgres 存储。
///
/// 只插入。`UPDATE`、`DELETE` 和 `TRUNCATE` 由数据库触发器拒绝。返回 `effective_at` 小于或等于查询时刻、且生效时间最晚的一条。可以补插更早的时间。查不到时不回退到其他平台或模型。`cached_input` 为 0 时照原样保存。不判断能否计价或上架，也不补价。币种保存 `Currency` 的全部变体。两个查询键都无效（空或含 `NUL`）时返回 `NoEffectiveVersion`。只有一个键为空、另一个有效时返回 `StoreError::Empty`。查询时刻大于 `i64::MAX`，或某个键含 `NUL` 且另一个有效时，也返回 `NoEffectiveVersion`，不访问数据库。
#[must_use]
#[derive(Clone)]
pub struct PostgresPriceVersions {
    pool: sqlx::PgPool,
}

impl PostgresPriceVersions {
    /// 使用已经连上的池。调用方接着执行 [`Self::migrate`]。
    pub const fn new(pool: sqlx::PgPool) -> Self {
        Self { pool }
    }

    /// 执行本 crate 的迁移。已经执行过的版本会再成功一次。记录写在 [`MIGRATIONS_TABLE`]。
    ///
    /// 首次部署或对已有 `discount_versions` 表的库执行迁移 0006（`discount_reserved_id`）前，须先确认 `SELECT id FROM discount_versions WHERE id = 'pricing:no-discount';` 返回空；若已有该行，迁移会因 CHECK 约束失败且不会自动删改存量行，应先停下由运维确认来源后再处置。
    ///
    /// 对已有 `pending_confirmations` 表的库执行迁移 0009（`pending_candidate_unique`）前，须先确认 `SELECT channel, model, candidate_at, count(*) FROM pending_confirmations WHERE candidate_at IS NOT NULL GROUP BY 1, 2, 3 HAVING count(*) > 1;` 返回空；若已有重复，迁移预检会报错中止且不会自动删改存量行，应先停下由人工决定如何处理后再迁移。
    ///
    /// 迁移 0011（`selling_cost`）给 `selling_price_versions` 和 `selling_candidate_versions` 加进价列，存量行按所记官网价版本 × 折扣版本（`pricing:no-discount` 按 `1/1`）向上取整回填；执行前须先确认 `SELECT id FROM selling_price_versions s WHERE NOT EXISTS (SELECT 1 FROM official_price_versions o WHERE o.id = s.official);`（候选表同理）返回空，并确认 `SELECT id FROM selling_price_versions s WHERE NOT EXISTS (SELECT 1 FROM discount_versions d WHERE d.id = s.discount) AND s.discount <> 'pricing:no-discount';`（候选表同理）也返回空，即所记官网价版本和折扣版本都还在（`pricing:no-discount` 不在 `discount_versions` 里，要排除）。任一缺失，回填后进价列仍为 `NULL`，迁移会在 `SET NOT NULL` 时以 `23502` 失败；迁移在事务里执行，失败整体回滚，存量行、列和触发器都不变，补齐缺失版本后可重新迁移。
    ///
    /// 迁移 0012（`pending_null_candidate_idx`）为 `pending_confirmations` 上 `candidate_at IS NULL` 的行建立非唯一部分索引 `(channel, model, reasons, id COLLATE "C")`，不改写存量行，无预检前提。
    ///
    /// # Errors
    ///
    /// 迁移失败时返回 [`StoreError::Migrate`]。
    pub async fn migrate(&self) -> Result<(), StoreError> {
        let mut migrator = Migrator::with_migrations(vec![
            migration(
                1,
                "official",
                include_str!("../migrations/0001_official.sql"),
            ),
            migration(
                2,
                "discount",
                include_str!("../migrations/0002_discount.sql"),
            ),
            migration(3, "selling", include_str!("../migrations/0003_selling.sql")),
            migration(
                4,
                "selling_candidates",
                include_str!("../migrations/0004_selling_candidates.sql"),
            ),
            migration(
                5,
                "channel_sale_coefficients",
                include_str!("../migrations/0005_channel_sale_coefficients.sql"),
            ),
            migration(
                6,
                "discount_reserved_id",
                include_str!("../migrations/0006_discount_reserved_id.sql"),
            ),
            migration(
                7,
                "pending_confirmations",
                include_str!("../migrations/0007_pending_confirmations.sql"),
            ),
            migration(
                8,
                "listing_records",
                include_str!("../migrations/0008_listing_records.sql"),
            ),
            migration(
                9,
                "pending_candidate_unique",
                include_str!("../migrations/0009_pending_candidate_unique.sql"),
            ),
            migration(
                10,
                "pending_auto_promotions",
                include_str!("../migrations/0010_pending_auto_promotions.sql"),
            ),
            migration(
                11,
                "selling_cost",
                include_str!("../migrations/0011_selling_cost.sql"),
            ),
            migration(
                12,
                "pending_null_candidate_idx",
                include_str!("../migrations/0012_pending_null_candidate_idx.sql"),
            ),
        ]);
        migrator.dangerous_set_table_name(MIGRATIONS_TABLE);
        migrator
            .run(&self.pool)
            .await
            .map_err(|error| StoreError::Migrate(Box::new(error)))
    }
}

#[cfg(test)]
impl PostgresPriceVersions {
    pub(crate) fn pool(&self) -> &sqlx::PgPool {
        &self.pool
    }
}

impl PostgresPriceVersions {
    /// 插入一条官网价版本。
    ///
    /// # Errors
    ///
    /// 同一平台、同一模型、同一 `effective_at` 返回 `PriceVersionError::Rejected`（`PriceVersionRejection::DuplicateEffectiveAt`）。版本 ID 重复、空字符串、`NUL`、币种不一致、纳单位或 `effective_at` 超出 `BIGINT`、数据库失败都返回 `PriceVersionError::Storage`，分别是 `StoreError::DuplicateId`、`Empty`、`Nul`、`MixedCurrency`、`MinorOutOfRange`、`ClockOutOfRange`、`Database`。
    pub async fn insert_official(
        &self,
        version: OfficialPriceVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        let bound = prepare_official(&version)?;
        sqlx::query(INSERT_OFFICIAL)
            .bind(version.id.0.as_str())
            .bind(version.platform.0.as_str())
            .bind(version.model.0.as_str())
            .bind(bound.prices.code)
            .bind(bound.prices.input)
            .bind(bound.prices.code)
            .bind(bound.prices.cached)
            .bind(bound.prices.code)
            .bind(bound.prices.output)
            .bind(bound.effective_at)
            .bind(version.origin.0.as_str())
            .execute(&self.pool)
            .await
            .map_err(|error| map_insert(error, OFFICIAL_ID, OFFICIAL_AT))?;
        Ok(())
    }

    /// 查询当时生效的官网价。
    ///
    /// # Errors
    ///
    /// 先校验查询键，再校验时刻。两个键都无效返回 `NoEffectiveVersion`。只有一个键为空、另一个有效时返回 `StoreError::Empty`，即使时刻大于 `i64::MAX` 也一样。只有一个键含 `NUL`、另一个有效时返回 `NoEffectiveVersion`。键都有效但没有当时的版本，或时刻大于 `i64::MAX`，也返回 `NoEffectiveVersion`，且不访问数据库。读到空文本、无法识别的币种或负数纳单位时返回 `StoreError::Corrupt`。数据库失败返回 `StoreError::Database`。
    pub async fn official_at(
        &self,
        platform: &PlatformId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<OfficialPriceVersion, PriceVersionError<StoreError>> {
        query_keys(&[&platform.0, &model.0])?;
        let row = sqlx::query(SELECT_OFFICIAL)
            .bind(platform.0.as_str())
            .bind(model.0.as_str())
            .bind(query_clock(at)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref()
            .map(read_official)
            .transpose()
            .map_err(PriceVersionError::Storage)?
            .ok_or_else(missing)
    }

    /// 插入一条渠道折扣版本。
    ///
    /// # Errors
    ///
    /// 先校验文本字段（含 `DiscountScope::Model` 的模型名）非空且不含 `NUL`，再拒绝保留标识 [`NO_DISCOUNT_VERSION_ID`]。同一渠道、同一 `DiscountScope`、同一 `effective_at` 返回 `PriceVersionError::Rejected`（`PriceVersionRejection::DuplicateEffectiveAt`）。版本 ID 重复、使用保留标识 [`NO_DISCOUNT_VERSION_ID`]、空字符串、`NUL`、分母为 0、整数或 `effective_at` 超出 `BIGINT`、数据库失败都返回 `PriceVersionError::Storage`，分别是 `StoreError::DuplicateId`、`StoreError::ReservedId`、`Empty`、`Nul`、`ZeroDenominator`、`MinorOutOfRange`、`ClockOutOfRange`、`Database`。
    pub async fn insert_discount(
        &self,
        version: DiscountVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        Self::insert_discount_on(&self.pool, &version).await
    }

    /// 在调用方的事务内同时保存渠道折扣及其授权来源记录。
    ///
    /// # Errors
    /// 与 [`Self::insert_discount`] 相同。外层提交失败时不能确认写入成功。
    pub async fn insert_discount_on<'e, E: sqlx::PgExecutor<'e>>(
        executor: E,
        version: &DiscountVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        let bound = prepare_discount(version)?;
        sqlx::query(INSERT_DISCOUNT)
            .bind(version.id.0.as_str())
            .bind(version.channel.0.as_str())
            .bind(bound.kind)
            .bind(bound.model)
            .bind(bound.numerator)
            .bind(bound.denominator)
            .bind(bound.effective_at)
            .bind(version.origin.0.as_str())
            .execute(executor)
            .await
            .map_err(|error| map_insert(error, DISCOUNT_ID, DISCOUNT_AT))?;
        Ok(())
    }

    /// 查询当时生效的渠道折扣。`Channel` 与 `Model` 互不回退。
    ///
    /// # Errors
    ///
    /// 先校验查询键，再校验时刻。`Channel` 只有渠道一个键：渠道为空返回 `StoreError::Empty`，渠道含 `NUL` 返回 `NoEffectiveVersion`。`Model` 有两个键：两个都无效返回 `NoEffectiveVersion`；只有渠道为空且模型有效返回 `StoreError::Empty`；只有一个键含 `NUL`、另一个有效返回 `NoEffectiveVersion`。键都有效但没有当时的版本，或时刻大于 `i64::MAX`，也返回 `NoEffectiveVersion`。读到空文本或不合规范围时返回 `StoreError::Corrupt`。数据库失败返回 `StoreError::Database`。
    pub async fn discount_at(
        &self,
        channel: &ChannelId,
        scope: &DiscountScope,
        at: UnixMillis,
    ) -> Result<DiscountVersion, PriceVersionError<StoreError>> {
        let (kind, model) = scope_parts(scope);
        match scope {
            DiscountScope::Channel => query_keys(&[&channel.0])?,
            DiscountScope::Model(name) => query_keys(&[&channel.0, &name.0])?,
        }
        let row = sqlx::query(SELECT_DISCOUNT)
            .bind(channel.0.as_str())
            .bind(kind)
            .bind(model)
            .bind(query_clock(at)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref()
            .map(read_discount)
            .transpose()
            .map_err(PriceVersionError::Storage)?
            .ok_or_else(missing)
    }

    /// 插入一条售价版本。官网价和折扣只存版本 ID，不要求那两张表里已有对应行。
    ///
    /// # Errors
    ///
    /// 同一渠道、同一模型、同一 `effective_at` 返回 `PriceVersionError::Rejected`（`PriceVersionRejection::DuplicateEffectiveAt`）。版本 ID 重复、空字符串、`NUL`、币种不一致、纳单位或 `effective_at` 超出 `BIGINT`、数据库失败都返回 `PriceVersionError::Storage`，分别是 `StoreError::DuplicateId`、`Empty`、`Nul`、`MixedCurrency`、`MinorOutOfRange`、`ClockOutOfRange`、`Database`。
    pub async fn insert_selling(
        &self,
        version: SellingPriceVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        insert_selling_on(&self.pool, &version).await
    }

    /// 查询当时生效的售价。
    ///
    /// # Errors
    ///
    /// 先校验查询键，再校验时刻。两个键都无效返回 `NoEffectiveVersion`。只有一个键为空、另一个有效时返回 `StoreError::Empty`，即使时刻大于 `i64::MAX` 也一样。只有一个键含 `NUL`、另一个有效时返回 `NoEffectiveVersion`。键都有效但没有当时的版本，或时刻大于 `i64::MAX`，也返回 `NoEffectiveVersion`，且不访问数据库。读到空文本时返回 `StoreError::Corrupt`。数据库失败返回 `StoreError::Database`。
    pub async fn selling_at(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<SellingPriceVersion, PriceVersionError<StoreError>> {
        query_keys(&[&channel.0, &model.0])?;
        let row = sqlx::query(SELECT_SELLING)
            .bind(channel.0.as_str())
            .bind(model.0.as_str())
            .bind(query_clock(at)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref()
            .map(read_selling)
            .transpose()
            .map_err(PriceVersionError::Storage)?
            .ok_or_else(missing)
    }

    /// 列出 `at` 时刻（含）该渠道每个模型当时生效的售价，每个模型取 `effective_at <= at` 中最晚的一条，
    /// 按模型名升序排列（SQL `COLLATE "C"` 按数据库服务端编码的字节排序；与 Rust `str::cmp`
    /// 的 UTF-8 字节序一致，以数据库编码为 UTF-8 为前提，本存储层按 UTF-8 使用），
    /// 与同一 `at` 的 [`Self::selling_at`] 对每个模型的结果一致；只读生效表，候选不出现；
    /// 该渠道没有任何生效价返回空列表。
    ///
    /// # Errors
    ///
    /// 先校验渠道键，再校验时刻。渠道为空返回 `StoreError::Empty`（即使时刻大于 `i64::MAX` 也一样）。渠道含 `NUL` 返回 `NoEffectiveVersion`。时刻大于 `i64::MAX` 也返回 `NoEffectiveVersion`，且不访问数据库。读到空文本返回 `StoreError::Corrupt`。数据库失败返回 `StoreError::Database`。
    pub async fn selling_table_at(
        &self,
        channel: &ChannelId,
        at: UnixMillis,
    ) -> Result<Vec<SellingPriceVersion>, PriceVersionError<StoreError>> {
        Self::selling_table_on(&self.pool, channel, at).await
    }

    /// 通过指定连接读取渠道生效售价，供目录原子发布使用。
    ///
    /// # Errors
    /// 与 [`Self::selling_table_at`] 相同。
    pub async fn selling_table_on<'e, E: sqlx::PgExecutor<'e>>(
        executor: E,
        channel: &ChannelId,
        at: UnixMillis,
    ) -> Result<Vec<SellingPriceVersion>, PriceVersionError<StoreError>> {
        query_keys(&[&channel.0])?;
        let rows = sqlx::query(SELECT_SELLING_TABLE)
            .bind(channel.0.as_str())
            .bind(query_clock(at)?)
            .fetch_all(executor)
            .await
            .map_err(storage)?;
        rows.iter()
            .map(read_selling)
            .collect::<Result<Vec<_>, _>>()
            .map_err(PriceVersionError::Storage)
    }

    /// 插入一条候选售价版本。候选表与正式售价表隔离，结算路径的 [`Self::selling_at`] 不读取候选表。
    ///
    /// # Errors
    ///
    /// 语义与 [`Self::insert_selling`] 对齐：同一渠道、同一模型、同一 `effective_at` 返回 `PriceVersionError::Rejected`（`PriceVersionRejection::DuplicateEffectiveAt`）；版本 ID 重复、空字符串、`NUL`、币种不一致、纳单位或 `effective_at` 超出 `BIGINT`、数据库失败返回 `PriceVersionError::Storage`。
    pub async fn insert_candidate(
        &self,
        version: SellingPriceVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        let bound = prepare_selling(&version)?;
        sqlx::query(INSERT_CANDIDATE)
            .bind(version.id.0.as_str())
            .bind(version.channel.0.as_str())
            .bind(version.model.0.as_str())
            .bind(bound.prices.code)
            .bind(bound.prices.input)
            .bind(bound.prices.code)
            .bind(bound.prices.cached)
            .bind(bound.prices.code)
            .bind(bound.prices.output)
            .bind(bound.effective_at)
            .bind(version.official.0.as_str())
            .bind(version.discount.0.as_str())
            .bind(bound.cost.code)
            .bind(bound.cost.input)
            .bind(bound.cost.cached)
            .bind(bound.cost.output)
            .execute(&self.pool)
            .await
            .map_err(|error| map_insert(error, CANDIDATE_ID, CANDIDATE_AT))?;
        Ok(())
    }

    /// 查询当时生效的候选售价版本。
    ///
    /// # Errors
    ///
    /// 语义与 [`Self::selling_at`] 对齐：无生效候选、两个键都无效、单键含 `NUL` 或时刻大于 `i64::MAX` 返回 `NoEffectiveVersion`；仅单键为空返回 `StoreError::Empty`；损坏数据返回 `StoreError::Corrupt`；数据库失败返回 `StoreError::Database`。
    pub async fn candidate_at(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<SellingPriceVersion, PriceVersionError<StoreError>> {
        query_keys(&[&channel.0, &model.0])?;
        let row = sqlx::query(SELECT_CANDIDATE)
            .bind(channel.0.as_str())
            .bind(model.0.as_str())
            .bind(query_clock(at)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref()
            .map(read_selling)
            .transpose()
            .map_err(PriceVersionError::Storage)?
            .ok_or_else(missing)
    }

    /// 插入一条渠道售价系数版本。只插入，不改旧行。
    ///
    /// # Errors
    ///
    /// 同一渠道、同一 `effective_at` 已有版本返回 `PriceVersionError::Rejected`（`PriceVersionRejection::DuplicateEffectiveAt`）；版本 ID 重复返回 `StoreError::DuplicateId`；`id`、`channel`、`origin` 为空或含 `NUL` 返回 `StoreError::Empty` / `StoreError::Nul`；`denominator` 为 0 返回 `StoreError::ZeroDenominator`；整数或 `effective_at` 超出 `BIGINT` 返回 `StoreError::MinorOutOfRange` / `StoreError::ClockOutOfRange`；数据库失败返回 `StoreError::Database`。
    pub async fn insert_sale_coefficient(
        &self,
        version: SaleCoefficientVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        let (numerator, denominator, effective_at) = prepare_coefficient(&version)?;
        sqlx::query(INSERT_COEFFICIENT)
            .bind(version.id.as_str())
            .bind(version.channel.0.as_str())
            .bind(numerator)
            .bind(denominator)
            .bind(effective_at)
            .bind(version.origin.0.as_str())
            .execute(&self.pool)
            .await
            .map_err(|error| map_insert(error, COEFFICIENT_ID, COEFFICIENT_AT))?;
        Ok(())
    }

    /// 查询 `channel` 在 `at` 时刻生效的渠道售价系数版本（`effective_at <= at` 中最晚的一条）。
    ///
    /// # Errors
    ///
    /// 先校验查询键，再校验时刻。渠道为空返回 `StoreError::Empty`；渠道含 `NUL`、没有当时生效版本或时刻大于 `i64::MAX` 返回 `PriceVersionRejection::NoEffectiveVersion`；读到空文本、非法比例或负时刻返回 `StoreError::Corrupt`；数据库失败返回 `StoreError::Database`。
    pub async fn sale_coefficient_at(
        &self,
        channel: &ChannelId,
        at: UnixMillis,
    ) -> Result<SaleCoefficientVersion, PriceVersionError<StoreError>> {
        query_keys(&[&channel.0])?;
        let row = sqlx::query(SELECT_COEFFICIENT)
            .bind(channel.0.as_str())
            .bind(query_clock(at)?)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref()
            .map(read_coefficient)
            .transpose()
            .map_err(PriceVersionError::Storage)?
            .ok_or_else(missing)
    }

    async fn resolve_discount(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<(DiscountRatio, DiscountVersionId), PriceVersionError<StoreError>> {
        let model_scope = DiscountScope::Model(model.clone());
        match self.discount_at(channel, &model_scope, at).await {
            Ok(version) => return Ok((version.ratio, version.id)),
            Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => {}
            Err(error) => return Err(error),
        }
        match self.discount_at(channel, &DiscountScope::Channel, at).await {
            Ok(version) => return Ok((version.ratio, version.id)),
            Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => {}
            Err(error) => return Err(error),
        }
        let ratio = DiscountRatio {
            numerator: 1,
            denominator: 1,
        };
        let id = DiscountVersionId(NO_DISCOUNT_VERSION_ID.to_owned());
        Ok((ratio, id))
    }

    /// 按 `at` 时刻的官网价、渠道售价系数与渠道折扣计算并写入一条候选售价版本。
    ///
    /// 售价 = 官网 token 单价 × 渠道售价系数；进价 = 官网单价 × 渠道折扣；任一类售价低于进价时拒绝且不写入。候选的 `cost` 写入进价，`selling` 写入售价。
    /// 系数取值顺序：先调用 [`Self::sale_coefficient_at`] 查该渠道在 `at` 时刻生效的系数版本；若无当时生效版本，则回退使用 `coefficient` 参数作为默认系数（例如七牛云传 `1/1`）。
    /// 折扣取值顺序：先查 `DiscountScope::Model(model)`，无当时生效版本再查 `DiscountScope::Channel`；两种范围均无生效折扣时按无折扣（`1/1`）计算进价，候选的 `discount` 字段写入 [`NO_DISCOUNT_VERSION_ID`]。
    /// 计算结果只写入 `selling_candidate_versions`，不写入 `selling_price_versions`，结算路径 [`Self::selling_at`] 不读取候选表；`official` 记录所用官网价版本 ID，`effective_at` 取 `at`。
    ///
    /// # Errors
    ///
    /// 查不到官网价、读取系数或折扣遇非 `NoEffectiveVersion` 的存储错误、写入冲突或存储层失败返回 [`ProposeError::Store`]；计算被拒绝（分母为 0、售价系数分子为 0、币种不一致、售价低于进价、售价为 0 或溢出）返回 [`ProposeError::Calc`]。失败时均不写入候选表。
    pub async fn propose_selling(
        &self,
        channel: &ChannelId,
        platform: &PlatformId,
        model: &ModelId,
        coefficient: DiscountRatio,
        at: UnixMillis,
        candidate_id: SellingPriceVersionId,
    ) -> Result<SellingPriceVersion, ProposeError> {
        let official = self
            .official_at(platform, model, at)
            .await
            .map_err(ProposeError::Store)?;
        let mut resolved = coefficient;
        match self.sale_coefficient_at(channel, at).await {
            Ok(version) => resolved = version.coefficient,
            Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => {}
            Err(error) => return Err(ProposeError::Store(error)),
        }
        let (discount_ratio, discount_id) = self
            .resolve_discount(channel, model, at)
            .await
            .map_err(ProposeError::Store)?;
        let selling = selling_prices(official.prices, resolved, discount_ratio)?;
        let cost = cost_prices(official.prices, discount_ratio)?;
        let candidate = SellingPriceVersion {
            id: candidate_id,
            channel: channel.clone(),
            model: model.clone(),
            cost,
            selling,
            effective_at: at,
            official: official.id,
            discount: discount_id,
        };
        self.insert_candidate(candidate.clone())
            .await
            .map_err(ProposeError::Store)?;
        Ok(candidate)
    }

    pub(crate) async fn insert_pending(
        &self,
        entry: &PendingConfirmation,
    ) -> Result<(), PriceVersionError<StoreError>> {
        insert_pending_on(&self.pool, entry).await
    }

    /// 列出待确认队列里的全部记录，按 `(created_at, id)` 升序排列。
    ///
    /// # Errors
    ///
    /// 读到空文本或无法还原的记录返回 [`StoreError::Corrupt`]，数据库失败返回 [`StoreError::Database`]。
    pub async fn pending_confirmations(
        &self,
    ) -> Result<Vec<PendingConfirmation>, PriceVersionError<StoreError>> {
        let rows = sqlx::query(SELECT_PENDING)
            .fetch_all(&self.pool)
            .await
            .map_err(storage)?;
        rows.iter()
            .map(read_pending)
            .collect::<Result<Vec<_>, _>>()
            .map_err(PriceVersionError::Storage)
    }

    /// 判断 `pending_confirmations` 中是否存在满足条件的无候选待确认记录：
    /// 渠道为 `channel`、模型为 `model`、`candidate_at` 为空、拦截原因列表与 `reasons` 精确一致（按 `BlockReason::code` 逗号拼接后全等），
    /// 且记录 `id` 以 `id_prefix` 开头并紧跟至少一位 ASCII 十进制数字（`0`-`9`）。
    ///
    /// 查询走部分索引 `pending_confirmations_null_candidate_idx`，按 `(channel, model, reasons)` 与 `id_prefix` 的数字区间定向检索，不扫描全表，也不命中 `candidate_at` 非空或其他渠道、模型、原因的记录。
    ///
    /// # Errors
    ///
    /// 先校验 `channel`、`model`、`id_prefix`（任一为空返回 [`StoreError::Empty`]，任一含 `NUL` 返回 [`StoreError::Nul`]），再校验 `reasons` 非空（为空返回 [`StoreError::Empty`]）；数据库失败返回 [`StoreError::Database`]。
    pub async fn has_pending_without_candidate_numeric_suffix(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        reasons: &[BlockReason],
        id_prefix: &str,
    ) -> Result<bool, PriceVersionError<StoreError>> {
        texts(&[&channel.0, &model.0, id_prefix]).map_err(PriceVersionError::Storage)?;
        if reasons.is_empty() {
            return Err(PriceVersionError::Storage(StoreError::Empty));
        }
        let joined = reasons
            .iter()
            .map(BlockReason::code)
            .collect::<Vec<_>>()
            .join(",");
        let lower = format!("{id_prefix}0");
        let upper = format!("{id_prefix}:");
        sqlx::query_scalar(SELECT_PENDING_NUMERIC_ID_EXISTS)
            .bind(channel.0.as_str())
            .bind(model.0.as_str())
            .bind(joined.as_str())
            .bind(lower.as_str())
            .bind(upper.as_str())
            .bind(id_prefix)
            .fetch_one(&self.pool)
            .await
            .map_err(storage)
    }

    #[cfg(test)]
    pub(crate) async fn pending_by_candidate(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        candidate_at: UnixMillis,
    ) -> Result<Option<PendingConfirmation>, PriceVersionError<StoreError>> {
        pending_by_candidate_on(&self.pool, channel, model, candidate_at).await
    }

    /// 查询指定渠道与模型下 `candidate_at` 非空且 `candidate_at <= at` 的最新一条待确认记录
    /// （按 `candidate_at` 降序取 1 条）；无匹配记录时返回 `Ok(None)`。
    ///
    /// 查询走部分唯一索引 `pending_confirmations_candidate_key`，按 `(channel, model, candidate_at)` 定向检索，不扫描全表，也不命中 `candidate_at` 为空或其他渠道、模型的记录。
    ///
    /// # Errors
    ///
    /// 先校验 `channel` 与 `model`（任一为空返回 [`StoreError::Empty`]，任一含 `NUL` 返回 [`StoreError::Nul`]），再校验 `at`（大于 `i64::MAX` 返回 [`StoreError::ClockOutOfRange`]）；读到空文本或无法还原的记录返回 [`StoreError::Corrupt`]；数据库失败返回 [`StoreError::Database`]。
    pub async fn latest_pending_candidate(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> Result<Option<PendingConfirmation>, PriceVersionError<StoreError>> {
        texts(&[&channel.0, &model.0]).map_err(PriceVersionError::Storage)?;
        let at = clock(at).map_err(PriceVersionError::Storage)?;
        let row = sqlx::query(SELECT_LATEST_PENDING_CANDIDATE)
            .bind(channel.0.as_str())
            .bind(model.0.as_str())
            .bind(at)
            .fetch_optional(&self.pool)
            .await
            .map_err(storage)?;
        row.as_ref()
            .map(read_pending)
            .transpose()
            .map_err(PriceVersionError::Storage)
    }

    pub(crate) async fn promote_selling_with_audit(
        &self,
        version: SellingPriceVersion,
        check_id: &str,
        promoted_at: UnixMillis,
    ) -> Result<SellingPriceVersion, PriceVersionError<StoreError>> {
        let mut tx = self.begin_read_committed().await?;
        let written = promote_locked(&mut tx, &version, check_id, promoted_at).await;
        finish(tx, written).await?;
        Ok(version)
    }

    pub(crate) async fn enqueue_candidate(
        &self,
        entry: &PendingConfirmation,
        candidate_at: UnixMillis,
    ) -> Result<CandidateEnqueue, PriceVersionError<StoreError>> {
        let mut tx = self.begin_read_committed().await?;
        let outcome = enqueue_locked(&mut tx, entry, candidate_at).await;
        finish(tx, outcome).await
    }

    async fn begin_read_committed(
        &self,
    ) -> Result<sqlx::Transaction<'static, sqlx::Postgres>, PriceVersionError<StoreError>> {
        let mut tx = self.pool.begin().await.map_err(storage)?;
        sqlx::query(READ_COMMITTED)
            .execute(&mut *tx)
            .await
            .map_err(storage)?;
        Ok(tx)
    }

    pub(crate) async fn pending_for_check(
        &self,
        id: &str,
        channel: &ChannelId,
        model: &ModelId,
        candidate_at: UnixMillis,
    ) -> Result<Option<PendingConfirmation>, PriceVersionError<StoreError>> {
        pending_for_check_on(&self.pool, id, channel, model, candidate_at).await
    }

    pub(crate) async fn insert_listing(
        &self,
        entry: &CatalogEntry,
        reason: &str,
    ) -> Result<(), StoreError> {
        texts(&[&entry.channel.0, &entry.model.0, reason])?;
        let max_output_tokens = fit_i64(entry.max_output_tokens.get())?;
        let acted_at = clock(entry.at)?;
        let action = match entry.action {
            ListingAction::Listed => "listed",
            ListingAction::Delisted => "delisted",
        };
        sqlx::query(INSERT_LISTING)
            .bind(entry.channel.0.as_str())
            .bind(entry.model.0.as_str())
            .bind(action)
            .bind(reason)
            .bind(max_output_tokens)
            .bind(acted_at)
            .execute(&self.pool)
            .await
            .map_err(database)?;
        Ok(())
    }

    /// 列出指定渠道的全部上下架记录，按写入顺序（`id` 升序）排列。
    ///
    /// # Errors
    ///
    /// 渠道为空返回 [`StoreError::Empty`]，含 `NUL` 返回 [`StoreError::Nul`]；读到非法动作、非正数上限、空文本或负时刻返回 [`StoreError::Corrupt`]；数据库失败返回 [`StoreError::Database`]。
    pub async fn listing_records(
        &self,
        channel: &ChannelId,
    ) -> Result<Vec<ListingRecord>, StoreError> {
        texts(&[&channel.0])?;
        let rows = sqlx::query(SELECT_LISTING)
            .bind(channel.0.as_str())
            .fetch_all(&self.pool)
            .await
            .map_err(database)?;
        rows.iter().map(read_listing).collect()
    }

    pub(crate) async fn latest_listing_records(
        &self,
        channel: &ChannelId,
    ) -> Result<Vec<ListingRecord>, StoreError> {
        texts(&[&channel.0])?;
        let rows = sqlx::query(SELECT_LATEST_LISTING)
            .bind(channel.0.as_str())
            .fetch_all(&self.pool)
            .await
            .map_err(database)?;
        rows.iter().map(read_listing).collect()
    }
}

impl PriceVersions for PostgresPriceVersions {
    type Error = StoreError;

    fn insert_official(
        &self,
        version: OfficialPriceVersion,
    ) -> impl Future<Output = Result<(), PriceVersionError<Self::Error>>> + Send {
        let store = self.clone();
        async move { store.insert_official(version).await }
    }

    fn official_at(
        &self,
        platform: &PlatformId,
        model: &ModelId,
        at: UnixMillis,
    ) -> impl Future<Output = Result<OfficialPriceVersion, PriceVersionError<Self::Error>>> + Send
    {
        let store = self.clone();
        let platform = platform.clone();
        let model = model.clone();
        async move { store.official_at(&platform, &model, at).await }
    }

    fn insert_discount(
        &self,
        version: DiscountVersion,
    ) -> impl Future<Output = Result<(), PriceVersionError<Self::Error>>> + Send {
        let store = self.clone();
        async move { store.insert_discount(version).await }
    }

    fn discount_at(
        &self,
        channel: &ChannelId,
        scope: &DiscountScope,
        at: UnixMillis,
    ) -> impl Future<Output = Result<DiscountVersion, PriceVersionError<Self::Error>>> + Send {
        let store = self.clone();
        let channel = channel.clone();
        let scope = scope.clone();
        async move { store.discount_at(&channel, &scope, at).await }
    }

    fn insert_selling(
        &self,
        version: SellingPriceVersion,
    ) -> impl Future<Output = Result<(), PriceVersionError<Self::Error>>> + Send {
        let store = self.clone();
        async move { store.insert_selling(version).await }
    }

    fn selling_at(
        &self,
        channel: &ChannelId,
        model: &ModelId,
        at: UnixMillis,
    ) -> impl Future<Output = Result<SellingPriceVersion, PriceVersionError<Self::Error>>> + Send
    {
        let store = self.clone();
        let channel = channel.clone();
        let model = model.clone();
        async move { store.selling_at(&channel, &model, at).await }
    }
}

struct BoundPrices {
    code: &'static str,
    input: i64,
    cached: i64,
    output: i64,
}
struct TimedPrices {
    prices: BoundPrices,
    effective_at: i64,
}
struct SellingRow {
    prices: BoundPrices,
    cost: BoundPrices,
    effective_at: i64,
}

fn migration(version: i64, description: &'static str, sql: &'static str) -> Migration {
    Migration::new(
        version,
        description.into(),
        MigrationType::Simple,
        sql.into_sql_str(),
        false,
    )
}

fn missing() -> PriceVersionError<StoreError> {
    PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)
}
fn storage(error: sqlx::Error) -> PriceVersionError<StoreError> {
    PriceVersionError::Storage(StoreError::Database(Box::new(error)))
}
fn database(error: sqlx::Error) -> StoreError {
    StoreError::Database(Box::new(error))
}

fn map_insert(
    error: sqlx::Error,
    id_constraint: &str,
    at_constraint: &str,
) -> PriceVersionError<StoreError> {
    if let sqlx::Error::Database(db) = &error {
        if db.code().as_deref() == Some("23505") {
            match db.constraint() {
                Some(name) if name == at_constraint => {
                    return PriceVersionError::Rejected(
                        PriceVersionRejection::DuplicateEffectiveAt,
                    );
                }
                Some(name) if name == id_constraint => {
                    return PriceVersionError::Storage(StoreError::DuplicateId);
                }
                Some(_) | None => {}
            }
        }
    }
    storage(error)
}

pub(crate) fn texts(values: &[&str]) -> Result<(), StoreError> {
    for value in values {
        if value.is_empty() {
            return Err(StoreError::Empty);
        }
        if value.contains('\0') {
            return Err(StoreError::Nul);
        }
    }
    Ok(())
}

fn query_text(value: &str) -> Result<&str, PriceVersionError<StoreError>> {
    if value.contains('\0') {
        Err(missing())
    } else if value.is_empty() {
        Err(PriceVersionError::Storage(StoreError::Empty))
    } else {
        Ok(value)
    }
}

fn query_keys(keys: &[&str]) -> Result<(), PriceVersionError<StoreError>> {
    if keys.len() > 1 && keys.iter().all(|key| key.is_empty() || key.contains('\0')) {
        return Err(missing());
    }
    for key in keys {
        query_text(key)?;
    }
    Ok(())
}

fn query_clock(at: UnixMillis) -> Result<i64, PriceVersionError<StoreError>> {
    i64::try_from(at.0).map_err(|_| missing())
}
fn fit_i64(value: u64) -> Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::MinorOutOfRange)
}
fn clock(at: UnixMillis) -> Result<i64, StoreError> {
    i64::try_from(at.0).map_err(|_| StoreError::ClockOutOfRange)
}

fn currency_code(currency: Currency) -> &'static str {
    match currency {
        Currency::Usd => "USD",
        Currency::Cny => "CNY",
    }
}

fn bind_prices(prices: TokenPrices) -> Result<BoundPrices, StoreError> {
    if prices.input.currency != prices.cached_input.currency
        || prices.cached_input.currency != prices.output.currency
    {
        return Err(StoreError::MixedCurrency);
    }
    Ok(BoundPrices {
        code: currency_code(prices.input.currency),
        input: fit_i64(prices.input.minor_units)?,
        cached: fit_i64(prices.cached_input.minor_units)?,
        output: fit_i64(prices.output.minor_units)?,
    })
}

fn prepare_official(
    version: &OfficialPriceVersion,
) -> Result<TimedPrices, PriceVersionError<StoreError>> {
    texts(&[
        &version.id.0,
        &version.platform.0,
        &version.model.0,
        &version.origin.0,
    ])
    .map_err(PriceVersionError::Storage)?;
    Ok(TimedPrices {
        prices: bind_prices(version.prices).map_err(PriceVersionError::Storage)?,
        effective_at: clock(version.effective_at).map_err(PriceVersionError::Storage)?,
    })
}

fn text_cell(row: &sqlx::postgres::PgRow, name: &str) -> Result<String, StoreError> {
    row.try_get(name).map_err(database)
}
fn i64_cell(row: &sqlx::postgres::PgRow, name: &str) -> Result<i64, StoreError> {
    row.try_get(name).map_err(database)
}
fn text_required(row: &sqlx::postgres::PgRow, name: &str) -> Result<String, StoreError> {
    let value = text_cell(row, name)?;
    if value.is_empty() {
        Err(StoreError::Corrupt)
    } else {
        Ok(value)
    }
}

fn read_currency(code: &str) -> Result<Currency, StoreError> {
    match code {
        "USD" => Ok(Currency::Usd),
        "CNY" => Ok(Currency::Cny),
        _ => Err(StoreError::Corrupt),
    }
}

fn read_units(minor: i64) -> Result<u64, StoreError> {
    u64::try_from(minor).map_err(|_| StoreError::Corrupt)
}

fn read_prices(row: &sqlx::postgres::PgRow) -> Result<TokenPrices, StoreError> {
    let codes = [
        text_cell(row, "input_currency")?,
        text_cell(row, "cached_input_currency")?,
        text_cell(row, "output_currency")?,
    ];
    let minors = [
        i64_cell(row, "input_minor")?,
        i64_cell(row, "cached_input_minor")?,
        i64_cell(row, "output_minor")?,
    ];
    let currencies = [
        read_currency(&codes[0])?,
        read_currency(&codes[1])?,
        read_currency(&codes[2])?,
    ];
    if currencies[0] != currencies[1] || currencies[1] != currencies[2] {
        return Err(StoreError::Corrupt);
    }
    Ok(TokenPrices {
        input: Money {
            currency: currencies[0],
            minor_units: read_units(minors[0])?,
        },
        cached_input: Money {
            currency: currencies[1],
            minor_units: read_units(minors[1])?,
        },
        output: Money {
            currency: currencies[2],
            minor_units: read_units(minors[2])?,
        },
    })
}

fn read_cost(row: &sqlx::postgres::PgRow) -> Result<TokenPrices, StoreError> {
    let currency = read_currency(&text_cell(row, "cost_currency")?)?;
    let money = |name: &str| -> Result<Money, StoreError> {
        Ok(Money {
            currency,
            minor_units: read_units(i64_cell(row, name)?)?,
        })
    };
    Ok(TokenPrices {
        input: money("cost_input_minor")?,
        cached_input: money("cost_cached_input_minor")?,
        output: money("cost_output_minor")?,
    })
}

fn read_clock(value: i64) -> Result<UnixMillis, StoreError> {
    u64::try_from(value)
        .map(UnixMillis)
        .map_err(|_| StoreError::Corrupt)
}

fn read_official(row: &sqlx::postgres::PgRow) -> Result<OfficialPriceVersion, StoreError> {
    Ok(OfficialPriceVersion {
        id: OfficialPriceVersionId(text_required(row, "id")?),
        platform: PlatformId(text_required(row, "platform")?),
        model: ModelId(text_required(row, "model")?),
        prices: read_prices(row)?,
        effective_at: read_clock(i64_cell(row, "effective_at")?)?,
        origin: VersionOrigin(text_required(row, "origin")?),
    })
}

struct BoundDiscount<'a> {
    kind: &'static str,
    model: &'a str,
    numerator: i64,
    denominator: i64,
    effective_at: i64,
}

fn bind_ratio(ratio: DiscountRatio) -> Result<(i64, i64), StoreError> {
    if ratio.denominator == 0 {
        return Err(StoreError::ZeroDenominator);
    }
    Ok((fit_i64(ratio.numerator)?, fit_i64(ratio.denominator)?))
}

fn scope_parts(scope: &DiscountScope) -> (&'static str, &str) {
    match scope {
        DiscountScope::Channel => ("channel", ""),
        DiscountScope::Model(model) => ("model", model.0.as_str()),
    }
}

fn prepare_discount(
    version: &DiscountVersion,
) -> Result<BoundDiscount<'_>, PriceVersionError<StoreError>> {
    texts(&[&version.id.0, &version.channel.0, &version.origin.0])
        .map_err(PriceVersionError::Storage)?;
    let (kind, model) = scope_parts(&version.scope);
    if let DiscountScope::Model(name) = &version.scope {
        texts(&[&name.0]).map_err(PriceVersionError::Storage)?;
    }
    if version.id.0 == NO_DISCOUNT_VERSION_ID {
        return Err(PriceVersionError::Storage(StoreError::ReservedId));
    }
    let (numerator, denominator) = bind_ratio(version.ratio).map_err(PriceVersionError::Storage)?;
    Ok(BoundDiscount {
        kind,
        model,
        numerator,
        denominator,
        effective_at: clock(version.effective_at).map_err(PriceVersionError::Storage)?,
    })
}

fn read_scope(kind: &str, model: &str) -> Result<DiscountScope, StoreError> {
    match (kind, model) {
        ("channel", "") => Ok(DiscountScope::Channel),
        ("model", name) if !name.is_empty() => Ok(DiscountScope::Model(ModelId(name.to_owned()))),
        _ => Err(StoreError::Corrupt),
    }
}

fn read_ratio(numerator: i64, denominator: i64) -> Result<DiscountRatio, StoreError> {
    if denominator <= 0 || numerator < 0 {
        return Err(StoreError::Corrupt);
    }
    Ok(DiscountRatio {
        numerator: read_units(numerator)?,
        denominator: read_units(denominator)?,
    })
}

fn read_discount(row: &sqlx::postgres::PgRow) -> Result<DiscountVersion, StoreError> {
    let kind = text_cell(row, "scope_kind")?;
    let model = text_cell(row, "scope_model")?;
    Ok(DiscountVersion {
        id: DiscountVersionId(text_required(row, "id")?),
        channel: ChannelId(text_required(row, "channel")?),
        scope: read_scope(&kind, &model)?,
        ratio: read_ratio(i64_cell(row, "numerator")?, i64_cell(row, "denominator")?)?,
        effective_at: read_clock(i64_cell(row, "effective_at")?)?,
        origin: VersionOrigin(text_required(row, "origin")?),
    })
}

fn prepare_selling(
    version: &SellingPriceVersion,
) -> Result<SellingRow, PriceVersionError<StoreError>> {
    texts(&[
        &version.id.0,
        &version.channel.0,
        &version.model.0,
        &version.official.0,
        &version.discount.0,
    ])
    .map_err(PriceVersionError::Storage)?;
    Ok(SellingRow {
        prices: bind_prices(version.selling).map_err(PriceVersionError::Storage)?,
        cost: bind_prices(version.cost).map_err(PriceVersionError::Storage)?,
        effective_at: clock(version.effective_at).map_err(PriceVersionError::Storage)?,
    })
}

fn read_selling(row: &sqlx::postgres::PgRow) -> Result<SellingPriceVersion, StoreError> {
    Ok(SellingPriceVersion {
        id: SellingPriceVersionId(text_required(row, "id")?),
        channel: ChannelId(text_required(row, "channel")?),
        model: ModelId(text_required(row, "model")?),
        cost: read_cost(row)?,
        selling: read_prices(row)?,
        effective_at: read_clock(i64_cell(row, "effective_at")?)?,
        official: OfficialPriceVersionId(text_required(row, "official")?),
        discount: DiscountVersionId(text_required(row, "discount")?),
    })
}

fn prepare_coefficient(
    version: &SaleCoefficientVersion,
) -> Result<(i64, i64, i64), PriceVersionError<StoreError>> {
    texts(&[&version.id, &version.channel.0, &version.origin.0])
        .map_err(PriceVersionError::Storage)?;
    let (numerator, denominator) =
        bind_ratio(version.coefficient).map_err(PriceVersionError::Storage)?;
    let effective_at = clock(version.effective_at).map_err(PriceVersionError::Storage)?;
    Ok((numerator, denominator, effective_at))
}

fn read_coefficient(row: &sqlx::postgres::PgRow) -> Result<SaleCoefficientVersion, StoreError> {
    Ok(SaleCoefficientVersion {
        id: text_required(row, "id")?,
        channel: ChannelId(text_required(row, "channel")?),
        coefficient: read_ratio(i64_cell(row, "numerator")?, i64_cell(row, "denominator")?)?,
        effective_at: read_clock(i64_cell(row, "effective_at")?)?,
        origin: VersionOrigin(text_required(row, "origin")?),
    })
}

fn read_pending(row: &sqlx::postgres::PgRow) -> Result<PendingConfirmation, StoreError> {
    let candidate_at = row
        .try_get::<Option<i64>, _>("candidate_at")
        .map_err(database)?
        .map(read_clock)
        .transpose()?;
    let reasons = text_required(row, "reasons")?
        .split(',')
        .map(str::to_owned)
        .collect();
    Ok(PendingConfirmation {
        id: text_required(row, "id")?,
        channel: ChannelId(text_required(row, "channel")?),
        model: ModelId(text_required(row, "model")?),
        candidate_at,
        created_at: read_clock(i64_cell(row, "created_at")?)?,
        reasons,
    })
}

pub(crate) async fn insert_selling_on<'e, E>(
    executor: E,
    version: &SellingPriceVersion,
) -> Result<(), PriceVersionError<StoreError>>
where
    E: sqlx::PgExecutor<'e>,
{
    let bound = prepare_selling(version)?;
    sqlx::query(INSERT_SELLING)
        .bind(version.id.0.as_str())
        .bind(version.channel.0.as_str())
        .bind(version.model.0.as_str())
        .bind(bound.prices.code)
        .bind(bound.prices.input)
        .bind(bound.prices.code)
        .bind(bound.prices.cached)
        .bind(bound.prices.code)
        .bind(bound.prices.output)
        .bind(bound.effective_at)
        .bind(version.official.0.as_str())
        .bind(version.discount.0.as_str())
        .bind(bound.cost.code)
        .bind(bound.cost.input)
        .bind(bound.cost.cached)
        .bind(bound.cost.output)
        .execute(executor)
        .await
        .map_err(|error| map_insert(error, SELLING_ID, SELLING_AT))?;
    Ok(())
}

pub(crate) enum CandidateEnqueue {
    Inserted,
    Existing(PendingConfirmation),
    Promoted(SellingPriceVersion),
}

pub(crate) fn legacy_candidate_lock_key(channel: &ChannelId, model: &ModelId, at: i64) -> String {
    format!(
        "{}:{}:{}:{}:{at}",
        channel.0.len(),
        channel.0,
        model.0.len(),
        model.0
    )
}

pub(crate) fn candidate_lock_key(channel: &ChannelId, model: &ModelId, at: i64) -> String {
    format!(
        "{CANDIDATE_LOCK_NAMESPACE}:{}",
        legacy_candidate_lock_key(channel, model, at)
    )
}

pub(crate) async fn lock_candidate(
    conn: &mut sqlx::PgConnection,
    channel: &ChannelId,
    model: &ModelId,
    at: UnixMillis,
) -> Result<(), PriceVersionError<StoreError>> {
    texts(&[&channel.0, &model.0]).map_err(PriceVersionError::Storage)?;
    let at = clock(at).map_err(PriceVersionError::Storage)?;
    sqlx::query(LOCK_LEGACY_CANDIDATE)
        .bind(legacy_candidate_lock_key(channel, model, at))
        .execute(&mut *conn)
        .await
        .map_err(storage)?;
    sqlx::query(LOCK_CANDIDATE)
        .bind(candidate_lock_key(channel, model, at))
        .execute(conn)
        .await
        .map_err(storage)?;
    Ok(())
}

async fn finish<T>(
    tx: sqlx::Transaction<'_, sqlx::Postgres>,
    result: Result<T, PriceVersionError<StoreError>>,
) -> Result<T, PriceVersionError<StoreError>> {
    match result {
        Ok(value) => {
            tx.commit().await.map_err(storage)?;
            Ok(value)
        }
        Err(error) => {
            tx.rollback().await.ok();
            Err(error)
        }
    }
}

async fn promote_locked(
    conn: &mut sqlx::PgConnection,
    version: &SellingPriceVersion,
    check_id: &str,
    promoted_at: UnixMillis,
) -> Result<(), PriceVersionError<StoreError>> {
    lock_candidate(
        &mut *conn,
        &version.channel,
        &version.model,
        version.effective_at,
    )
    .await?;
    let pending = pending_by_candidate_on(
        &mut *conn,
        &version.channel,
        &version.model,
        version.effective_at,
    )
    .await?;
    insert_selling_on(&mut *conn, version).await?;
    if let Some(entry) = pending {
        record_auto_promotion(&mut *conn, &entry.id, version, check_id, promoted_at).await?;
    }
    Ok(())
}

async fn enqueue_locked(
    conn: &mut sqlx::PgConnection,
    entry: &PendingConfirmation,
    candidate_at: UnixMillis,
) -> Result<CandidateEnqueue, PriceVersionError<StoreError>> {
    lock_candidate(&mut *conn, &entry.channel, &entry.model, candidate_at).await?;
    let existing = pending_for_check_on(
        &mut *conn,
        &entry.id,
        &entry.channel,
        &entry.model,
        candidate_at,
    )
    .await?;
    if let Some(found) = existing {
        if found.id == entry.id {
            return Err(PriceVersionError::Storage(StoreError::DuplicateId));
        }
        return Ok(CandidateEnqueue::Existing(found));
    }
    if let Some(live) =
        promoted_candidate_on(&mut *conn, &entry.channel, &entry.model, candidate_at).await?
    {
        return Ok(CandidateEnqueue::Promoted(live));
    }
    insert_pending_on(&mut *conn, entry).await?;
    Ok(CandidateEnqueue::Inserted)
}

async fn fetch_version_on(
    conn: &mut sqlx::PgConnection,
    sql: &'static str,
    channel: &ChannelId,
    model: &ModelId,
    at: i64,
) -> Result<Option<SellingPriceVersion>, PriceVersionError<StoreError>> {
    let row = sqlx::query(sql)
        .bind(channel.0.as_str())
        .bind(model.0.as_str())
        .bind(at)
        .fetch_optional(conn)
        .await
        .map_err(storage)?;
    row.as_ref()
        .map(read_selling)
        .transpose()
        .map_err(PriceVersionError::Storage)
}

async fn promoted_candidate_on(
    conn: &mut sqlx::PgConnection,
    channel: &ChannelId,
    model: &ModelId,
    at: UnixMillis,
) -> Result<Option<SellingPriceVersion>, PriceVersionError<StoreError>> {
    let at = clock(at).map_err(PriceVersionError::Storage)?;
    let live = fetch_version_on(&mut *conn, SELECT_SELLING, channel, model, at).await?;
    let candidate = fetch_version_on(&mut *conn, SELECT_CANDIDATE, channel, model, at).await?;
    Ok(live.filter(|row| candidate.as_ref() == Some(row)))
}

async fn insert_pending_on<'e, E>(
    executor: E,
    entry: &PendingConfirmation,
) -> Result<(), PriceVersionError<StoreError>>
where
    E: sqlx::PgExecutor<'e>,
{
    texts(&[&entry.id, &entry.channel.0, &entry.model.0]).map_err(PriceVersionError::Storage)?;
    let candidate_at = entry
        .candidate_at
        .map(clock)
        .transpose()
        .map_err(PriceVersionError::Storage)?;
    let created_at = clock(entry.created_at).map_err(PriceVersionError::Storage)?;
    let reasons = entry.reasons.join(",");
    sqlx::query(INSERT_PENDING)
        .bind(entry.id.as_str())
        .bind(entry.channel.0.as_str())
        .bind(entry.model.0.as_str())
        .bind(candidate_at)
        .bind(created_at)
        .bind(reasons.as_str())
        .execute(executor)
        .await
        .map_err(|error| map_insert(error, PENDING_ID, PENDING_CANDIDATE))?;
    Ok(())
}

async fn pending_for_check_on<'e, E>(
    executor: E,
    id: &str,
    channel: &ChannelId,
    model: &ModelId,
    candidate_at: UnixMillis,
) -> Result<Option<PendingConfirmation>, PriceVersionError<StoreError>>
where
    E: sqlx::PgExecutor<'e>,
{
    texts(&[id, &channel.0, &model.0]).map_err(PriceVersionError::Storage)?;
    let candidate_at = clock(candidate_at).map_err(PriceVersionError::Storage)?;
    let row = sqlx::query(SELECT_PENDING_FOR_CHECK)
        .bind(id)
        .bind(channel.0.as_str())
        .bind(model.0.as_str())
        .bind(candidate_at)
        .fetch_optional(executor)
        .await
        .map_err(storage)?;
    row.as_ref()
        .map(read_pending)
        .transpose()
        .map_err(PriceVersionError::Storage)
}

async fn pending_by_candidate_on<'e, E>(
    executor: E,
    channel: &ChannelId,
    model: &ModelId,
    candidate_at: UnixMillis,
) -> Result<Option<PendingConfirmation>, PriceVersionError<StoreError>>
where
    E: sqlx::PgExecutor<'e>,
{
    texts(&[&channel.0, &model.0]).map_err(PriceVersionError::Storage)?;
    let candidate_at = clock(candidate_at).map_err(PriceVersionError::Storage)?;
    let row = sqlx::query(SELECT_PENDING_BY_CANDIDATE)
        .bind(channel.0.as_str())
        .bind(model.0.as_str())
        .bind(candidate_at)
        .fetch_optional(executor)
        .await
        .map_err(storage)?;
    row.as_ref()
        .map(read_pending)
        .transpose()
        .map_err(PriceVersionError::Storage)
}

pub(crate) async fn record_auto_promotion<'e, E>(
    executor: E,
    pending_id: &str,
    version: &SellingPriceVersion,
    check_id: &str,
    promoted_at: UnixMillis,
) -> Result<(), PriceVersionError<StoreError>>
where
    E: sqlx::PgExecutor<'e>,
{
    texts(&[
        pending_id,
        &version.channel.0,
        &version.model.0,
        &version.id.0,
        check_id,
    ])
    .map_err(PriceVersionError::Storage)?;
    let candidate_at = clock(version.effective_at).map_err(PriceVersionError::Storage)?;
    let promoted_at = clock(promoted_at).map_err(PriceVersionError::Storage)?;
    sqlx::query(INSERT_PENDING_AUTO_PROMOTION)
        .bind(pending_id)
        .bind(version.channel.0.as_str())
        .bind(version.model.0.as_str())
        .bind(candidate_at)
        .bind(version.id.0.as_str())
        .bind(check_id)
        .bind(promoted_at)
        .execute(executor)
        .await
        .map_err(storage)?;
    Ok(())
}

fn read_listing(row: &sqlx::postgres::PgRow) -> Result<ListingRecord, StoreError> {
    let action = match text_required(row, "action")?.as_str() {
        "listed" => ListingAction::Listed,
        "delisted" => ListingAction::Delisted,
        _ => return Err(StoreError::Corrupt),
    };
    let raw_limit = read_units(i64_cell(row, "max_output_tokens")?)?;
    let max_output_tokens = NonZeroU64::new(raw_limit).ok_or(StoreError::Corrupt)?;
    Ok(ListingRecord {
        entry: CatalogEntry {
            channel: ChannelId(text_required(row, "channel")?),
            model: ModelId(text_required(row, "model")?),
            action,
            max_output_tokens,
            at: read_clock(i64_cell(row, "acted_at")?)?,
        },
        reason: text_required(row, "reason")?,
    })
}

#[cfg(test)]
mod tests {
    use super::{read_scope, StoreError};

    #[test]
    fn read_scope_rejects_empty_model_name() {
        assert!(matches!(read_scope("model", ""), Err(StoreError::Corrupt)));
    }
}
