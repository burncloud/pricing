use std::future::Future;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, OfficialPriceVersion,
    OfficialPriceVersionId, SellingPriceVersion, SellingPriceVersionId, TokenPrices, VersionOrigin,
};
use billing::ports::PriceVersions;
use kernel::model::{ChannelId, Currency, ModelId, Money, PlatformId, UnixMillis};
use sqlx::migrate::{Migration, MigrationType, Migrator};
use sqlx::{Row, SqlSafeStr};

use crate::calc::selling_prices;
use crate::{ProposeError, StoreError, MIGRATIONS_TABLE};

pub(crate) const OFFICIAL_ID: &str = "official_price_versions_pkey";
pub(crate) const OFFICIAL_AT: &str = "official_price_versions_effective_key";
pub(crate) const DISCOUNT_ID: &str = "discount_versions_pkey";
pub(crate) const DISCOUNT_AT: &str = "discount_versions_effective_key";
pub(crate) const SELLING_ID: &str = "selling_price_versions_pkey";
pub(crate) const SELLING_AT: &str = "selling_price_versions_effective_key";
pub(crate) const CANDIDATE_ID: &str = "selling_candidate_versions_pkey";
pub(crate) const CANDIDATE_AT: &str = "selling_candidate_versions_effective_key";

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
    "output_minor, effective_at, official, discount) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
);
const SELECT_SELLING: &str = concat!(
    "SELECT id, channel, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, official, discount FROM selling_price_versions ",
    "WHERE channel = $1 AND model = $2 AND effective_at <= $3 ",
    "ORDER BY effective_at DESC LIMIT 1",
);
const INSERT_CANDIDATE: &str = concat!(
    "INSERT INTO selling_candidate_versions (id, channel, model, input_currency, ",
    "input_minor, cached_input_currency, cached_input_minor, output_currency, ",
    "output_minor, effective_at, official, discount) ",
    "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
);
const SELECT_CANDIDATE: &str = concat!(
    "SELECT id, channel, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, official, discount FROM selling_candidate_versions ",
    "WHERE channel = $1 AND model = $2 AND effective_at <= $3 ",
    "ORDER BY effective_at DESC LIMIT 1",
);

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
    /// 同一渠道、同一 `DiscountScope`、同一 `effective_at` 返回 `PriceVersionError::Rejected`（`PriceVersionRejection::DuplicateEffectiveAt`）。版本 ID 重复、空字符串、`NUL`、分母为 0、整数或 `effective_at` 超出 `BIGINT`、数据库失败都返回 `PriceVersionError::Storage`，分别是 `StoreError::DuplicateId`、`Empty`、`Nul`、`ZeroDenominator`、`MinorOutOfRange`、`ClockOutOfRange`、`Database`。
    pub async fn insert_discount(
        &self,
        version: DiscountVersion,
    ) -> Result<(), PriceVersionError<StoreError>> {
        let bound = prepare_discount(&version)?;
        sqlx::query(INSERT_DISCOUNT)
            .bind(version.id.0.as_str())
            .bind(version.channel.0.as_str())
            .bind(bound.kind)
            .bind(bound.model)
            .bind(bound.numerator)
            .bind(bound.denominator)
            .bind(bound.effective_at)
            .bind(version.origin.0.as_str())
            .execute(&self.pool)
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
        let bound = prepare_selling(&version)?;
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
            .execute(&self.pool)
            .await
            .map_err(|error| map_insert(error, SELLING_ID, SELLING_AT))?;
        Ok(())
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

    /// 按 `at` 时刻的官网价、渠道售价系数与渠道折扣计算并写入一条候选售价版本。
    ///
    /// 售价 = 官网 token 单价 × `coefficient`；进价 = 官网单价 × 渠道折扣；任一类售价低于进价时拒绝且不写入。
    /// 渠道售价系数暂由调用方按渠道配置传入（例如七牛云 `1/1`），持久化配置留给后续。
    /// 折扣回退顺序：先查 `DiscountScope::Model(model)`，无当时生效版本再查 `DiscountScope::Channel`；
    /// 因 `SellingPriceVersion.discount` 与候选表 `discount` 列均为非空必填，两种范围均无生效折扣时仍返回 `NoEffectiveVersion` 且不写入。
    /// 计算结果写入 `selling_candidate_versions`，`official` 与 `discount` 记录所用版本 ID，`effective_at` 取 `at`。
    ///
    /// # Errors
    ///
    /// 查不到官网价或两种范围折扣、写入冲突或存储层失败返回 [`ProposeError::Store`]；计算被拒绝（分母为 0、售价系数分子为 0、币种不一致、售价低于进价、售价为 0 或溢出）返回 [`ProposeError::Calc`]。失败时均不写入候选表。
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
        let model_scope = DiscountScope::Model(model.clone());
        let discount = match self.discount_at(channel, &model_scope, at).await {
            Ok(version) => version,
            Err(PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion)) => self
                .discount_at(channel, &DiscountScope::Channel, at)
                .await
                .map_err(ProposeError::Store)?,
            Err(error) => return Err(ProposeError::Store(error)),
        };
        let prices = selling_prices(official.prices, coefficient, discount.ratio)?;
        let candidate = SellingPriceVersion {
            id: candidate_id,
            channel: channel.clone(),
            model: model.clone(),
            prices,
            effective_at: at,
            official: official.id,
            discount: discount.id,
        };
        self.insert_candidate(candidate.clone())
            .await
            .map_err(ProposeError::Store)?;
        Ok(candidate)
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

fn texts(values: &[&str]) -> Result<(), StoreError> {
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
) -> Result<TimedPrices, PriceVersionError<StoreError>> {
    texts(&[
        &version.id.0,
        &version.channel.0,
        &version.model.0,
        &version.official.0,
        &version.discount.0,
    ])
    .map_err(PriceVersionError::Storage)?;
    Ok(TimedPrices {
        prices: bind_prices(version.prices).map_err(PriceVersionError::Storage)?,
        effective_at: clock(version.effective_at).map_err(PriceVersionError::Storage)?,
    })
}

fn read_selling(row: &sqlx::postgres::PgRow) -> Result<SellingPriceVersion, StoreError> {
    Ok(SellingPriceVersion {
        id: SellingPriceVersionId(text_required(row, "id")?),
        channel: ChannelId(text_required(row, "channel")?),
        model: ModelId(text_required(row, "model")?),
        prices: read_prices(row)?,
        effective_at: read_clock(i64_cell(row, "effective_at")?)?,
        official: OfficialPriceVersionId(text_required(row, "official")?),
        discount: DiscountVersionId(text_required(row, "discount")?),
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
