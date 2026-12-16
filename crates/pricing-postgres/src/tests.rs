use std::future::Future;
use std::num::NonZeroU64;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, ModelUsage,
    OfficialPriceVersion, OfficialPriceVersionId, SellingPriceVersion, SellingPriceVersionId,
    TokenPrices, TokenUsage, VersionOrigin,
};
use billing::ports::{PriceVersions, Pricing, Quoted};
use kernel::model::{ChannelId, Currency, ModelId, Money, PlatformId, UnixMillis};

use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, MappingStatus, PriceKind};

use crate::{
    decode_candidate_discount, ApplyError, CalcError, CandidateCheck, CandidateDiscount,
    CatalogEntry, CatalogSink, ListingAction, ListingCandidate, ListingChange, ListingPlan,
    ListingRecord, PendingConfirmation, PlanError, PostgresPriceVersions, PromoteError,
    PromoteOutcome, ProposeError, ReviewOutcome, SaleCoefficientVersion, SellingSnapshot,
    SkipReason, SkippedModel, SnapshotError, SnapshotPriceError, StoreError, WriteAlertSink,
    MIGRATIONS_TABLE, NO_DISCOUNT_VERSION_ID, REASON_DELISTED, REASON_LISTED,
};

fn block(future: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()
        .expect("runtime")
        .block_on(future);
}

fn code(error: &PriceVersionError<StoreError>) -> &'static str {
    match error {
        PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion) => "none",
        PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt) => "duplicate",
        PriceVersionError::Storage(StoreError::Empty) => "empty",
        PriceVersionError::Storage(StoreError::Nul) => "nul",
        PriceVersionError::Storage(StoreError::MixedCurrency) => "mixed",
        PriceVersionError::Storage(StoreError::MinorOutOfRange) => "minor",
        PriceVersionError::Storage(StoreError::ClockOutOfRange) => "clock",
        PriceVersionError::Storage(StoreError::DuplicateId) => "id",
        PriceVersionError::Storage(StoreError::ZeroDenominator) => "zero",
        PriceVersionError::Storage(StoreError::Corrupt) => "corrupt",
        PriceVersionError::Storage(StoreError::Database(_)) => "database",
        PriceVersionError::Storage(StoreError::Migrate(_)) => "migrate",
        PriceVersionError::Storage(StoreError::ReservedId) => "reserved",
    }
}

fn expect_code<T: std::fmt::Debug>(
    result: Result<T, PriceVersionError<StoreError>>,
    expected: &str,
) {
    assert_eq!(code(&result.expect_err("error")), expected);
}

type Rejection =
    std::pin::Pin<Box<dyn Future<Output = Result<(), PriceVersionError<StoreError>>> + Send>>;
type RejectionCase = (
    &'static str,
    Box<dyn FnOnce(PostgresPriceVersions) -> Rejection>,
);

pub(crate) async fn drive_rejections(
    store: &PostgresPriceVersions,
    table: &str,
    cases: Vec<RejectionCase>,
) {
    let before = count(store.pool(), table).await;
    for (expected, case) in cases {
        expect_code(case(store.clone()).await, expected);
        assert_eq!(count(store.pool(), table).await, before);
    }
}

fn discount(id: &str, scope: DiscountScope, at: u64, numerator: u64) -> DiscountVersion {
    DiscountVersion {
        id: DiscountVersionId(id.into()),
        channel: ChannelId("qiniu".into()),
        scope,
        ratio: DiscountRatio {
            numerator,
            denominator: 10,
        },
        effective_at: UnixMillis(at),
        origin: VersionOrigin("page".into()),
    }
}

async fn fresh() -> PostgresPriceVersions {
    let store = PostgresPriceVersions::new(
        crate::testdb::schema_pool(&crate::testdb::database_url()).await,
    );
    store.migrate().await.expect("migrate");
    store
}

async fn columns(pool: &sqlx::PgPool, table: &str) -> String {
    let query = [
        "SELECT column_name FROM information_schema.columns ",
        "WHERE table_schema = current_schema() AND table_name = $1 ",
        "ORDER BY column_name",
    ]
    .concat();
    let names: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(table)
        .fetch_all(pool)
        .await
        .expect("columns");
    names.join(",")
}

async fn data_types(pool: &sqlx::PgPool, table: &str) -> String {
    let query = [
        "SELECT string_agg(DISTINCT data_type, ',' ORDER BY data_type) ",
        "FROM information_schema.columns ",
        "WHERE table_schema = current_schema() AND table_name = $1",
    ]
    .concat();
    sqlx::query_scalar(sqlx::AssertSqlSafe(query))
        .bind(table)
        .fetch_one(pool)
        .await
        .expect("types")
}

async fn count(pool: &sqlx::PgPool, table: &str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*)::bigint FROM {table}"
    )))
    .fetch_one(pool)
    .await
    .expect("count")
}

#[test]
fn discount_scopes_do_not_fall_back_and_reject_bad_input() {
    block(async {
        let store = fresh().await;
        let model = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        let only_model = discount("d-model", model.clone(), 100, 9);
        let channel = only_model.channel.clone();
        store.insert_discount(only_model).await.expect("model");
        expect_code(
            store
                .discount_at(&channel, &DiscountScope::Channel, UnixMillis(100))
                .await,
            "none",
        );
        let whole = discount("d-channel", DiscountScope::Channel, 40, 8);
        store.insert_discount(whole.clone()).await.expect("channel");
        expect_code(
            store.discount_at(&channel, &model, UnixMillis(80)).await,
            "none",
        );
        assert_eq!(
            store
                .discount_at(&channel, &DiscountScope::Channel, UnixMillis(80))
                .await
                .expect("channel row"),
            whole
        );
        expect_code(
            store
                .discount_at(
                    &ChannelId(String::new()),
                    &DiscountScope::Channel,
                    UnixMillis(80),
                )
                .await,
            "empty",
        );
        expect_code(
            store
                .discount_at(&channel, &model, UnixMillis(u64::MAX))
                .await,
            "none",
        );
        let mut empty_id = discount("d", model, 1, 1);
        empty_id.id = DiscountVersionId(String::new());
        drive_rejections(
            &store,
            "discount_versions",
            vec![(
                "empty",
                Box::new(|store| Box::pin(async move { store.insert_discount(empty_id).await })),
            )],
        )
        .await;
    });
}

fn above_i64() -> u64 {
    u64::try_from(i64::MAX).expect("max") + 1
}

fn prices(currency: Currency, input: u64, cached: u64, output: u64) -> TokenPrices {
    let money = |minor_units| Money {
        currency,
        minor_units,
    };
    TokenPrices {
        input: money(input),
        cached_input: money(cached),
        output: money(output),
    }
}

fn selling(id: &str, at: u64, prices: TokenPrices) -> SellingPriceVersion {
    SellingPriceVersion {
        id: SellingPriceVersionId(id.into()),
        channel: ChannelId("qiniu".into()),
        model: ModelId("gpt-4o-mini".into()),
        cost: prices,
        selling: prices,
        effective_at: UnixMillis(at),
        official: OfficialPriceVersionId("missing-official".into()),
        discount: DiscountVersionId("missing-discount".into()),
    }
}

#[test]
fn selling_follows_time_and_rejects_bad_input() {
    block(async {
        let store = fresh().await;
        let early = selling("s-100", 100, prices(Currency::Cny, 3, 0, 4));
        let (channel, model) = (early.channel.clone(), early.model.clone());
        PriceVersions::insert_selling(&store, early.clone())
            .await
            .expect("trait");
        expect_code(
            store.selling_at(&channel, &model, UnixMillis(99)).await,
            "none",
        );
        assert_eq!(
            store
                .selling_at(&channel, &model, UnixMillis(150))
                .await
                .expect("150"),
            early
        );
        let later = selling("s-200", 200, prices(Currency::Usd, 5, 6, 7));
        store.insert_selling(later.clone()).await.expect("later");
        assert_eq!(
            store
                .selling_at(&channel, &model, UnixMillis(200))
                .await
                .expect("200"),
            later
        );
        expect_code(
            store
                .selling_at(&ChannelId(String::new()), &model, UnixMillis(200))
                .await,
            "empty",
        );
        expect_code(
            store
                .selling_at(
                    &ChannelId(String::new()),
                    &ModelId(String::new()),
                    UnixMillis(200),
                )
                .await,
            "none",
        );
    });
}

#[test]
fn selling_rejections_do_not_write() {
    block(async {
        let store = fresh().await;
        let mut empty_id = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        empty_id.id = SellingPriceVersionId(String::new());
        let mut empty_channel = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        empty_channel.channel = ChannelId(String::new());
        let mut empty_model = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        empty_model.model = ModelId(String::new());
        let mut mixed = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        mixed.selling.output.currency = Currency::Cny;
        let mut clock = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        clock.effective_at = UnixMillis(u64::MAX);
        let mut minor = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        minor.selling.input.minor_units = above_i64();
        let mut empty_official = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        empty_official.official = OfficialPriceVersionId(String::new());
        let mut nul_discount = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        nul_discount.discount = DiscountVersionId("d\0".into());
        drive_rejections(
            &store,
            "selling_price_versions",
            vec![
                (
                    "empty",
                    Box::new(|store| Box::pin(async move { store.insert_selling(empty_id).await })),
                ),
                (
                    "empty",
                    Box::new(|store| {
                        Box::pin(async move { store.insert_selling(empty_channel).await })
                    }),
                ),
                (
                    "empty",
                    Box::new(|store| {
                        Box::pin(async move { store.insert_selling(empty_model).await })
                    }),
                ),
                (
                    "empty",
                    Box::new(|store| {
                        Box::pin(async move { store.insert_selling(empty_official).await })
                    }),
                ),
                (
                    "nul",
                    Box::new(|store| {
                        Box::pin(async move { store.insert_selling(nul_discount).await })
                    }),
                ),
                (
                    "mixed",
                    Box::new(|store| Box::pin(async move { store.insert_selling(mixed).await })),
                ),
                (
                    "clock",
                    Box::new(|store| Box::pin(async move { store.insert_selling(clock).await })),
                ),
                (
                    "minor",
                    Box::new(|store| Box::pin(async move { store.insert_selling(minor).await })),
                ),
            ],
        )
        .await;
        let row = selling("s-100", 100, prices(Currency::Usd, 1, 0, 1));
        store.insert_selling(row.clone()).await.expect("row");
        expect_code(
            store
                .selling_at(&row.channel, &row.model, UnixMillis(u64::MAX))
                .await,
            "none",
        );
    });
}

fn official(id: &str, at: u64, prices: TokenPrices) -> OfficialPriceVersion {
    OfficialPriceVersion {
        id: OfficialPriceVersionId(id.into()),
        platform: PlatformId("openai".into()),
        model: ModelId("gpt-4o-mini".into()),
        prices,
        effective_at: UnixMillis(at),
        origin: VersionOrigin("page".into()),
    }
}

async fn scalar(pool: &sqlx::PgPool, sql: &str) -> String {
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql.to_owned()))
        .fetch_all(pool)
        .await
        .expect("scalar")
        .join("|")
}

#[test]
fn official_versions_follow_time_and_reject_mutation() {
    block(async {
        let pool = crate::testdb::schema_pool(&crate::testdb::database_url()).await;
        let store = PostgresPriceVersions::new(pool);
        for table in [
            "_sqlx_migrations",
            "_supply_sqlx_migrations",
            "_channel_registry_sqlx_migrations",
        ] {
            let create = [
                format!("CREATE TABLE {table} (version BIGINT PRIMARY KEY, "),
                "description TEXT NOT NULL, installed_on TIMESTAMPTZ NOT NULL DEFAULT now(), "
                    .to_owned(),
                "success BOOLEAN NOT NULL, checksum BYTEA NOT NULL, execution_time BIGINT NOT NULL)"
                    .to_owned(),
            ]
            .concat();
            let insert = format!(
                "INSERT INTO {table} (version, description, success, checksum, execution_time) \
                 VALUES (1, 'occupied', true, $1, 7)"
            );
            sqlx::query(sqlx::AssertSqlSafe(create))
                .execute(store.pool())
                .await
                .expect("fake");
            sqlx::query(sqlx::AssertSqlSafe(insert))
                .bind(vec![0xdeu8, 0xad])
                .execute(store.pool())
                .await
                .expect("row");
        }
        let shot = [
            "SELECT version::text || ',' || description || ',' || success::text || ',' ",
            "|| encode(checksum, 'hex') || ',' || execution_time::text FROM ",
        ]
        .concat();
        let tables = [
            "_sqlx_migrations",
            "_supply_sqlx_migrations",
            "_channel_registry_sqlx_migrations",
        ];
        let mut before = Vec::new();
        for table in tables {
            before.push(scalar(store.pool(), &format!("{shot}{table}")).await);
        }
        store.migrate().await.expect("migrate");
        store.migrate().await.expect("again");
        assert_eq!(MIGRATIONS_TABLE, "_pricing_sqlx_migrations");
        for (table, earlier) in tables.into_iter().zip(before) {
            assert_eq!(
                earlier,
                scalar(store.pool(), &format!("{shot}{table}")).await
            );
        }
        assert_eq!(
            scalar(
                store.pool(),
                &[
                    "SELECT version::text || ',' || description ",
                    "FROM _pricing_sqlx_migrations ORDER BY version",
                ]
                .concat(),
            )
            .await,
            "1,official|2,discount|3,selling|4,selling_candidates|5,channel_sale_coefficients|6,discount_reserved_id|7,pending_confirmations|8,listing_records|9,pending_candidate_unique|10,pending_auto_promotions|11,selling_cost|12,pending_null_candidate_idx"
        );
        assert_eq!(
            columns(store.pool(), "official_price_versions").await,
            [
                "cached_input_currency,cached_input_minor,effective_at,id,",
                "input_currency,input_minor,model,origin,",
                "output_currency,output_minor,platform",
            ]
            .concat()
        );
        assert_eq!(
            columns(store.pool(), "discount_versions").await,
            "channel,denominator,effective_at,id,numerator,origin,scope_kind,scope_model"
        );
        assert_eq!(
            columns(store.pool(), "selling_price_versions").await,
            [
                "cached_input_currency,cached_input_minor,channel,",
                "cost_cached_input_minor,cost_currency,cost_input_minor,cost_output_minor,",
                "discount,effective_at,id,input_currency,input_minor,model,official,",
                "output_currency,output_minor",
            ]
            .concat()
        );
        for table in [
            "official_price_versions",
            "discount_versions",
            "selling_price_versions",
            "selling_candidate_versions",
            "channel_sale_coefficient_versions",
        ] {
            assert_eq!(data_types(store.pool(), table).await, "bigint,text");
        }
    });
}

#[test]
fn official_query_time_and_empty_keys() {
    block(async {
        let store = fresh().await;
        let early = official("o-100", 100, prices(Currency::Cny, 10, 0, 20));
        let (platform, model) = (early.platform.clone(), early.model.clone());
        store.insert_official(early.clone()).await.expect("early");
        expect_code(
            store.official_at(&platform, &model, UnixMillis(99)).await,
            "none",
        );
        assert_eq!(
            store
                .official_at(&platform, &model, UnixMillis(150))
                .await
                .expect("150"),
            early
        );
        let later = official("o-200", 200, prices(Currency::Usd, 30, 40, 50));
        store.insert_official(later.clone()).await.expect("later");
        store
            .insert_official(official("o-50", 50, prices(Currency::Usd, 1, 2, 3)))
            .await
            .expect("backfill");
        assert_eq!(
            store
                .official_at(&platform, &model, UnixMillis(200))
                .await
                .expect("kept"),
            later
        );
        expect_code(
            store
                .official_at(&PlatformId(String::new()), &model, UnixMillis(200))
                .await,
            "empty",
        );
        expect_code(
            store
                .official_at(
                    &PlatformId(String::new()),
                    &ModelId("m\0".into()),
                    UnixMillis(200),
                )
                .await,
            "none",
        );
        expect_code(
            store
                .discount_at(
                    &ChannelId(String::new()),
                    &DiscountScope::Model(ModelId("gpt-4o-mini".into())),
                    UnixMillis(200),
                )
                .await,
            "empty",
        );
    });
}

#[test]
fn official_rejections_and_blank_text_are_corrupt() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        let (platform, model) = (row.platform.clone(), row.model.clone());
        store.insert_official(row).await.expect("insert");
        expect_code(
            store
                .official_at(&PlatformId("OpenAI".into()), &model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .discount_at(
                    &ChannelId(String::new()),
                    &DiscountScope::Model(ModelId(String::new())),
                    UnixMillis(100),
                )
                .await,
            "none",
        );
        let mut empty_id = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        empty_id.id = OfficialPriceVersionId(String::new());
        let mut clock = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        clock.effective_at = UnixMillis(u64::MAX);
        drive_rejections(
            &store,
            "official_price_versions",
            vec![
                (
                    "empty",
                    Box::new(|store| {
                        Box::pin(async move { store.insert_official(empty_id).await })
                    }),
                ),
                (
                    "clock",
                    Box::new(|store| Box::pin(async move { store.insert_official(clock).await })),
                ),
                (
                    "minor",
                    Box::new(|store| {
                        Box::pin(async move {
                            store
                                .insert_official(official(
                                    "o",
                                    1,
                                    prices(Currency::Usd, above_i64(), 0, 1),
                                ))
                                .await
                        })
                    }),
                ),
            ],
        )
        .await;
        let error =
            sqlx::query("UPDATE official_price_versions SET origin = 'changed' WHERE id = 'o-100'")
                .execute(store.pool())
                .await
                .expect_err("mutation");
        let sqlx::Error::Database(db) = error else {
            panic!("database");
        };
        assert_eq!(db.code().as_deref(), Some("P0001"));
        let disable = [
            "ALTER TABLE official_price_versions ",
            "DISABLE TRIGGER official_price_versions_reject_update",
        ]
        .concat();
        sqlx::query(sqlx::AssertSqlSafe(disable))
            .execute(store.pool())
            .await
            .expect("disable");
        sqlx::query(
            "ALTER TABLE official_price_versions DROP CONSTRAINT official_price_versions_id_check",
        )
        .execute(store.pool())
        .await
        .expect("drop id");
        sqlx::query("UPDATE official_price_versions SET id = '' WHERE id = 'o-100'")
            .execute(store.pool())
            .await
            .expect("blank");
        expect_code(
            store.official_at(&platform, &model, UnixMillis(100)).await,
            "corrupt",
        );
    });
}

#[test]
fn official_constraint_names_and_one_concurrent_winner() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        store.insert_official(row.clone()).await.expect("insert");
        let mut same_time = row.clone();
        same_time.id = OfficialPriceVersionId("o-other".into());
        expect_code(store.insert_official(same_time).await, "duplicate");
        let mut same_id = row.clone();
        same_id.effective_at = UnixMillis(180);
        expect_code(store.insert_official(same_id).await, "id");
        assert_eq!(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await
                .expect("kept"),
            row
        );
        sqlx::query("DROP TABLE official_price_versions")
            .execute(store.pool())
            .await
            .expect("drop");
        expect_code(store.insert_official(row.clone()).await, "database");
        expect_code(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await,
            "database",
        );
        let race = fresh().await;
        let first = official("race-a", 100, prices(Currency::Usd, 1, 0, 2));
        let mut second = first.clone();
        second.id = OfficialPriceVersionId("race-b".into());
        let left = {
            let store = race.clone();
            let row = first.clone();
            tokio::spawn(async move { store.insert_official(row).await })
        };
        let right = {
            let store = race.clone();
            let row = second.clone();
            tokio::spawn(async move { store.insert_official(row).await })
        };
        let (left, right) = (left.await.expect("join"), right.await.expect("join"));
        let tag = |result: &Result<(), PriceVersionError<StoreError>>| match result {
            Ok(()) => "ok",
            Err(error) => code(error),
        };
        let mut outcomes = [tag(&left), tag(&right)];
        outcomes.sort_unstable();
        assert_eq!(outcomes, ["duplicate", "ok"]);
        assert_eq!(count(race.pool(), "official_price_versions").await, 1);
    });
}

async fn rejected(pool: &sqlx::PgPool, table: &str, sql: &str) {
    let error = sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(pool)
        .await
        .expect_err("mutation");
    let sqlx::Error::Database(db) = error else {
        panic!("database");
    };
    assert_eq!(db.code().as_deref(), Some("P0001"));
    assert!(db.message().contains(table), "{}", db.message());
}

async fn reject_table(pool: &sqlx::PgPool, table: &str, id: &str) {
    rejected(
        pool,
        table,
        &format!("UPDATE {table} SET id = id WHERE id = '{id}'"),
    )
    .await;
    rejected(
        pool,
        table,
        &format!("DELETE FROM {table} WHERE id = '{id}'"),
    )
    .await;
    rejected(pool, table, &format!("TRUNCATE {table}")).await;
}

fn plan(
    run: impl FnOnce(PostgresPriceVersions) -> Rejection + 'static,
) -> Box<dyn FnOnce(PostgresPriceVersions) -> Rejection> {
    Box::new(run)
}

#[test]
fn timelines_include_exact_later_and_backfill() {
    block(async {
        let store = fresh().await;
        let early = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        let (platform, model) = (early.platform.clone(), early.model.clone());
        store.insert_official(early.clone()).await.expect("early");
        assert_eq!(
            store
                .official_at(&platform, &model, UnixMillis(100))
                .await
                .expect("100"),
            early
        );
        let later = official("o-200", 200, prices(Currency::Cny, 4, 0, 5));
        store.insert_official(later.clone()).await.expect("later");
        assert_eq!(
            store
                .official_at(&platform, &model, UnixMillis(10_000))
                .await
                .expect("future"),
            later
        );
        let back = official("o-50", 50, prices(Currency::Usd, 6, 0, 7));
        store.insert_official(back.clone()).await.expect("back");
        assert_eq!(
            store
                .official_at(&platform, &model, UnixMillis(50))
                .await
                .expect("50"),
            back
        );
        assert_eq!(
            store
                .official_at(&platform, &model, UnixMillis(200))
                .await
                .expect("kept"),
            later
        );
    });
}

#[test]
fn discount_and_selling_timelines() {
    block(async {
        let store = fresh().await;
        let scope = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        let d_early = discount("d-100", scope.clone(), 100, 9);
        let channel = d_early.channel.clone();
        store.insert_discount(d_early.clone()).await.expect("d");
        assert_eq!(
            store
                .discount_at(&channel, &scope, UnixMillis(100))
                .await
                .expect("d100"),
            d_early
        );
        expect_code(
            store.discount_at(&channel, &scope, UnixMillis(99)).await,
            "none",
        );
        assert_eq!(
            store
                .discount_at(&channel, &scope, UnixMillis(150))
                .await
                .expect("d150"),
            d_early
        );
        let d_later = discount("d-200", scope.clone(), 200, 6);
        store
            .insert_discount(d_later.clone())
            .await
            .expect("d later");
        assert_eq!(
            store
                .discount_at(&channel, &scope, UnixMillis(10_000))
                .await
                .expect("d future"),
            d_later
        );
        let d_back = discount("d-50", scope.clone(), 50, 7);
        store.insert_discount(d_back.clone()).await.expect("d back");
        assert_eq!(
            store
                .discount_at(&channel, &scope, UnixMillis(50))
                .await
                .expect("d50"),
            d_back
        );
        let sold = selling("s-100", 100, prices(Currency::Usd, 1, 0, 2));
        store.insert_selling(sold.clone()).await.expect("sold");
        assert_eq!(
            store
                .selling_at(&sold.channel, &sold.model, UnixMillis(100))
                .await
                .expect("s100"),
            sold
        );
        let sold_later = selling("s-200", 200, prices(Currency::Cny, 3, 0, 4));
        store
            .insert_selling(sold_later.clone())
            .await
            .expect("sold later");
        assert_eq!(
            store
                .selling_at(&sold.channel, &sold.model, UnixMillis(10_000))
                .await
                .expect("s future"),
            sold_later
        );
        let sold_back = selling("s-50", 50, prices(Currency::Usd, 8, 0, 9));
        store
            .insert_selling(sold_back.clone())
            .await
            .expect("sold back");
        assert_eq!(
            store
                .selling_at(&sold.channel, &sold.model, UnixMillis(50))
                .await
                .expect("s50"),
            sold_back
        );
        assert_eq!(
            store
                .selling_at(&sold.channel, &sold.model, UnixMillis(200))
                .await
                .expect("s kept"),
            sold_later
        );
    });
}

#[test]
fn duplicate_keys_keep_each_original_row() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        store.insert_official(row.clone()).await.expect("official");
        let mut same_time = row.clone();
        same_time.id = OfficialPriceVersionId("o-other".into());
        expect_code(store.insert_official(same_time).await, "duplicate");
        let mut same_id = row.clone();
        same_id.effective_at = UnixMillis(180);
        expect_code(store.insert_official(same_id).await, "id");
        assert_eq!(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await
                .expect("o"),
            row
        );
        let scope = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        let discount_row = discount("d-100", scope.clone(), 100, 9);
        store
            .insert_discount(discount_row.clone())
            .await
            .expect("discount");
        let mut discount_time = discount_row.clone();
        discount_time.id = DiscountVersionId("d-other".into());
        expect_code(store.insert_discount(discount_time).await, "duplicate");
        let mut discount_id = discount_row.clone();
        discount_id.effective_at = UnixMillis(180);
        expect_code(store.insert_discount(discount_id).await, "id");
        assert_eq!(
            store
                .discount_at(&discount_row.channel, &scope, UnixMillis(100))
                .await
                .expect("d"),
            discount_row
        );
        let sold = selling("s-100", 100, prices(Currency::Usd, 1, 0, 2));
        store.insert_selling(sold.clone()).await.expect("selling");
        let mut sold_time = sold.clone();
        sold_time.id = SellingPriceVersionId("s-other".into());
        expect_code(store.insert_selling(sold_time).await, "duplicate");
        let mut sold_id = sold.clone();
        sold_id.effective_at = UnixMillis(180);
        expect_code(store.insert_selling(sold_id).await, "id");
        assert_eq!(
            store
                .selling_at(&sold.channel, &sold.model, UnixMillis(100))
                .await
                .expect("s"),
            sold
        );
    });
}

#[test]
fn mutations_on_all_tables_are_rejected() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        store.insert_official(row.clone()).await.expect("official");
        reject_table(store.pool(), "official_price_versions", "o-100").await;
        assert_eq!(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await
                .expect("o"),
            row
        );
        let scope = DiscountScope::Channel;
        let discount_row = discount("d-100", scope.clone(), 100, 8);
        store
            .insert_discount(discount_row.clone())
            .await
            .expect("discount");
        reject_table(store.pool(), "discount_versions", "d-100").await;
        assert_eq!(
            store
                .discount_at(&discount_row.channel, &scope, UnixMillis(100))
                .await
                .expect("d"),
            discount_row
        );
        let sold = selling("s-100", 100, prices(Currency::Cny, 1, 0, 2));
        store.insert_selling(sold.clone()).await.expect("selling");
        reject_table(store.pool(), "selling_price_versions", "s-100").await;
        assert_eq!(
            store
                .selling_at(&sold.channel, &sold.model, UnixMillis(100))
                .await
                .expect("s"),
            sold
        );
    });
}

#[test]
fn nul_mixed_currency_and_single_nul_key() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        store.insert_official(row.clone()).await.expect("official");
        let mut nul_id = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        nul_id.id = OfficialPriceVersionId("a\0".into());
        let mut mixed = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        mixed.prices.output.currency = Currency::Cny;
        let mut nul_channel = discount("d", DiscountScope::Channel, 1, 1);
        nul_channel.channel = ChannelId("q\0".into());
        drive_rejections(
            &store,
            "official_price_versions",
            vec![
                (
                    "nul",
                    plan(|store| Box::pin(async move { store.insert_official(nul_id).await })),
                ),
                (
                    "mixed",
                    plan(|store| Box::pin(async move { store.insert_official(mixed).await })),
                ),
            ],
        )
        .await;
        drive_rejections(
            &store,
            "discount_versions",
            vec![(
                "nul",
                plan(|store| Box::pin(async move { store.insert_discount(nul_channel).await })),
            )],
        )
        .await;
        expect_code(
            store
                .official_at(&PlatformId("open\0ai".into()), &row.model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .selling_at(&ChannelId("qi\0".into()), &row.model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .discount_at(
                    &ChannelId("qi\0".into()),
                    &DiscountScope::Model(ModelId("gpt-4o-mini".into())),
                    UnixMillis(100),
                )
                .await,
            "none",
        );
    });
}

#[test]
fn corrupt_currency_is_not_a_price() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        store.insert_official(row.clone()).await.expect("insert");
        for sql in [
            [
                "ALTER TABLE official_price_versions ",
                "DISABLE TRIGGER official_price_versions_reject_update",
            ]
            .concat(),
            [
                "ALTER TABLE official_price_versions ",
                "DROP CONSTRAINT official_price_versions_input_currency_check",
            ]
            .concat(),
            [
                "ALTER TABLE official_price_versions ",
                "DROP CONSTRAINT official_price_versions_currency_same_check",
            ]
            .concat(),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(store.pool())
                .await
                .expect("alter");
        }
        sqlx::query("UPDATE official_price_versions SET input_currency = 'EUR' WHERE id = 'o-100'")
            .execute(store.pool())
            .await
            .expect("eur");
        expect_code(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await,
            "corrupt",
        );
    });
}

async fn official_row(
    store: &PostgresPriceVersions,
    platform: &PlatformId,
    model: &ModelId,
    at: u64,
) -> OfficialPriceVersion {
    store
        .official_at(platform, model, UnixMillis(at))
        .await
        .expect("row")
}

async fn discount_row(
    store: &PostgresPriceVersions,
    channel: &ChannelId,
    scope: &DiscountScope,
    at: u64,
) -> DiscountVersion {
    store
        .discount_at(channel, scope, UnixMillis(at))
        .await
        .expect("row")
}

async fn selling_row(
    store: &PostgresPriceVersions,
    channel: &ChannelId,
    model: &ModelId,
    at: u64,
) -> SellingPriceVersion {
    store
        .selling_at(channel, model, UnixMillis(at))
        .await
        .expect("row")
}

#[test]
fn discount_rejections_cover_bounds_and_zero_denominator() {
    block(async {
        let store = fresh().await;
        let mut empty_channel = discount("d", DiscountScope::Channel, 1, 1);
        empty_channel.channel = ChannelId(String::new());
        let mut empty_origin = discount("d", DiscountScope::Channel, 1, 1);
        empty_origin.origin = VersionOrigin(String::new());
        let mut clock = discount("d", DiscountScope::Channel, 1, 1);
        clock.effective_at = UnixMillis(u64::MAX);
        let mut minor = discount("d", DiscountScope::Channel, 1, 1);
        minor.ratio.numerator = above_i64();
        let mut zero = discount("d", DiscountScope::Channel, 1, 1);
        zero.ratio.denominator = 0;
        drive_rejections(
            &store,
            "discount_versions",
            vec![
                (
                    "empty",
                    plan(|store| {
                        Box::pin(async move { store.insert_discount(empty_channel).await })
                    }),
                ),
                (
                    "empty",
                    plan(|store| {
                        Box::pin(async move { store.insert_discount(empty_origin).await })
                    }),
                ),
                (
                    "clock",
                    plan(|store| Box::pin(async move { store.insert_discount(clock).await })),
                ),
                (
                    "minor",
                    plan(|store| Box::pin(async move { store.insert_discount(minor).await })),
                ),
                (
                    "zero",
                    plan(|store| Box::pin(async move { store.insert_discount(zero).await })),
                ),
            ],
        )
        .await;
    });
}

#[test]
fn official_and_discount_text_fields_reject_nul() {
    block(async {
        let store = fresh().await;
        let mut official_id = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        official_id.id = OfficialPriceVersionId("i\0".into());
        let mut official_platform = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        official_platform.platform = PlatformId("p\0".into());
        let mut official_model = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        official_model.model = ModelId("m\0".into());
        let mut official_origin = official("o", 1, prices(Currency::Usd, 1, 0, 1));
        official_origin.origin = VersionOrigin("o\0".into());
        let mut discount_id = discount("d", DiscountScope::Channel, 1, 1);
        discount_id.id = DiscountVersionId("d\0".into());
        let mut discount_channel = discount("d", DiscountScope::Channel, 1, 1);
        discount_channel.channel = ChannelId("c\0".into());
        let mut discount_origin = discount("d", DiscountScope::Channel, 1, 1);
        discount_origin.origin = VersionOrigin("o\0".into());
        let mut discount_model = discount("d", DiscountScope::Channel, 1, 1);
        discount_model.scope = DiscountScope::Model(ModelId("m\0".into()));
        drive_rejections(
            &store,
            "official_price_versions",
            vec![
                (
                    "nul",
                    plan(|store| Box::pin(async move { store.insert_official(official_id).await })),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_official(official_platform).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_official(official_model).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_official(official_origin).await })
                    }),
                ),
            ],
        )
        .await;
        drive_rejections(
            &store,
            "discount_versions",
            vec![
                (
                    "nul",
                    plan(|store| Box::pin(async move { store.insert_discount(discount_id).await })),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_discount(discount_channel).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_discount(discount_origin).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_discount(discount_model).await })
                    }),
                ),
            ],
        )
        .await;
    });
}

#[test]
fn selling_text_fields_reject_nul() {
    block(async {
        let store = fresh().await;
        let mut selling_id = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        selling_id.id = SellingPriceVersionId("s\0".into());
        let mut selling_channel = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        selling_channel.channel = ChannelId("c\0".into());
        let mut selling_model = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        selling_model.model = ModelId("m\0".into());
        let mut selling_official = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        selling_official.official = OfficialPriceVersionId("o\0".into());
        let mut selling_discount = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        selling_discount.discount = DiscountVersionId("d\0".into());
        drive_rejections(
            &store,
            "selling_price_versions",
            vec![
                (
                    "nul",
                    plan(|store| Box::pin(async move { store.insert_selling(selling_id).await })),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_selling(selling_channel).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_selling(selling_model).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_selling(selling_official).await })
                    }),
                ),
                (
                    "nul",
                    plan(|store| {
                        Box::pin(async move { store.insert_selling(selling_discount).await })
                    }),
                ),
            ],
        )
        .await;
    });
}

#[test]
fn official_model_is_part_of_the_key() {
    block(async {
        let store = fresh().await;
        let row = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        store.insert_official(row.clone()).await.expect("insert");
        let other = ModelId("other".into());
        let upper = ModelId("GPT-4o-mini".into());
        expect_code(
            store
                .official_at(&row.platform, &other, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .official_at(&row.platform, &upper, UnixMillis(100))
                .await,
            "none",
        );
        assert_eq!(
            official_row(&store, &row.platform, &row.model, 100).await,
            row
        );
    });
}

#[test]
fn discount_channel_and_model_are_part_of_the_key() {
    block(async {
        let store = fresh().await;
        let scope = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        let row = discount("d-100", scope.clone(), 100, 9);
        store.insert_discount(row.clone()).await.expect("insert");
        let other_model = DiscountScope::Model(ModelId("other".into()));
        let upper_model = DiscountScope::Model(ModelId("GPT-4o-mini".into()));
        let other_channel = ChannelId("other".into());
        let upper_channel = ChannelId("Qiniu".into());
        expect_code(
            store
                .discount_at(&row.channel, &other_model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .discount_at(&row.channel, &upper_model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .discount_at(&other_channel, &scope, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .discount_at(&upper_channel, &scope, UnixMillis(100))
                .await,
            "none",
        );
        assert_eq!(discount_row(&store, &row.channel, &scope, 100).await, row);
    });
}

#[test]
fn selling_channel_and_model_are_part_of_the_key() {
    block(async {
        let store = fresh().await;
        let row = selling("s-100", 100, prices(Currency::Usd, 1, 0, 2));
        store.insert_selling(row.clone()).await.expect("insert");
        let other_channel = ChannelId("other".into());
        let upper_channel = ChannelId("Qiniu".into());
        let other_model = ModelId("other".into());
        let upper_model = ModelId("GPT-4o-mini".into());
        expect_code(
            store
                .selling_at(&other_channel, &row.model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .selling_at(&upper_channel, &row.model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .selling_at(&row.channel, &other_model, UnixMillis(100))
                .await,
            "none",
        );
        expect_code(
            store
                .selling_at(&row.channel, &upper_model, UnixMillis(100))
                .await,
            "none",
        );
        assert_eq!(
            selling_row(&store, &row.channel, &row.model, 100).await,
            row
        );
    });
}

#[test]
fn official_times_are_read_after_both_versions() {
    block(async {
        let store = fresh().await;
        let early = official("o-100", 100, prices(Currency::Usd, 1, 2, 3));
        let later = official("o-200", 200, prices(Currency::Cny, 4, 0, 5));
        let (platform, model) = (early.platform.clone(), early.model.clone());
        store.insert_official(early.clone()).await.expect("early");
        store.insert_official(later.clone()).await.expect("later");
        expect_code(
            store.official_at(&platform, &model, UnixMillis(99)).await,
            "none",
        );
        assert_eq!(official_row(&store, &platform, &model, 100).await, early);
        assert_eq!(official_row(&store, &platform, &model, 150).await, early);
        assert_eq!(official_row(&store, &platform, &model, 200).await, later);
        assert_eq!(official_row(&store, &platform, &model, 10_000).await, later);
        let back = official("o-50", 50, prices(Currency::Usd, 6, 0, 7));
        store.insert_official(back.clone()).await.expect("back");
        assert_eq!(official_row(&store, &platform, &model, 50).await, back);
        assert_eq!(official_row(&store, &platform, &model, 200).await, later);
    });
}

#[test]
fn discount_times_are_read_after_both_versions() {
    block(async {
        let store = fresh().await;
        let scope = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        let early = discount("d-100", scope.clone(), 100, 9);
        let later = discount("d-200", scope.clone(), 200, 6);
        let channel = early.channel.clone();
        store.insert_discount(early.clone()).await.expect("early");
        store.insert_discount(later.clone()).await.expect("later");
        expect_code(
            store.discount_at(&channel, &scope, UnixMillis(99)).await,
            "none",
        );
        assert_eq!(discount_row(&store, &channel, &scope, 100).await, early);
        assert_eq!(discount_row(&store, &channel, &scope, 150).await, early);
        assert_eq!(discount_row(&store, &channel, &scope, 200).await, later);
        assert_eq!(discount_row(&store, &channel, &scope, 10_000).await, later);
        let back = discount("d-50", scope.clone(), 50, 7);
        store.insert_discount(back.clone()).await.expect("back");
        assert_eq!(discount_row(&store, &channel, &scope, 50).await, back);
        assert_eq!(discount_row(&store, &channel, &scope, 200).await, later);
    });
}

#[test]
fn selling_times_are_read_after_both_versions() {
    block(async {
        let store = fresh().await;
        let early = selling("s-100", 100, prices(Currency::Cny, 3, 0, 4));
        let later = selling("s-200", 200, prices(Currency::Usd, 5, 6, 7));
        let (channel, model) = (early.channel.clone(), early.model.clone());
        store.insert_selling(early.clone()).await.expect("early");
        store.insert_selling(later.clone()).await.expect("later");
        expect_code(
            store.selling_at(&channel, &model, UnixMillis(99)).await,
            "none",
        );
        assert_eq!(selling_row(&store, &channel, &model, 100).await, early);
        assert_eq!(selling_row(&store, &channel, &model, 150).await, early);
        assert_eq!(selling_row(&store, &channel, &model, 200).await, later);
        assert_eq!(selling_row(&store, &channel, &model, 10_000).await, later);
        let back = selling("s-50", 50, prices(Currency::Usd, 8, 0, 9));
        store.insert_selling(back.clone()).await.expect("back");
        assert_eq!(selling_row(&store, &channel, &model, 50).await, back);
        assert_eq!(selling_row(&store, &channel, &model, 200).await, later);
    });
}

type TestResult = Result<(), Box<dyn std::error::Error>>;

fn run_pg(future: impl Future<Output = TestResult>) -> TestResult {
    tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()?
        .block_on(future)
}

async fn fresh_store() -> Result<PostgresPriceVersions, Box<dyn std::error::Error>> {
    let store = PostgresPriceVersions::new(
        crate::testdb::schema_pool(&crate::testdb::database_url()).await,
    );
    store.migrate().await?;
    Ok(store)
}

fn assert_err_code<T: std::fmt::Debug>(
    result: Result<T, PriceVersionError<StoreError>>,
    expected: &str,
) {
    match result {
        Ok(value) => panic!("expected {expected}, got Ok({value:?})"),
        Err(error) => assert_eq!(code(&error), expected),
    }
}

fn pv_ok<T>(result: Result<T, PriceVersionError<StoreError>>) -> Result<T, String> {
    result.map_err(|error| format!("{error:?}"))
}

#[test]
fn other_unique_constraint_maps_to_database_error() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        sqlx::query(
            "ALTER TABLE official_price_versions ADD CONSTRAINT official_origin_unique UNIQUE (origin)",
        )
        .execute(store.pool())
        .await?;
        let first = official("o-u1", 100, prices(Currency::Usd, 1, 2, 3));
        pv_ok(store.insert_official(first).await)?;
        let second = official("o-u2", 200, prices(Currency::Usd, 1, 2, 3));
        assert_err_code(store.insert_official(second).await, "database");
        Ok(())
    })
}

#[test]
fn corrupt_mixed_currencies_on_read_are_rejected() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let row = official("o-mix", 100, prices(Currency::Usd, 1, 2, 3));
        pv_ok(store.insert_official(row.clone()).await)?;
        for sql in [
            "ALTER TABLE official_price_versions DISABLE TRIGGER official_price_versions_reject_update",
            "ALTER TABLE official_price_versions DROP CONSTRAINT official_price_versions_currency_same_check",
            "UPDATE official_price_versions SET output_currency = 'CNY' WHERE id = 'o-mix'",
        ] {
            sqlx::query(sql).execute(store.pool()).await?;
        }
        assert_err_code(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await,
            "corrupt",
        );
        sqlx::query(
            "UPDATE official_price_versions SET input_currency = 'CNY', output_currency = 'USD' WHERE id = 'o-mix'",
        )
        .execute(store.pool())
        .await?;
        assert_err_code(
            store
                .official_at(&row.platform, &row.model, UnixMillis(100))
                .await,
            "corrupt",
        );
        Ok(())
    })
}

#[test]
fn discount_ratio_allows_zero_numerator_and_rejects_corrupt_zero_denominator() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let free = discount("d-zero", DiscountScope::Channel, 100, 0);
        pv_ok(store.insert_discount(free.clone()).await)?;
        let got = pv_ok(
            store
                .discount_at(&free.channel, &DiscountScope::Channel, UnixMillis(100))
                .await,
        )?;
        assert_eq!(got, free);
        let bad = discount("d-bad-den", DiscountScope::Channel, 200, 5);
        pv_ok(store.insert_discount(bad.clone()).await)?;
        for sql in [
            "ALTER TABLE discount_versions DISABLE TRIGGER discount_versions_reject_update",
            "ALTER TABLE discount_versions DROP CONSTRAINT discount_versions_denominator_check",
            "UPDATE discount_versions SET denominator = 0 WHERE id = 'd-bad-den'",
        ] {
            sqlx::query(sql).execute(store.pool()).await?;
        }
        assert_err_code(
            store
                .discount_at(&bad.channel, &DiscountScope::Channel, UnixMillis(200))
                .await,
            "corrupt",
        );
        Ok(())
    })
}

const fn ratio(numerator: u64, denominator: u64) -> DiscountRatio {
    DiscountRatio {
        numerator,
        denominator,
    }
}

async fn propose_at(
    store: &PostgresPriceVersions,
    ch: &str,
    coefficient: DiscountRatio,
    at: u64,
    id: &str,
) -> Result<SellingPriceVersion, ProposeError> {
    let (c, p, m) = (
        ChannelId(ch.into()),
        PlatformId("openai".into()),
        ModelId("gpt-4o-mini".into()),
    );
    let cid = SellingPriceVersionId(id.into());
    store
        .propose_selling(&c, &p, &m, coefficient, UnixMillis(at), cid)
        .await
}

fn want_cand(id: &str, at: u64, p: TokenPrices, off: &str, disc: &str) -> SellingPriceVersion {
    let mut row = selling(id, at, p);
    row.official = OfficialPriceVersionId(off.into());
    row.discount = DiscountVersionId(disc.into());
    row
}

#[test]
fn candidate_storage_is_isolated_from_selling_and_rejects_mutation() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        assert_eq!(
            columns(store.pool(), "selling_candidate_versions").await,
            columns(store.pool(), "selling_price_versions").await
        );
        let early = selling("c-100", 100, prices(Currency::Usd, 945, 189, 3_780));
        let (ch, m) = (early.channel.clone(), early.model.clone());
        pv_ok(store.insert_candidate(early.clone()).await)?;
        assert_err_code(store.candidate_at(&ch, &m, UnixMillis(99)).await, "none");
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(150)).await)?,
            early
        );
        assert_err_code(store.selling_at(&ch, &m, UnixMillis(100)).await, "none");
        let trait_res = PriceVersions::selling_at(&store, &ch, &m, UnixMillis(100)).await;
        assert_err_code(trait_res, "none");
        let mut dup_at = early.clone();
        dup_at.id = SellingPriceVersionId("c-other".into());
        assert_err_code(store.insert_candidate(dup_at).await, "duplicate");
        let mut dup_id = early.clone();
        dup_id.effective_at = UnixMillis(180);
        assert_err_code(store.insert_candidate(dup_id).await, "id");
        let empty_ch = ChannelId(String::new());
        assert_err_code(
            store.candidate_at(&empty_ch, &m, UnixMillis(100)).await,
            "empty",
        );
        assert_err_code(
            store.candidate_at(&ch, &m, UnixMillis(u64::MAX)).await,
            "none",
        );
        let back = selling("c-50", 50, prices(Currency::Cny, 10, 20, 30));
        let later = selling("c-200", 200, prices(Currency::Usd, 40, 50, 60));
        pv_ok(store.insert_candidate(back.clone()).await)?;
        pv_ok(store.insert_candidate(later.clone()).await)?;
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(50)).await)?,
            back
        );
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(10_000)).await)?,
            later
        );
        reject_table(store.pool(), "selling_candidate_versions", "c-100").await;
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(100)).await)?,
            early
        );
        Ok(())
    })
}

#[test]
fn propose_selling_prefers_model_discount_falls_back_to_channel_and_isolates_selling() -> TestResult
{
    run_pg(async {
        let store = fresh_store().await?;
        let full = ratio(1, 1);
        let off = official(
            "o-100",
            100,
            prices(Currency::Usd, 1_000_000_000, 100, 4_000_000_000),
        );
        let (ch, m) = (ChannelId("qiniu".into()), off.model.clone());
        pv_ok(store.insert_official(off).await)?;
        let p_orig = prices(Currency::Usd, 1_000_000_000, 100, 4_000_000_000);
        let got_none = propose_at(&store, "qiniu", full, 120, "cand-none").await?;
        let want_none = want_cand("cand-none", 120, p_orig, "o-100", "pricing:no-discount");
        assert_eq!(got_none, want_none);
        let read_none = pv_ok(store.candidate_at(&ch, &m, UnixMillis(120)).await)?;
        assert_eq!(read_none, want_none);
        assert_err_code(store.selling_at(&ch, &m, UnixMillis(120)).await, "none");
        assert_eq!(count(store.pool(), "selling_candidate_versions").await, 1);
        let d_ch = discount("d-ch-100", DiscountScope::Channel, 100, 9);
        let d_mod = discount("d-mod-300", DiscountScope::Model(m.clone()), 300, 8);
        pv_ok(store.insert_discount(d_ch).await)?;
        pv_ok(store.insert_discount(d_mod).await)?;
        let got_ch = propose_at(&store, "qiniu", full, 150, "cand-150").await?;
        let p_ch = prices(Currency::Usd, 1_000_000_000, 100, 4_000_000_000);
        let mut want_ch = want_cand("cand-150", 150, p_ch, "o-100", "d-ch-100");
        want_ch.cost = prices(Currency::Usd, 900_000_000, 90, 3_600_000_000);
        assert_eq!(got_ch, want_ch);
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(150)).await)?,
            want_ch
        );
        assert_err_code(store.selling_at(&ch, &m, UnixMillis(150)).await, "none");
        let d_ch_new = discount("d-ch-350", DiscountScope::Channel, 350, 7);
        pv_ok(store.insert_discount(d_ch_new).await)?;
        let got_mod = propose_at(&store, "qiniu", full, 400, "cand-400").await?;
        let p_mod = prices(Currency::Usd, 1_000_000_000, 100, 4_000_000_000);
        let mut want_mod = want_cand("cand-400", 400, p_mod, "o-100", "d-mod-300");
        want_mod.cost = prices(Currency::Usd, 800_000_000, 80, 3_200_000_000);
        assert_eq!(got_mod, want_mod);
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(400)).await)?,
            want_mod
        );
        assert_err_code(store.selling_at(&ch, &m, UnixMillis(400)).await, "none");
        let dup = propose_at(&store, "qiniu", full, 400, "cand-dup").await;
        assert!(matches!(
            dup,
            Err(ProposeError::Store(PriceVersionError::Rejected(
                PriceVersionRejection::DuplicateEffectiveAt
            )))
        ));
        Ok(())
    })
}

#[test]
fn propose_selling_rejects_errors_without_writing() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let full = ratio(1, 1);
        let zero = ratio(0, 10);
        let low = ratio(85, 100);
        let dbl = ratio(2, 1);
        let mod_scope = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        let d_ch = discount("d-ch-100", DiscountScope::Channel, 100, 9);
        pv_ok(store.insert_discount(d_ch).await)?;
        let no_off = propose_at(&store, "qiniu", full, 100, "c-no-off").await;
        assert!(matches!(
            no_off,
            Err(ProposeError::Store(PriceVersionError::Rejected(
                PriceVersionRejection::NoEffectiveVersion
            )))
        ));
        let o_zero = official("o-zero", 100, prices(Currency::Usd, 1_000, 1_000, 0));
        pv_ok(store.insert_official(o_zero).await)?;
        let r_zero = propose_at(&store, "qiniu", full, 100, "c-zero").await;
        assert!(matches!(
            r_zero,
            Err(ProposeError::Calc(CalcError::ZeroSellingPrice))
        ));
        let o_ok = official("o-ok", 200, prices(Currency::Usd, 1_000, 1_000, 1_000));
        pv_ok(store.insert_official(o_ok).await)?;
        let r_num = propose_at(&store, "qiniu", zero, 200, "c-zero-num").await;
        assert!(matches!(
            r_num,
            Err(ProposeError::Calc(CalcError::ZeroNumerator))
        ));
        let r_low = propose_at(&store, "qiniu", low, 200, "c-below-cost").await;
        assert!(matches!(
            r_low,
            Err(ProposeError::Calc(CalcError::BelowCost))
        ));
        assert_eq!(count(store.pool(), "selling_candidate_versions").await, 0);
        let max_i64 = i64::MAX.cast_unsigned();
        let o_max = official("o-max", 300, prices(Currency::Usd, max_i64, 1_000, 1_000));
        let d_full = discount("d-full", mod_scope, 300, 10);
        pv_ok(store.insert_official(o_max).await)?;
        pv_ok(store.insert_discount(d_full).await)?;
        let r_ovf = propose_at(&store, "qiniu", dbl, 300, "c-overflow").await;
        assert!(matches!(
            r_ovf,
            Err(ProposeError::Calc(CalcError::Overflow))
        ));
        let r_empty = propose_at(&store, "", full, 200, "c-empty-ch").await;
        assert!(matches!(
            r_empty,
            Err(ProposeError::Store(PriceVersionError::Storage(
                StoreError::Empty
            )))
        ));
        assert_eq!(count(store.pool(), "selling_candidate_versions").await, 0);
        Ok(())
    })
}

fn coeff(id: &str, ch: &str, coefficient: DiscountRatio, at: u64) -> SaleCoefficientVersion {
    SaleCoefficientVersion::new(
        id.into(),
        ChannelId(ch.into()),
        coefficient,
        UnixMillis(at),
        VersionOrigin("config".into()),
    )
}

async fn coeff_row(
    store: &PostgresPriceVersions,
    ch: &ChannelId,
    at: u64,
) -> Result<SaleCoefficientVersion, String> {
    pv_ok(store.sale_coefficient_at(ch, UnixMillis(at)).await)
}

async fn put_coeff(
    store: &PostgresPriceVersions,
    id: &str,
    ch: &str,
    r: DiscountRatio,
    at: u64,
) -> Result<SaleCoefficientVersion, String> {
    let row = coeff(id, ch, r, at);
    pv_ok(store.insert_sale_coefficient(row.clone()).await)?;
    Ok(row)
}

async fn coeff_err(store: &PostgresPriceVersions, ch: &ChannelId, at: u64, want: &str) {
    assert_err_code(store.sale_coefficient_at(ch, UnixMillis(at)).await, want);
}

#[test]
fn sale_coefficient_timeline_rejections_and_immutability() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let tbl = "channel_sale_coefficient_versions";
        assert_eq!(
            columns(store.pool(), tbl).await,
            "channel,denominator,effective_at,id,numerator,origin"
        );
        assert_eq!(data_types(store.pool(), tbl).await, "bigint,text");
        let (ch, other) = (ChannelId("qiniu".into()), ChannelId("other".into()));
        let k100 = put_coeff(&store, "k-100", "qiniu", ratio(1, 1), 100).await?;
        let k300 = put_coeff(&store, "k-300", "qiniu", ratio(95, 100), 300).await?;
        coeff_err(&store, &ch, 99, "none").await;
        for (at, want) in [(100, &k100), (299, &k100), (300, &k300), (10_000, &k300)] {
            assert_eq!(coeff_row(&store, &ch, at).await?, *want);
        }
        let k50 = put_coeff(&store, "k-50", "qiniu", ratio(98, 100), 50).await?;
        assert_eq!(coeff_row(&store, &ch, 50).await?, k50);
        coeff_err(&store, &other, 300, "none").await;
        let k_other = put_coeff(&store, "k-other", "other", ratio(9, 10), 100).await?;
        assert_eq!(coeff_row(&store, &other, 300).await?, k_other);
        assert_eq!(coeff_row(&store, &ch, 300).await?, k300);
        let mut no_origin = coeff("k-no-org", "qiniu", ratio(1, 1), 500);
        no_origin.origin = VersionOrigin(String::new());
        let before = count(store.pool(), tbl).await;
        for (expected, bad) in [
            ("duplicate", coeff("k-dup-at", "qiniu", ratio(9, 10), 100)),
            ("id", coeff("k-100", "qiniu", ratio(9, 10), 400)),
            ("empty", coeff("", "qiniu", ratio(1, 1), 500)),
            ("empty", coeff("k-no-ch", "", ratio(1, 1), 500)),
            ("empty", no_origin),
            ("zero", coeff("k-zero-den", "qiniu", ratio(1, 0), 500)),
        ] {
            assert_err_code(store.insert_sale_coefficient(bad).await, expected);
            assert_eq!(count(store.pool(), tbl).await, before);
        }
        let empty = ChannelId(String::new());
        coeff_err(&store, &empty, 100, "empty").await;
        coeff_err(&store, &ch, u64::MAX, "none").await;
        let k_zero = put_coeff(&store, "k-zero-num", "zero-ch", ratio(0, 10), 100).await?;
        assert_eq!(coeff_row(&store, &k_zero.channel, 100).await?, k_zero);
        reject_table(store.pool(), tbl, "k-100").await;
        assert_eq!(coeff_row(&store, &ch, 100).await?, k100);
        Ok(())
    })
}

#[test]
fn propose_selling_uses_stored_coefficient_and_no_discount_fallback() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cands = "selling_candidate_versions";
        let orig = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        let scaled = prices(Currency::Usd, 950_000_000, 190_000_000, 3_800_000_000);
        let off = official("o-100", 100, orig);
        let (ch, m) = (ChannelId("qiniu".into()), off.model.clone());
        pv_ok(store.insert_official(off).await)?;
        let d_ch = discount("d-ch-100", DiscountScope::Channel, 100, 9);
        pv_ok(store.insert_discount(d_ch).await)?;
        put_coeff(&store, "k-100", "qiniu", ratio(95, 100), 100).await?;
        let got = propose_at(&store, "qiniu", ratio(1, 1), 150, "cand-150").await?;
        let mut want = want_cand("cand-150", 150, scaled, "o-100", "d-ch-100");
        want.cost = prices(Currency::Usd, 900_000_000, 180_000_000, 3_600_000_000);
        assert_eq!(got, want);
        let read = pv_ok(store.candidate_at(&ch, &m, UnixMillis(150)).await)?;
        assert_eq!(read, want);
        put_coeff(&store, "k-300", "qiniu", ratio(1, 1), 300).await?;
        let got_full = propose_at(&store, "qiniu", ratio(1, 1), 350, "cand-350").await?;
        let mut want_full = want_cand("cand-350", 350, orig, "o-100", "d-ch-100");
        want_full.cost = want.cost;
        assert_eq!(got_full, want_full);
        let mut d_low = discount("d-low-100", DiscountScope::Channel, 100, 8);
        d_low.channel = ChannelId("low-ch".into());
        pv_ok(store.insert_discount(d_low).await)?;
        put_coeff(&store, "k-low-100", "low-ch", ratio(75, 100), 100).await?;
        put_coeff(&store, "k-nd-100", "nodisc-low", ratio(95, 100), 100).await?;
        let before = count(store.pool(), cands).await;
        for (chan, id) in [("low-ch", "cand-low"), ("nodisc-low", "cand-nd-low")] {
            let result = propose_at(&store, chan, ratio(1, 1), 150, id).await;
            assert!(matches!(
                result,
                Err(ProposeError::Calc(CalcError::BelowCost))
            ));
            assert_eq!(count(store.pool(), cands).await, before);
        }
        let got_dir = propose_at(&store, "direct", ratio(1, 1), 150, "cand-direct").await?;
        let direct = ChannelId("direct".into());
        let mut want_dir = want_cand("cand-direct", 150, orig, "o-100", "pricing:no-discount");
        want_dir.channel = direct.clone();
        assert_eq!(got_dir, want_dir);
        assert_eq!(count(store.pool(), cands).await, before + 1);
        let sell_res = store.selling_at(&direct, &m, UnixMillis(150)).await;
        assert_err_code(sell_res, "none");
        let trait_res = PriceVersions::selling_at(&store, &direct, &m, UnixMillis(150)).await;
        assert_err_code(trait_res, "none");
        let read_dir = pv_ok(store.candidate_at(&direct, &m, UnixMillis(150)).await)?;
        assert_eq!(read_dir, want_dir);
        Ok(())
    })
}

#[test]
fn propose_selling_uses_non_unit_param_coefficient_without_stored_row() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let orig = prices(Currency::Usd, 1_000, 101, 4_000);
        let off = official("o-100", 100, orig);
        let model = off.model.clone();
        pv_ok(store.insert_official(off).await)?;
        let direct = ChannelId("direct".into());
        let got_up = propose_at(&store, "direct", ratio(11, 10), 150, "cand-up").await?;
        let p_up = prices(Currency::Usd, 1_100, 112, 4_400);
        let mut want_up = want_cand("cand-up", 150, p_up, "o-100", NO_DISCOUNT_VERSION_ID);
        want_up.channel = direct.clone();
        want_up.cost = orig;
        assert_eq!(got_up, want_up);
        let read_up = pv_ok(store.candidate_at(&direct, &model, UnixMillis(150)).await)?;
        assert_eq!(read_up, want_up);
        let sell_up = store.selling_at(&direct, &model, UnixMillis(150)).await;
        assert_err_code(sell_up, "none");
        let d_ch = discount("d-ch-100", DiscountScope::Channel, 100, 9);
        let ch = d_ch.channel.clone();
        pv_ok(store.insert_discount(d_ch).await)?;
        let got_down = propose_at(&store, "qiniu", ratio(95, 100), 150, "cand-down").await?;
        let p_down = prices(Currency::Usd, 950, 96, 3_800);
        let mut want_down = want_cand("cand-down", 150, p_down, "o-100", "d-ch-100");
        want_down.cost = prices(Currency::Usd, 900, 91, 3_600);
        assert_eq!(got_down, want_down);
        let read_down = pv_ok(store.candidate_at(&ch, &model, UnixMillis(150)).await)?;
        assert_eq!(read_down, want_down);
        let sell_down = store.selling_at(&ch, &model, UnixMillis(150)).await;
        assert_err_code(sell_down, "none");
        let coeffs = count(store.pool(), "channel_sale_coefficient_versions").await;
        assert_eq!(coeffs, 0);
        assert_eq!(count(store.pool(), "selling_candidate_versions").await, 2);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 0);
        Ok(())
    })
}

#[test]
fn propose_selling_rejects_corrupt_mixed_currency_official_without_writing() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cands = "selling_candidate_versions";
        let row = official("o-mix", 100, prices(Currency::Usd, 1_000, 200, 4_000));
        pv_ok(store.insert_official(row).await)?;
        let disable = concat!(
            "ALTER TABLE official_price_versions ",
            "DISABLE TRIGGER official_price_versions_reject_update",
        );
        let drop_check = concat!(
            "ALTER TABLE official_price_versions ",
            "DROP CONSTRAINT official_price_versions_currency_same_check",
        );
        for sql in [disable, drop_check] {
            sqlx::query(sql).execute(store.pool()).await?;
        }
        let mix_out = concat!(
            "UPDATE official_price_versions ",
            "SET output_currency = 'CNY' WHERE id = 'o-mix'",
        );
        let mix_in = concat!(
            "UPDATE official_price_versions ",
            "SET input_currency = 'CNY', output_currency = 'USD' WHERE id = 'o-mix'",
        );
        for (sql, cid) in [(mix_out, "c-mix-out"), (mix_in, "c-mix-in")] {
            sqlx::query(sql).execute(store.pool()).await?;
            let result = propose_at(&store, "qiniu", ratio(1, 1), 150, cid).await;
            assert!(matches!(
                result,
                Err(ProposeError::Store(PriceVersionError::Storage(
                    StoreError::Corrupt
                )))
            ));
            assert_eq!(count(store.pool(), cands).await, 0);
        }
        assert_eq!(count(store.pool(), "selling_price_versions").await, 0);
        Ok(())
    })
}

#[test]
fn discount_marker_is_reserved_in_insert_and_database() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let tbl = "discount_versions";
        let m = DiscountScope::Model(ModelId("gpt-4o-mini".into()));
        for bad in [
            discount("pricing:no-discount", DiscountScope::Channel, 100, 9),
            discount("pricing:no-discount", m, 200, 8),
        ] {
            assert_err_code(store.insert_discount(bad.clone()).await, "reserved");
            let via_trait = PriceVersions::insert_discount(&store, bad).await;
            assert_err_code(via_trait, "reserved");
        }
        assert_eq!(count(store.pool(), tbl).await, 0);
        for (id, at) in [
            ("pricing:no-discount-2", 300),
            ("Pricing:no-discount", 400),
            (" pricing:no-discount", 500),
            ("pricing:no-discoun", 600),
        ] {
            let row = discount(id, DiscountScope::Channel, at, 9);
            pv_ok(store.insert_discount(row).await)?;
        }
        assert_eq!(count(store.pool(), tbl).await, 4);
        let raw = concat!(
            "INSERT INTO discount_versions (id, channel, scope_kind, scope_model, ",
            "numerator, denominator, effective_at, origin) ",
            "VALUES ('pricing:no-discount', 'qiniu', 'channel', '', 1, 1, 900, 'raw')",
        );
        let raw_res = sqlx::query(raw).execute(store.pool()).await;
        let Err(sqlx::Error::Database(db)) = raw_res else {
            panic!("expected database error, got {raw_res:?}");
        };
        assert_eq!(db.code().as_deref(), Some("23514"));
        let want_check = Some("discount_versions_id_reserved_check");
        assert_eq!(db.constraint(), want_check);
        assert_eq!(count(store.pool(), tbl).await, 4);
        Ok(())
    })
}

#[test]
fn discount_model_name_error_takes_precedence_over_reserved_id() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        for (model, want, at) in [("", "empty", 100), ("gpt\0-4o", "nul", 200)] {
            let scope = DiscountScope::Model(ModelId(model.into()));
            let bad = discount(NO_DISCOUNT_VERSION_ID, scope, at, 9);
            assert_err_code(store.insert_discount(bad.clone()).await, want);
            let via_trait = PriceVersions::insert_discount(&store, bad).await;
            assert_err_code(via_trait, want);
        }
        assert_eq!(count(store.pool(), "discount_versions").await, 0);
        Ok(())
    })
}

#[test]
fn decode_candidate_discount_tells_marker_from_real_ids() -> TestResult {
    assert_eq!(NO_DISCOUNT_VERSION_ID, "pricing:no-discount");
    let ver = |s: &str| CandidateDiscount::Version(DiscountVersionId(s.into()));
    for (raw, want) in [
        ("pricing:no-discount", CandidateDiscount::NoDiscount),
        ("d-ch-100", ver("d-ch-100")),
        ("pricing:no-discount-2", ver("pricing:no-discount-2")),
        ("Pricing:no-discount", ver("Pricing:no-discount")),
        (" pricing:no-discount", ver(" pricing:no-discount")),
        ("pricing:no-discount ", ver("pricing:no-discount ")),
        ("", ver("")),
    ] {
        let id = DiscountVersionId(raw.into());
        assert_eq!(decode_candidate_discount(&id), want);
    }
    run_pg(async {
        let store = fresh_store().await?;
        let orig = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        pv_ok(store.insert_official(official("o-100", 100, orig)).await)?;
        let c_none = propose_at(&store, "qiniu", ratio(1, 1), 120, "c-none").await?;
        let got_none = decode_candidate_discount(&c_none.discount);
        assert_eq!(got_none, CandidateDiscount::NoDiscount);
        let d_ch = discount("d-ch-100", DiscountScope::Channel, 100, 9);
        pv_ok(store.insert_discount(d_ch).await)?;
        let real = propose_at(&store, "qiniu", ratio(1, 1), 150, "c-real").await?;
        assert_eq!(decode_candidate_discount(&real.discount), ver("d-ch-100"));
        Ok(())
    })
}

#[test]
fn propose_selling_uses_the_model_or_channel_discount_ratio() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cands = "selling_candidate_versions";
        let orig = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        let scaled = prices(Currency::Usd, 850_000_000, 170_000_000, 3_400_000_000);
        let off = official("o-100", 100, orig);
        let mod_scope = DiscountScope::Model(off.model.clone());
        pv_ok(store.insert_official(off).await)?;
        for ch in [
            "pick-model",
            "pick-model-low",
            "chan-only-ok",
            "chan-only-low",
        ] {
            put_coeff(&store, &format!("k-{ch}"), ch, ratio(85, 100), 100).await?;
        }
        let ch_scope = DiscountScope::Channel;
        for (id, ch, scope, num) in [
            ("d-pm-ch", "pick-model", ch_scope.clone(), 9),
            ("d-pm-mod", "pick-model", mod_scope.clone(), 8),
            ("d-pml-ch", "pick-model-low", ch_scope.clone(), 8),
            ("d-pml-mod", "pick-model-low", mod_scope, 9),
            ("d-cok-ch", "chan-only-ok", ch_scope.clone(), 8),
            ("d-clow-ch", "chan-only-low", ch_scope, 9),
        ] {
            let mut row = discount(id, scope, 100, num);
            row.channel = ChannelId(ch.into());
            pv_ok(store.insert_discount(row).await)?;
        }
        let full = ratio(1, 1);
        for (ch, cid, disc, rows) in [
            ("pick-model", "c-pm", "d-pm-mod", 1),
            ("chan-only-ok", "c-cok", "d-cok-ch", 2),
        ] {
            let got = propose_at(&store, ch, full, 150, cid).await?;
            let mut want = want_cand(cid, 150, scaled, "o-100", disc);
            want.channel = ChannelId(ch.into());
            want.cost = prices(Currency::Usd, 800_000_000, 160_000_000, 3_200_000_000);
            assert_eq!(got, want);
            assert_eq!(count(store.pool(), cands).await, rows);
        }
        for (ch, cid) in [("pick-model-low", "c-pml"), ("chan-only-low", "c-clow")] {
            let result = propose_at(&store, ch, full, 150, cid).await;
            assert!(matches!(
                result,
                Err(ProposeError::Calc(CalcError::BelowCost))
            ));
            assert_eq!(count(store.pool(), cands).await, 2);
        }
        Ok(())
    })
}

#[test]
fn propose_selling_rejects_stored_zero_numerator_coefficient() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let orig = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        pv_ok(store.insert_official(official("o-100", 100, orig)).await)?;
        put_coeff(&store, "k-zero", "qiniu", ratio(0, 10), 100).await?;
        let result = propose_at(&store, "qiniu", ratio(1, 1), 150, "c-zero").await;
        assert!(matches!(
            result,
            Err(ProposeError::Calc(CalcError::ZeroNumerator))
        ));
        assert_eq!(count(store.pool(), "selling_candidate_versions").await, 0);
        Ok(())
    })
}

async fn put_sell(
    store: &PostgresPriceVersions,
    id: &str,
    ch: &str,
    model: &str,
    at: u64,
    p: TokenPrices,
) -> Result<SellingPriceVersion, String> {
    let row = SellingPriceVersion {
        channel: ChannelId(ch.into()),
        model: ModelId(model.into()),
        ..selling(id, at, p)
    };
    pv_ok(store.insert_selling(row.clone()).await)?;
    Ok(row)
}

type Seed = (
    PostgresPriceVersions,
    SellingPriceVersion,
    SellingPriceVersion,
);

async fn seed_price_drop() -> Result<Seed, Box<dyn std::error::Error>> {
    seed_price_drop_at(200).await
}

async fn seed_price_drop_at(at: u64) -> Result<Seed, Box<dyn std::error::Error>> {
    let store = fresh_store().await?;
    let (old, cand) = seed_price_drop_for(&store, "qiniu", at).await?;
    Ok((store, old, cand))
}

async fn seed_price_drop_for(
    store: &PostgresPriceVersions,
    ch: &str,
    at: u64,
) -> Result<(SellingPriceVersion, SellingPriceVersion), Box<dyn std::error::Error>> {
    let p0 = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
    let p1 = prices(Currency::Usd, 400_000_000, 80_000_000, 1_600_000_000);
    pv_ok(store.insert_official(official("o-100", 100, p0)).await)?;
    pv_ok(store.insert_official(official("o-150", 150, p1)).await)?;
    let mut old = selling("s-100", 100, p0);
    old.channel = ChannelId(ch.into());
    pv_ok(store.insert_selling(old.clone()).await)?;
    let cand_id = format!("c-{at}");
    let cand = propose_at(store, ch, ratio(1, 1), at, &cand_id).await?;
    Ok((old, cand))
}

fn assert_no_cand<T: std::fmt::Debug>(res: Result<T, PromoteError>) {
    let Err(PromoteError::Store(err)) = res else {
        panic!("expected Store error, got {res:?}");
    };
    assert_eq!(code(&err), "none");
}

#[test]
fn promote_candidate_auto_passes_and_the_table_lists_only_effective_prices() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::new(70)?);
        let u200 = UnixMillis(200);
        let got = store.promote_candidate(ch, m, u200, t).await?;
        assert_eq!(got, PromoteOutcome::Promoted(cand.clone()));
        assert_eq!(selling_row(&store, ch, m, 200).await, cand);
        assert_eq!(selling_row(&store, ch, m, 199).await, old);
        let disc = decode_candidate_discount(&cand.discount);
        assert_eq!(disc, CandidateDiscount::NoDiscount);
        assert_eq!(pv_ok(store.candidate_at(ch, m, u200).await)?, cand);
        let dir = propose_at(&store, "direct", ratio(1, 1), 200, "c-direct").await?;
        let first = store.promote_candidate(&dir.channel, m, u200, t).await?;
        assert_eq!(first, PromoteOutcome::Promoted(dir.clone()));
        assert_eq!(selling_row(&store, &dir.channel, m, 200).await, dir);
        Ok(())
    })
}

#[test]
fn promote_candidate_blocks_a_big_change_and_keeps_the_old_price() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::default());
        let u200 = UnixMillis(200);
        let got = store.promote_candidate(ch, m, u200, t).await?;
        let change = |kind, previous, current| BlockReason::PriceChange {
            kind,
            previous,
            current,
            threshold: t,
        };
        let want = vec![
            change(PriceKind::Input, 1_000_000_000, 400_000_000),
            change(PriceKind::CachedInput, 200_000_000, 80_000_000),
            change(PriceKind::Output, 4_000_000_000, 1_600_000_000),
        ];
        assert_eq!(got, PromoteOutcome::Blocked(want));
        assert_eq!(selling_row(&store, ch, m, 200).await, old);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        assert_eq!(pv_ok(store.candidate_at(ch, m, u200).await)?, cand);
        Ok(())
    })
}

#[test]
fn promote_candidate_rejects_non_exact_time() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::new(70)?);
        let later = UnixMillis(250);
        assert_eq!(pv_ok(store.candidate_at(ch, m, later).await)?, cand);
        assert_no_cand(store.promote_candidate(ch, m, later, t).await);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        assert_eq!(selling_row(&store, ch, m, 250).await, old);
        Ok(())
    })
}

#[test]
fn confirm_candidate_writes_a_blocked_price_from_the_confirmation_time() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::default());
        let (u200, u250, u300) = (UnixMillis(200), UnixMillis(250), UnixMillis(300));
        let blocked = store.promote_candidate(ch, m, u200, t).await?;
        assert!(matches!(blocked, PromoteOutcome::Blocked(_)));
        let p_new = prices(Currency::Usd, 400_000_000, 80_000_000, 1_600_000_000);
        let want = want_cand("c-200", 250, p_new, "o-150", "pricing:no-discount");
        assert_eq!(store.confirm_candidate(ch, m, u200, u250).await?, want);
        assert_eq!(selling_row(&store, ch, m, 249).await, old);
        assert_eq!(selling_row(&store, ch, m, 250).await, want);
        let other = propose_at(&store, "qiniu", ratio(1, 1), 210, "c-210").await?;
        assert_eq!(other.id, SellingPriceVersionId("c-210".into()));
        let dup_at = store.confirm_candidate(ch, m, UnixMillis(210), u250).await;
        assert!(matches!(
            dup_at,
            Err(PromoteError::Store(PriceVersionError::Rejected(
                PriceVersionRejection::DuplicateEffectiveAt
            )))
        ));
        assert_eq!(selling_row(&store, ch, m, 250).await, want);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        assert_no_cand(store.confirm_candidate(ch, m, u250, u300).await);
        Ok(())
    })
}

#[test]
fn confirm_candidate_preserves_a_real_discount_id() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let p0 = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        let p1 = prices(Currency::Usd, 400_000_000, 80_000_000, 1_600_000_000);
        pv_ok(store.insert_official(official("o-100", 100, p0)).await)?;
        pv_ok(store.insert_official(official("o-150", 150, p1)).await)?;
        let disc = discount("d-100", DiscountScope::Channel, 100, 8);
        pv_ok(store.insert_discount(disc).await)?;
        pv_ok(store.insert_selling(selling("s-100", 100, p0)).await)?;
        let cand = propose_at(&store, "qiniu", ratio(1, 1), 200, "c-200").await?;
        let disc_id = DiscountVersionId("d-100".into());
        assert_eq!(cand.discount, disc_id);
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::default());
        let (u200, u250) = (UnixMillis(200), UnixMillis(250));
        let blocked = store.promote_candidate(ch, m, u200, t).await?;
        assert!(matches!(blocked, PromoteOutcome::Blocked(_)));
        let mut want = want_cand("c-200", 250, p1, "o-150", "d-100");
        want.cost = prices(Currency::Usd, 320_000_000, 64_000_000, 1_280_000_000);
        let confirmed = store.confirm_candidate(ch, m, u200, u250).await?;
        assert_eq!(confirmed, want);
        let got_disc = decode_candidate_discount(&confirmed.discount);
        assert_eq!(got_disc, CandidateDiscount::Version(disc_id));
        assert_ne!(confirmed.discount.0, NO_DISCOUNT_VERSION_ID);
        assert_eq!(selling_row(&store, ch, m, 250).await, want);
        Ok(())
    })
}

#[test]
fn confirm_candidate_still_rejects_missing_or_zero_price() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let (u100, u300, u400) = (UnixMillis(100), UnixMillis(300), UnixMillis(400));
        assert_no_cand(store.confirm_candidate(&ch, &m, u100, u100).await);
        let z1 = selling("c-zero", 300, prices(Currency::Usd, 5, 3, 0));
        let z2 = selling("c-zero2", 400, prices(Currency::Usd, 0, 3, 0));
        pv_ok(store.insert_candidate(z1).await)?;
        pv_ok(store.insert_candidate(z2).await)?;
        let zero = |kind| BlockReason::ZeroPrice { kind };
        let zc = vec![zero(PriceKind::Output)];
        let zb = vec![zero(PriceKind::Input), zero(PriceKind::Output)];
        for (u, want) in [(u300, zc.clone()), (u400, zb)] {
            let res = store.confirm_candidate(&ch, &m, u, u).await;
            let Err(PromoteError::Rejected(reasons)) = res else {
                panic!("expected rejected, got {res:?}");
            };
            assert_eq!(reasons, want);
        }
        let t = ChangeThreshold::new(10_000)?;
        let p1 = store.promote_candidate(&ch, &m, u300, t).await?;
        assert_eq!(p1, PromoteOutcome::Blocked(zc));
        assert_eq!(count(store.pool(), "selling_price_versions").await, 0);
        Ok(())
    })
}

fn check(
    id: &str,
    at: u64,
    fetch: FetchStatus,
    mapping: MappingStatus,
    threshold: ChangeThreshold,
) -> CandidateCheck {
    CandidateCheck::new(
        id.into(),
        ChannelId("qiniu".into()),
        ModelId("gpt-4o-mini".into()),
        UnixMillis(at),
        fetch,
        mapping,
        threshold,
    )
}

fn alert_text(sink: WriteAlertSink<Vec<u8>>) -> Result<String, std::string::FromUtf8Error> {
    String::from_utf8(sink.into_inner())
}

#[test]
fn review_candidate_queues_a_price_change_and_alerts() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m) = (&cand.channel, &cand.model);
        let sink = WriteAlertSink::new(Vec::new());
        let input = check(
            "q-1",
            200,
            FetchStatus::Succeeded,
            MappingStatus::Mapped,
            ChangeThreshold::default(),
        );
        let got = store.review_candidate(&input, &sink).await?;
        let want = PendingConfirmation {
            id: "q-1".into(),
            channel: ChannelId("qiniu".into()),
            model: ModelId("gpt-4o-mini".into()),
            candidate_at: Some(UnixMillis(200)),
            created_at: UnixMillis(200),
            reasons: vec![
                "price_change:input".into(),
                "price_change:cached_input".into(),
                "price_change:output".into(),
            ],
        };
        assert_eq!(got, ReviewOutcome::Queued(want.clone()));
        assert_eq!(selling_row(&store, ch, m, 200).await, old);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        assert_eq!(pv_ok(store.pending_confirmations().await)?, vec![want]);
        reject_table(store.pool(), "pending_confirmations", "q-1").await;
        let dup = store.review_candidate(&input, &sink).await;
        let Err(PromoteError::Store(err)) = dup else {
            panic!("expected duplicate id error, got {dup:?}");
        };
        assert_eq!(code(&err), "id");
        assert_eq!(count(store.pool(), "pending_confirmations").await, 1);
        let line = concat!(
            "event=\"price_confirmation_pending\" id=\"q-1\" channel=\"qiniu\" ",
            "model=\"gpt-4o-mini\" at=200 candidate_at=200 ",
            "reasons=\"price_change:input,price_change:cached_input,price_change:output\"\n",
        );
        assert_eq!(alert_text(sink)?, line);
        let (u200, u250) = (UnixMillis(200), UnixMillis(250));
        let confirmed = store.confirm_candidate(ch, m, u200, u250).await?;
        assert_eq!(confirmed.effective_at, u250);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        Ok(())
    })
}

#[test]
fn review_candidate_queues_fetch_and_mapping_failures_and_keeps_the_old_price() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::new(70)?);
        let (ok_f, fail_f) = (FetchStatus::Succeeded, FetchStatus::Failed);
        let (mapped, unmapped) = (MappingStatus::Mapped, MappingStatus::Failed);
        let sink = WriteAlertSink::new(Vec::new());
        let c_fetch = check("q-2", 200, fail_f, mapped, t);
        let c_map = check("q-3", 200, ok_f, unmapped, t);
        let got_fetch = store.review_candidate(&c_fetch, &sink).await?;
        let got_map = store.review_candidate(&c_map, &sink).await?;
        let want_fetch = PendingConfirmation {
            id: "q-2".into(),
            channel: ChannelId("qiniu".into()),
            model: ModelId("gpt-4o-mini".into()),
            candidate_at: None,
            created_at: UnixMillis(200),
            reasons: vec!["fetch_failed".into()],
        };
        let want_map = PendingConfirmation {
            id: "q-3".into(),
            channel: ChannelId("qiniu".into()),
            model: ModelId("gpt-4o-mini".into()),
            candidate_at: None,
            created_at: UnixMillis(200),
            reasons: vec!["mapping_failed".into(), "missing_price".into()],
        };
        assert_eq!(got_fetch, ReviewOutcome::Queued(want_fetch.clone()));
        assert_eq!(got_map, ReviewOutcome::Queued(want_map.clone()));
        assert_eq!(selling_row(&store, ch, m, 200).await, old);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        let list = pv_ok(store.pending_confirmations().await)?;
        assert_eq!(list, vec![want_fetch, want_map]);
        let want_log = concat!(
            "event=\"price_confirmation_pending\" id=\"q-2\" channel=\"qiniu\" ",
            "model=\"gpt-4o-mini\" at=200 candidate_at=none reasons=\"fetch_failed\"\n",
            "event=\"price_confirmation_pending\" id=\"q-3\" channel=\"qiniu\" ",
            "model=\"gpt-4o-mini\" at=200 candidate_at=none ",
            "reasons=\"mapping_failed,missing_price\"\n",
        );
        assert_eq!(alert_text(sink)?, want_log);
        Ok(())
    })
}

#[test]
fn review_candidate_promotes_a_passing_candidate_and_does_not_queue() -> TestResult {
    run_pg(async {
        let (store, _, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::new(70)?);
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let sink = WriteAlertSink::new(Vec::new());
        let input = check("q-pass", 200, ok_f, mapped, t);
        let got = store.review_candidate(&input, &sink).await?;
        assert_eq!(got, ReviewOutcome::Promoted(cand.clone()));
        assert_eq!(selling_row(&store, ch, m, 200).await, cand);
        assert_eq!(pv_ok(store.pending_confirmations().await)?, Vec::new());
        assert_eq!(alert_text(sink)?, "");
        Ok(())
    })
}

#[test]
fn review_candidate_queues_missing_and_zero_price_and_confirm_still_rejects() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let c_miss = check("q-4", 500, ok_f, mapped, t);
        let got_miss = store.review_candidate(&c_miss, &sink).await?;
        let want_miss = PendingConfirmation {
            id: "q-4".into(),
            channel: ch.clone(),
            model: m.clone(),
            candidate_at: None,
            created_at: UnixMillis(500),
            reasons: vec!["missing_price".into()],
        };
        assert_eq!(got_miss, ReviewOutcome::Queued(want_miss.clone()));
        let zero = selling("c-zero", 300, prices(Currency::Usd, 5, 3, 0));
        pv_ok(store.insert_candidate(zero).await)?;
        let c_zero = check("q-5", 300, ok_f, mapped, t);
        let got_zero = store.review_candidate(&c_zero, &sink).await?;
        let want_zero = PendingConfirmation {
            id: "q-5".into(),
            channel: ch.clone(),
            model: m.clone(),
            candidate_at: Some(UnixMillis(300)),
            created_at: UnixMillis(300),
            reasons: vec!["zero_price:output".into()],
        };
        assert_eq!(got_zero, ReviewOutcome::Queued(want_zero.clone()));
        let u300 = UnixMillis(300);
        let res = store.confirm_candidate(&ch, &m, u300, u300).await;
        let Err(PromoteError::Rejected(reasons)) = res else {
            panic!("expected rejected, got {res:?}");
        };
        let want_reason = BlockReason::ZeroPrice {
            kind: PriceKind::Output,
        };
        assert_eq!(reasons, vec![want_reason]);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 0);
        let queued = pv_ok(store.pending_confirmations().await)?;
        assert_eq!(queued, vec![want_zero, want_miss]);
        let want_log = concat!(
            "event=\"price_confirmation_pending\" id=\"q-4\" channel=\"qiniu\" ",
            "model=\"gpt-4o-mini\" at=500 candidate_at=none reasons=\"missing_price\"\n",
            "event=\"price_confirmation_pending\" id=\"q-5\" channel=\"qiniu\" ",
            "model=\"gpt-4o-mini\" at=300 candidate_at=300 ",
            "reasons=\"zero_price:output\"\n",
        );
        assert_eq!(alert_text(sink)?, want_log);
        Ok(())
    })
}

#[test]
fn review_candidate_promotes_a_missing_cache_price_but_queues_a_vanished_one() -> TestResult {
    run_pg(async {
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let first = fresh_store().await?;
        let none = selling("c-none", 300, prices(Currency::Usd, 5, 0, 7));
        pv_ok(first.insert_candidate(none.clone()).await)?;
        let got = first
            .review_candidate(&check("q-1", 300, ok_f, mapped, t), &sink)
            .await?;
        assert_eq!(got, ReviewOutcome::Promoted(none));
        let (ch, m, u300) = (
            ChannelId("qiniu".into()),
            ModelId("gpt-4o-mini".into()),
            300,
        );
        let frozen = first.selling_snapshot(&ch, &m, UnixMillis(u300)).await?;
        assert_eq!(
            units(&frozen, &usage("gpt-4o-mini", 4_000_000, 1_000_000, 0)),
            Ok(25)
        );
        let second = fresh_store().await?;
        pv_ok(
            second
                .insert_selling(selling("s-100", 100, prices(Currency::Usd, 5, 3, 7)))
                .await,
        )?;
        let vanished = selling("c-200", 200, prices(Currency::Usd, 5, 0, 7));
        pv_ok(second.insert_candidate(vanished).await)?;
        let got = second
            .review_candidate(&check("q-2", 200, ok_f, mapped, t), &sink)
            .await?;
        let ReviewOutcome::Queued(queued) = got else {
            panic!("expected queued, got {got:?}");
        };
        assert_eq!(queued.reasons, vec!["zero_price:cached_input".to_string()]);
        let human = second
            .confirm_candidate(&ch, &m, UnixMillis(200), UnixMillis(200))
            .await?;
        assert_eq!(human.selling.cached_input.minor_units, 0);
        Ok(())
    })
}

#[test]
fn format_alert_escapes_logfmt_values_and_stays_one_line() {
    let entry = PendingConfirmation {
        id: "a\"b\\c".into(),
        channel: ChannelId("q\nx\r\ty".into()),
        model: ModelId("m\u{1}\u{7f}\u{85}好".into()),
        candidate_at: Some(UnixMillis(7)),
        created_at: UnixMillis(9),
        reasons: vec!["r\tz".into(), "k\u{2028}\u{2029}".into()],
    };
    let line = crate::format_alert(&entry);
    let want = concat!(
        "event=\"price_confirmation_pending\" id=\"a\\\"b\\\\c\" ",
        "channel=\"q\\nx\\r\\ty\" model=\"m\\u0001\\u007f\\u0085好\" ",
        "at=9 candidate_at=7 reasons=\"r\\tz,k\\u2028\\u2029\"",
    );
    assert_eq!(line, want);
    assert!(!line.contains('\n') && !line.contains('\r'));
    assert!(!line.contains('\u{2028}') && !line.contains('\u{2029}'));
    let no_cand = PendingConfirmation {
        candidate_at: None,
        ..entry
    };
    assert!(crate::format_alert(&no_cand).contains(" candidate_at=none "));
}

#[test]
fn review_candidate_queues_a_missing_price_when_only_an_earlier_candidate_exists() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let earlier = selling("c-100", 100, prices(Currency::Usd, 5, 3, 7));
        pv_ok(store.insert_candidate(earlier).await)?;
        let sink = WriteAlertSink::new(Vec::new());
        let input = check(
            "q-1",
            150,
            FetchStatus::Succeeded,
            MappingStatus::Mapped,
            ChangeThreshold::default(),
        );
        let got = store.review_candidate(&input, &sink).await?;
        let want = PendingConfirmation {
            id: "q-1".into(),
            channel: ChannelId("qiniu".into()),
            model: ModelId("gpt-4o-mini".into()),
            candidate_at: None,
            created_at: UnixMillis(150),
            reasons: vec!["missing_price".into()],
        };
        assert_eq!(got, ReviewOutcome::Queued(want.clone()));
        assert_eq!(count(store.pool(), "selling_price_versions").await, 0);
        assert_eq!(pv_ok(store.pending_confirmations().await)?, vec![want]);
        Ok(())
    })
}

#[test]
fn pending_reason_codes_have_no_comma_and_round_trip_through_the_queue() -> TestResult {
    run_pg(async {
        let t = ChangeThreshold::default();
        let mut all = vec![
            BlockReason::FetchFailed,
            BlockReason::MappingFailed,
            BlockReason::MissingPrice,
        ];
        for kind in [PriceKind::Input, PriceKind::CachedInput, PriceKind::Output] {
            all.extend([
                BlockReason::ZeroPrice { kind },
                BlockReason::CurrencyMismatch {
                    kind,
                    previous: Currency::Cny,
                    current: Currency::Usd,
                },
                BlockReason::ZeroPreviousPrice { kind, current: 5 },
                BlockReason::PriceChange {
                    kind,
                    previous: 1,
                    current: 2,
                    threshold: t,
                },
                BlockReason::PriceChangeOverflow {
                    kind,
                    previous: u64::MAX,
                    current: 1,
                    threshold: t,
                },
            ]);
        }
        let codes: Vec<String> = all.iter().map(BlockReason::code).collect();
        assert_eq!(codes.len(), 18);
        assert!(codes.iter().all(|c| !c.contains(',')));
        let unique: std::collections::BTreeSet<_> = codes.iter().collect();
        assert_eq!(unique.len(), codes.len());
        let store = fresh_store().await?;
        let entry = PendingConfirmation {
            id: "r-1".into(),
            channel: ChannelId("qiniu".into()),
            model: ModelId("gpt-4o-mini".into()),
            candidate_at: Some(UnixMillis(100)),
            created_at: UnixMillis(100),
            reasons: codes.clone(),
        };
        pv_ok(store.insert_pending(&entry).await)?;
        let list = pv_ok(store.pending_confirmations().await)?;
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].reasons, codes);
        Ok(())
    })
}

#[test]
fn review_candidate_is_idempotent_for_a_repeated_candidate_check() -> TestResult {
    run_pg(async {
        let (store, _, cand) = seed_price_drop().await?;
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let c1 = check("q-1", 200, ok_f, mapped, t);
        let first_res = store.review_candidate(&c1, &sink).await?;
        let ReviewOutcome::Queued(first) = first_res else {
            panic!("expected queued, got {first_res:?}");
        };
        assert_eq!(first.id, "q-1");
        let c2 = check("q-2", 200, ok_f, mapped, t);
        let second_res = store.review_candidate(&c2, &sink).await?;
        assert_eq!(second_res, ReviewOutcome::Queued(first));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 1);
        assert_eq!(alert_text(sink)?.lines().count(), 1);
        let sink2 = WriteAlertSink::new(Vec::new());
        let c300 = selling("c-300", 300, cand.selling);
        pv_ok(store.insert_candidate(c300).await)?;
        let c3 = check("q-3", 300, ok_f, mapped, t);
        let third_res = store.review_candidate(&c3, &sink2).await?;
        let ReviewOutcome::Queued(third) = third_res else {
            panic!("expected queued for later candidate, got {third_res:?}");
        };
        assert_eq!(third.id, "q-3");
        assert_eq!(count(store.pool(), "pending_confirmations").await, 2);
        let other_cand = SellingPriceVersion {
            model: ModelId("gpt-4o".into()),
            ..selling("c-other", 200, prices(Currency::Usd, 0, 3, 7))
        };
        pv_ok(store.insert_candidate(other_cand).await)?;
        let other_in = CandidateCheck::new(
            "q-4".into(),
            ChannelId("qiniu".into()),
            ModelId("gpt-4o".into()),
            UnixMillis(200),
            ok_f,
            mapped,
            t,
        );
        let other_res = store.review_candidate(&other_in, &sink2).await?;
        let ReviewOutcome::Queued(other) = other_res else {
            panic!("expected queued for other model, got {other_res:?}");
        };
        assert_eq!(other.id, "q-4");
        assert_eq!(count(store.pool(), "pending_confirmations").await, 3);
        let other_ch_cand = SellingPriceVersion {
            channel: ChannelId("other".into()),
            ..selling("c-ch", 200, prices(Currency::Usd, 0, 3, 7))
        };
        pv_ok(store.insert_candidate(other_ch_cand).await)?;
        let other_ch_in = CandidateCheck::new(
            "q-5".into(),
            ChannelId("other".into()),
            ModelId("gpt-4o-mini".into()),
            UnixMillis(200),
            ok_f,
            mapped,
            t,
        );
        let other_ch_res = store.review_candidate(&other_ch_in, &sink2).await?;
        let ReviewOutcome::Queued(other_ch) = other_ch_res else {
            panic!("expected queued for other channel, got {other_ch_res:?}");
        };
        assert_eq!(other_ch.id, "q-5");
        assert_eq!(count(store.pool(), "pending_confirmations").await, 4);
        assert_eq!(alert_text(sink2)?.lines().count(), 3);
        Ok(())
    })
}

#[test]
fn review_candidate_rejects_a_reused_id_before_deduplicating() -> TestResult {
    run_pg(async {
        let (store, _, cand) = seed_price_drop().await?;
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let c1 = check("q-1", 200, ok_f, mapped, t);
        let r1 = store.review_candidate(&c1, &sink).await?;
        let ReviewOutcome::Queued(first) = r1 else {
            panic!("expected queued, got {r1:?}");
        };
        assert_eq!(first.id, "q-1");
        let c300 = selling("c-300", 300, cand.selling);
        pv_ok(store.insert_candidate(c300).await)?;
        let c2 = check("q-2", 300, ok_f, mapped, t);
        let r2 = store.review_candidate(&c2, &sink).await?;
        let ReviewOutcome::Queued(second) = r2 else {
            panic!("expected queued, got {r2:?}");
        };
        assert_eq!(second.id, "q-2");
        let bad_cases = [
            (check("q-2", 200, ok_f, mapped, t), "id"),
            (check("q-1", 300, ok_f, mapped, t), "id"),
            (check("", 200, ok_f, mapped, t), "empty"),
            (check("q-\u{0}x", 200, ok_f, mapped, t), "nul"),
        ];
        for (input, expected) in bad_cases {
            let got = store.review_candidate(&input, &sink).await;
            let Err(PromoteError::Store(err)) = got else {
                panic!("expected {expected} error, got {got:?}");
            };
            assert_eq!(code(&err), expected);
        }
        assert_eq!(count(store.pool(), "pending_confirmations").await, 2);
        assert_eq!(alert_text(sink)?.lines().count(), 2);
        Ok(())
    })
}

#[test]
fn review_candidate_rechecking_a_promoted_candidate_returns_the_same_version() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let p = prices(Currency::Usd, 5, 3, 7);
        pv_ok(store.insert_candidate(selling("c-100", 100, p)).await)?;
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let c1 = check("q-1", 100, ok_f, mapped, t);
        let first_res = store.review_candidate(&c1, &sink).await?;
        let ReviewOutcome::Promoted(first) = first_res else {
            panic!("expected promoted, got {first_res:?}");
        };
        let c2 = check("q-2", 100, ok_f, mapped, t);
        let second_res = store.review_candidate(&c2, &sink).await?;
        assert_eq!(second_res, ReviewOutcome::Promoted(first));
        assert_eq!(pv_ok(store.pending_confirmations().await)?, Vec::new());
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        let existing = selling("s-200", 200, p);
        pv_ok(store.insert_selling(existing).await)?;
        pv_ok(store.insert_candidate(selling("c-200", 200, p)).await)?;
        let c3 = check("q-3", 200, ok_f, mapped, t);
        let got = store.review_candidate(&c3, &sink).await;
        let Err(PromoteError::Store(err)) = got else {
            panic!("expected duplicate effective_at error, got {got:?}");
        };
        assert_eq!(code(&err), "duplicate");
        assert_eq!(pv_ok(store.pending_confirmations().await)?, Vec::new());
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        Ok(())
    })
}

#[test]
fn review_candidate_keeps_the_error_when_the_candidate_id_is_used_at_another_time() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let p = prices(Currency::Usd, 5, 3, 7);
        pv_ok(store.insert_candidate(selling("c-100", 100, p)).await)?;
        pv_ok(store.insert_selling(selling("c-100", 50, p)).await)?;
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let input = check("q-1", 100, ok_f, mapped, t);
        let got = store.review_candidate(&input, &sink).await;
        let Err(PromoteError::Store(err)) = got else {
            panic!("expected duplicate id error, got {got:?}");
        };
        assert_eq!(code(&err), "id");
        assert_eq!(pv_ok(store.pending_confirmations().await)?, Vec::new());
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        Ok(())
    })
}

#[test]
fn review_candidate_keeps_the_error_when_a_same_id_and_time_row_differs_in_price() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let live = selling("c-100", 100, prices(Currency::Usd, 100, 50, 200));
        let candidate = selling("c-100", 100, prices(Currency::Usd, 110, 50, 200));
        let (ch, m) = (&live.channel, &live.model);
        pv_ok(store.insert_candidate(candidate).await)?;
        pv_ok(store.insert_selling(live.clone()).await)?;
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let sink = WriteAlertSink::new(Vec::new());
        let input = check("q-1", 100, ok_f, mapped, t);
        let got = store.review_candidate(&input, &sink).await;
        let Err(PromoteError::Store(err)) = got else {
            panic!("expected insert conflict error, got {got:?}");
        };
        assert!(matches!(code(&err), "id" | "duplicate"));
        assert_eq!(pv_ok(store.pending_confirmations().await)?, Vec::new());
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        assert_eq!(selling_row(&store, ch, m, 100).await, live);
        assert_eq!(alert_text(sink)?, "");
        Ok(())
    })
}

fn usage(model: &str, input: u64, cached: u64, output: u64) -> ModelUsage {
    ModelUsage {
        model: ModelId(model.into()),
        tokens: TokenUsage {
            input_tokens: input,
            cached_input_tokens: cached,
            output_tokens: output,
        },
    }
}

fn snap(prices: TokenPrices) -> Result<SellingSnapshot, SnapshotError> {
    SellingSnapshot::new(selling("s-1", 100, prices))
}

fn units(snapshot: &SellingSnapshot, usage: &ModelUsage) -> Result<u64, SnapshotPriceError> {
    snapshot.price(usage).map(|money| money.minor_units)
}

fn is_price_source_ready<T>()
where
    T: Pricing<Usage = ModelUsage, Error: Send> + Quoted + Send + 'static,
{
}

#[test]
fn snapshot_prices_match_the_known_vectors() -> TestResult {
    let p = prices(Currency::Usd, 150_000_000, 75_000_000, 600_000_000);
    let s = snap(p)?;
    let first = s.price(&usage("gpt-4o-mini", 19, 0, 816))?;
    assert_eq!(first.currency, Currency::Usd);
    assert_eq!(first.minor_units, 492_450);
    assert_eq!(units(&s, &usage("gpt-4o-mini", 40, 60, 0)), Ok(10_500));
    assert_eq!(units(&s, &usage("gpt-4o-mini", 0, 0, 0)), Ok(0));
    Ok(())
}

#[test]
fn snapshot_without_a_cache_price_bills_cached_tokens_at_the_input_price() -> TestResult {
    let without = snap(prices(Currency::Usd, 150_000_000, 0, 600_000_000))?;
    let with = snap(prices(Currency::Usd, 150_000_000, 150_000_000, 600_000_000))?;
    for use_case in [
        usage("gpt-4o-mini", 40, 60, 0),
        usage("gpt-4o-mini", 3, 7, 5),
    ] {
        assert_eq!(units(&without, &use_case), units(&with, &use_case));
    }
    assert_eq!(
        units(&without, &usage("gpt-4o-mini", 40, 60, 0)),
        Ok(15_000)
    );
    Ok(())
}

#[test]
fn snapshot_without_a_cache_price_rounds_up_once_for_the_whole_amount() -> TestResult {
    let s = snap(prices(Currency::Usd, 500_000, 0, 1))?;
    assert_eq!(units(&s, &usage("gpt-4o-mini", 1, 1, 0)), Ok(1));
    assert_eq!(units(&s, &usage("gpt-4o-mini", 0, 1, 0)), Ok(1));
    assert_eq!(units(&s, &usage("gpt-4o-mini", 1, 2, 0)), Ok(2));
    Ok(())
}

#[test]
fn snapshot_rounds_up_once_for_the_whole_amount() -> TestResult {
    let s = snap(prices(Currency::Usd, 500_000, 500_000, 1))?;
    assert_eq!(units(&s, &usage("gpt-4o-mini", 1, 1, 0)), Ok(1));
    assert_eq!(units(&s, &usage("gpt-4o-mini", 1, 0, 0)), Ok(1));
    assert_eq!(units(&s, &usage("gpt-4o-mini", 0, 0, 1)), Ok(1));
    Ok(())
}

#[test]
fn snapshot_rejects_a_model_mismatch_and_overflow() -> TestResult {
    let max = snap(prices(Currency::Usd, u64::MAX, u64::MAX, u64::MAX))?;
    let mismatch = Err(SnapshotPriceError::ModelMismatch);
    let overflow = Err(SnapshotPriceError::Overflow);
    assert_eq!(units(&max, &usage("gpt-4o", 1, 0, 0)), mismatch);
    assert_eq!(units(&max, &usage("GPT-4O-MINI", 1, 0, 0)), mismatch);
    let one_max = usage("gpt-4o-mini", u64::MAX, 0, 0);
    assert_eq!(units(&max, &one_max), overflow);
    let all_max = usage("gpt-4o-mini", u64::MAX, u64::MAX, u64::MAX);
    assert_eq!(units(&max, &all_max), overflow);
    let in_out = usage("gpt-4o-mini", u64::MAX, 0, u64::MAX);
    assert_eq!(units(&max, &in_out), overflow);
    let add_in_cached = usage("gpt-4o-mini", u64::MAX, 3, 0);
    assert_eq!(units(&max, &add_in_cached), overflow);
    let add_with_output = usage("gpt-4o-mini", u64::MAX, 0, 3);
    assert_eq!(units(&max, &add_with_output), overflow);
    Ok(())
}

#[test]
fn snapshot_rejects_zero_and_non_usd_prices_and_cached_above_input() -> TestResult {
    use pricing_guard::PriceKind::{CachedInput, Input, Output};

    use crate::SnapshotError::{CachedAboveInput, NotUsd, ZeroPrice};

    let usd = |minor_units| Money {
        currency: Currency::Usd,
        minor_units,
    };
    let cny = |minor_units| Money {
        currency: Currency::Cny,
        minor_units,
    };
    let tp = |input, cached_input, output| TokenPrices {
        input,
        cached_input,
        output,
    };
    let z_in = snap(prices(Currency::Usd, 0, 5, 7));
    assert!(matches!(z_in, Err(ZeroPrice(Input))));
    let no_cache = snap(prices(Currency::Usd, 9, 0, 7))?;
    assert_eq!(no_cache.version().selling.cached_input.minor_units, 0);
    let z_out = snap(prices(Currency::Usd, 9, 5, 0));
    assert!(matches!(z_out, Err(ZeroPrice(Output))));
    let z_in_ca = snap(prices(Currency::Usd, 0, 0, 7));
    assert!(matches!(z_in_ca, Err(ZeroPrice(Input))));
    let z_ca_out = snap(prices(Currency::Usd, 9, 0, 0));
    assert!(matches!(z_ca_out, Err(ZeroPrice(Output))));
    let n_in = snap(tp(cny(9), usd(5), usd(7)));
    assert!(matches!(n_in, Err(NotUsd(Input))));
    let n_ca = snap(tp(usd(9), cny(5), usd(7)));
    assert!(matches!(n_ca, Err(NotUsd(CachedInput))));
    let n_out = snap(tp(usd(9), usd(5), cny(7)));
    assert!(matches!(n_out, Err(NotUsd(Output))));
    let cny_zero = snap(tp(usd(9), cny(0), usd(7)));
    assert!(matches!(cny_zero, Err(NotUsd(CachedInput))));
    let above = snap(prices(Currency::Usd, 5, 6, 7));
    assert!(matches!(above, Err(CachedAboveInput)));
    let equal = snap(prices(Currency::Usd, 5, 5, 7))?;
    assert_eq!(equal.version().selling.cached_input.minor_units, 5);
    Ok(())
}

#[test]
fn snapshot_exposes_the_frozen_version_and_is_send_static() -> TestResult {
    let mut want = selling("s-1", 100, prices(Currency::Usd, 9, 5, 7));
    want.cost = prices(Currency::Usd, 8, 4, 6);
    let snapshot = SellingSnapshot::new(want.clone())?;
    assert_eq!(snapshot.version().id.0, "s-1");
    assert_eq!(snapshot.version(), &want);
    assert_eq!(Quoted::version(&snapshot), &want);
    assert_eq!(
        units(&snapshot, &usage("gpt-4o-mini", 1_000_000, 0, 0)),
        Ok(9)
    );
    is_price_source_ready::<SellingSnapshot>();
    Ok(())
}

#[test]
fn selling_snapshot_freezes_the_price_in_effect_at_request_time() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let p1 = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        let p2 = prices(Currency::Usd, 400_000_000, 80_000_000, 1_600_000_000);
        let p3 = prices(Currency::Usd, 2_000_000_000, 400_000_000, 8_000_000_000);
        pv_ok(store.insert_selling(selling("s-100", 100, p1)).await)?;
        pv_ok(store.insert_selling(selling("s-200", 200, p2)).await)?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let s150 = store.selling_snapshot(&ch, &m, UnixMillis(150)).await?;
        let s199 = store.selling_snapshot(&ch, &m, UnixMillis(199)).await?;
        let s200 = store.selling_snapshot(&ch, &m, UnixMillis(200)).await?;
        let s300 = store.selling_snapshot(&ch, &m, UnixMillis(300)).await?;
        assert_eq!(s150.version().id.0, "s-100");
        assert_eq!(s199.version().id.0, "s-100");
        assert_eq!(s200.version().id.0, "s-200");
        assert_eq!(s300.version().id.0, "s-200");
        let base = usage("gpt-4o-mini", 1_000, 0, 500);
        let with_cached = usage("gpt-4o-mini", 1_000, 2_000, 500);
        assert_eq!(units(&s150, &base), Ok(3_000_000));
        assert_eq!(units(&s200, &base), Ok(1_200_000));
        assert_eq!(units(&s150, &with_cached), Ok(3_400_000));
        let old250 = store.selling_snapshot(&ch, &m, UnixMillis(250)).await?;
        assert_eq!(old250.version().id.0, "s-200");
        pv_ok(store.insert_selling(selling("s-300", 300, p3)).await)?;
        assert_eq!(old250.version().id.0, "s-200");
        assert_eq!(units(&old250, &base), Ok(1_200_000));
        let new300 = store.selling_snapshot(&ch, &m, UnixMillis(300)).await?;
        assert_eq!(new300.version().id.0, "s-300");
        assert_eq!(units(&new300, &base), Ok(6_000_000));
        let again250 = store.selling_snapshot(&ch, &m, UnixMillis(250)).await?;
        assert_eq!(again250.version().id.0, "s-200");
        let other_ch = ChannelId("other".into());
        let other_m = ModelId("gpt-4o".into());
        let wrong_channel = store.selling_snapshot(&other_ch, &m, UnixMillis(300)).await;
        assert!(matches!(wrong_channel, Err(SnapshotError::NoPrice)));
        let wrong_model = store.selling_snapshot(&ch, &other_m, UnixMillis(300)).await;
        assert!(matches!(wrong_model, Err(SnapshotError::NoPrice)));
        Ok(())
    })
}

#[test]
fn selling_snapshot_never_reads_candidates_until_they_are_promoted() -> TestResult {
    run_pg(async {
        let (store, _, cand) = seed_price_drop().await?;
        let (ch, m, u200) = (&cand.channel, &cand.model, UnixMillis(200));
        let req = usage("gpt-4o-mini", 1_000, 0, 500);
        let before = store.selling_snapshot(ch, m, u200).await?;
        assert_eq!(before.version().id.0, "s-100");
        assert_eq!(units(&before, &req), Ok(3_000_000));
        let default_t = ChangeThreshold::default();
        let blocked = store.promote_candidate(ch, m, u200, default_t).await?;
        assert!(matches!(blocked, PromoteOutcome::Blocked(_)));
        let still_old = store.selling_snapshot(ch, m, u200).await?;
        assert_eq!(still_old.version().id.0, "s-100");
        let wide_t = ChangeThreshold::new(70)?;
        let promoted = store.promote_candidate(ch, m, u200, wide_t).await?;
        assert_eq!(promoted, PromoteOutcome::Promoted(cand.clone()));
        let after = store.selling_snapshot(ch, m, u200).await?;
        assert_eq!(after.version().id.0, "c-200");
        assert_eq!(units(&after, &req), Ok(1_200_000));
        Ok(())
    })
}

#[test]
fn selling_snapshot_rejects_missing_zero_and_non_usd_prices() -> TestResult {
    use pricing_guard::PriceKind::{Input, Output};

    use crate::SnapshotError::{NoPrice, NotUsd, Store, ZeroPrice};

    run_pg(async {
        let store = fresh_store().await?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let u100 = UnixMillis(100);
        let missing = store.selling_snapshot(&ch, &m, u100).await;
        assert!(matches!(missing, Err(NoPrice)));
        let cand = selling("c-100", 100, prices(Currency::Usd, 5, 3, 7));
        pv_ok(store.insert_candidate(cand).await)?;
        let only_cand = store.selling_snapshot(&ch, &m, u100).await;
        assert!(matches!(only_cand, Err(NoPrice)));
        let zero = selling("s-zero", 100, prices(Currency::Usd, 5, 3, 0));
        pv_ok(store.insert_selling(zero).await)?;
        let got_zero = store.selling_snapshot(&ch, &m, u100).await;
        assert!(matches!(got_zero, Err(ZeroPrice(Output))));
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);

        let cny_store = fresh_store().await?;
        let cny = selling("s-cny", 100, prices(Currency::Cny, 5, 3, 7));
        pv_ok(cny_store.insert_selling(cny).await)?;
        let got_cny = cny_store.selling_snapshot(&ch, &m, u100).await;
        assert!(matches!(got_cny, Err(NotUsd(Input))));
        let empty = ChannelId(String::new());
        let bad = cny_store.selling_snapshot(&empty, &m, u100).await;
        let Err(Store(err)) = bad else {
            panic!("expected store error, got {bad:?}");
        };
        assert_eq!(code(&err), "empty");
        Ok(())
    })
}

#[test]
fn selling_snapshot_maps_unreadable_inputs_to_no_price() -> TestResult {
    use crate::SnapshotError::{NoPrice, Store};

    run_pg(async {
        let store = fresh_store().await?;
        store.pool().close().await;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let (ech, em) = (ChannelId(String::new()), ModelId(String::new()));
        let (nch, nm) = (ChannelId("q\0x".into()), ModelId("g\0x".into()));
        let (u100, umax) = (UnixMillis(100), UnixMillis(u64::MAX));
        for (c, model, at) in [
            (&nch, &m, u100),
            (&ch, &nm, u100),
            (&ech, &nm, u100),
            (&nch, &em, u100),
            (&nch, &nm, u100),
            (&ech, &em, u100),
            (&ch, &m, umax),
            (&ch, &m, UnixMillis(above_i64())),
        ] {
            let got = store.selling_snapshot(c, model, at).await;
            assert!(matches!(got, Err(NoPrice)));
        }
        for (c, model, at) in [(&ech, &m, u100), (&ech, &m, umax), (&ch, &em, u100)] {
            let got = store.selling_snapshot(c, model, at).await;
            let Err(Store(err)) = got else {
                panic!("expected store error, got {got:?}");
            };
            assert_eq!(code(&err), "empty");
        }
        Ok(())
    })
}

#[test]
fn selling_table_lists_the_latest_effective_price_per_model_in_byte_order() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        for sql in [
            "CREATE COLLATION en_us (provider = icu, locale = 'en-US')",
            "ALTER TABLE selling_price_versions ALTER COLUMN model TYPE TEXT COLLATE en_us",
        ] {
            sqlx::query(sql).execute(store.pool()).await?;
        }
        let p1 = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
        let p2 = prices(Currency::Usd, 800_000_000, 160_000_000, 3_200_000_000);
        let p3 = prices(Currency::Usd, 400_000_000, 80_000_000, 1_600_000_000);
        let b1 = put_sell(&store, "s-b1", "qiniu", "gpt-b", 100, p1).await?;
        let b2 = put_sell(&store, "s-b2", "qiniu", "gpt-b", 200, p2).await?;
        let b3 = put_sell(&store, "s-b3", "qiniu", "gpt-b", 300, p3).await?;
        let a1 = put_sell(&store, "s-a1", "qiniu", "gpt-a", 150, p1).await?;
        let z1 = put_sell(&store, "s-z1", "qiniu", "Zeta", 250, p1).await?;
        let oa = put_sell(&store, "s-oa", "other", "gpt-a", 120, p3).await?;
        let oc = put_sell(&store, "s-oc", "other", "gpt-c", 100, p1).await?;
        let q = ChannelId("qiniu".into());
        let (u250, u300) = (UnixMillis(250), UnixMillis(300));
        let t250 = pv_ok(store.selling_table_at(&q, u250).await)?;
        assert_eq!(t250, [z1.clone(), a1.clone(), b2.clone()]);
        let raw_sql = concat!(
            "SELECT DISTINCT ON (model) model FROM selling_price_versions ",
            "WHERE channel = $1 AND effective_at <= $2 ",
            "ORDER BY model, effective_at DESC",
        );
        let raw_order: Vec<String> = sqlx::query_scalar(raw_sql)
            .bind("qiniu")
            .bind(250_i64)
            .fetch_all(store.pool())
            .await?;
        assert_eq!(raw_order, ["gpt-a", "gpt-b", "Zeta"]);
        let t200 = pv_ok(store.selling_table_at(&q, UnixMillis(200)).await)?;
        assert_eq!(t200, [a1.clone(), b2]);
        let t100 = pv_ok(store.selling_table_at(&q, UnixMillis(100)).await)?;
        assert_eq!(t100, [b1]);
        let t300 = pv_ok(store.selling_table_at(&q, u300).await)?;
        assert_eq!(t300, [z1, a1, b3]);
        let t99 = pv_ok(store.selling_table_at(&q, UnixMillis(99)).await)?;
        assert_eq!(t99, Vec::new());
        let other = ChannelId("other".into());
        let to = pv_ok(store.selling_table_at(&other, u300).await)?;
        assert_eq!(to, [oa, oc]);
        let none = ChannelId("none".into());
        let tn = pv_ok(store.selling_table_at(&none, u300).await)?;
        assert_eq!(tn, Vec::new());
        for row in &t250 {
            let got = pv_ok(store.selling_at(&row.channel, &row.model, u250).await)?;
            assert_eq!(&got, row);
        }
        assert_eq!(scalar(store.pool(), "SHOW server_encoding").await, "UTF8");
        let zh = put_sell(&store, "s-zh", "qiniu", "模型", 250, p1).await?;
        let utf8 = pv_ok(store.selling_table_at(&q, u250).await)?;
        let mut expected = t250;
        expected.push(zh);
        assert_eq!(utf8, expected);
        let names: Vec<&str> = utf8.iter().map(|r| r.model.0.as_str()).collect();
        let mut by_rust = names.clone();
        by_rust.sort_unstable();
        assert_eq!(names, by_rust);
        Ok(())
    })
}

#[test]
fn selling_table_never_lists_candidates_until_they_are_promoted() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m, t) = (&cand.channel, &cand.model, ChangeThreshold::default());
        let (u200, u249, u250) = (UnixMillis(200), UnixMillis(249), UnixMillis(250));
        let blocked = store.promote_candidate(ch, m, u200, t).await?;
        assert!(matches!(blocked, PromoteOutcome::Blocked(_)));
        let t200 = pv_ok(store.selling_table_at(ch, u200).await)?;
        assert_eq!(t200, std::slice::from_ref(&old));
        let confirmed = store.confirm_candidate(ch, m, u200, u250).await?;
        let t249 = pv_ok(store.selling_table_at(ch, u249).await)?;
        assert_eq!(t249, std::slice::from_ref(&old));
        let t250 = pv_ok(store.selling_table_at(ch, u250).await)?;
        assert_eq!(t250, std::slice::from_ref(&confirmed));
        Ok(())
    })
}

#[test]
fn selling_table_rejects_bad_keys_and_times() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let empty = ChannelId(String::new());
        let nul = ChannelId("q\0x".into());
        let ok = ChannelId("qiniu".into());
        let u100 = UnixMillis(100);
        let over = UnixMillis(above_i64());
        assert_err_code(store.selling_table_at(&empty, u100).await, "empty");
        assert_err_code(store.selling_table_at(&empty, over).await, "empty");
        assert_err_code(store.selling_table_at(&nul, u100).await, "none");
        assert_err_code(store.selling_table_at(&ok, over).await, "none");
        Ok(())
    })
}

fn qiniu() -> ChannelId {
    ChannelId("qiniu".into())
}
fn mid(name: &str) -> ModelId {
    ModelId(name.into())
}
fn mids(names: &[&str]) -> Vec<ModelId> {
    names.iter().map(|name| mid(name)).collect()
}
fn nz(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).expect("nonzero")
}
fn cand(model: &str, official: &str, tokens: u64) -> ListingCandidate {
    ListingCandidate::new(mid(model), mid(official), nz(tokens))
}
fn c4k(model: &str) -> ListingCandidate {
    cand(model, model, 4096)
}
fn chg(model: &str, action: ListingAction, tokens: u64) -> ListingChange {
    ListingChange {
        model: mid(model),
        action,
        max_output_tokens: nz(tokens),
    }
}
fn skp(model: &str, reason: SkipReason) -> SkippedModel {
    SkippedModel {
        model: mid(model),
        reason,
    }
}
fn cat_entry(model: &str, action: ListingAction, tokens: u64, at: u64) -> CatalogEntry {
    CatalogEntry {
        channel: qiniu(),
        model: mid(model),
        action,
        max_output_tokens: nz(tokens),
        at: UnixMillis(at),
    }
}
fn std_prices() -> TokenPrices {
    prices(Currency::Usd, 150_000_000, 75_000_000, 600_000_000)
}
async fn put_price(
    store: &PostgresPriceVersions,
    model: &str,
    id: &str,
    at: u64,
    prices: TokenPrices,
) -> Result<(), String> {
    let row = SellingPriceVersion {
        model: mid(model),
        ..selling(id, at, prices)
    };
    pv_ok(store.insert_selling(row).await)
}

struct FakeCatalog {
    rows: std::sync::Mutex<Vec<CatalogEntry>>,
    fail_on: Option<&'static str>,
}
impl FakeCatalog {
    fn new(fail_on: Option<&'static str>) -> Self {
        Self {
            rows: std::sync::Mutex::new(Vec::new()),
            fail_on,
        }
    }
    fn callable(&self, model: &str) -> bool {
        let rows = self.rows.lock().expect("lock");
        rows.iter()
            .rev()
            .find(|entry| entry.model.0 == model)
            .is_some_and(|entry| entry.action == ListingAction::Listed)
    }
    fn writes(&self) -> usize {
        self.rows.lock().map_or(usize::MAX, |rows| rows.len())
    }
    fn entries(&self) -> Vec<CatalogEntry> {
        self.rows.lock().expect("lock").clone()
    }
}
impl CatalogSink for FakeCatalog {
    type Error = String;
    fn apply(&self, entry: &CatalogEntry) -> impl Future<Output = Result<(), String>> + Send {
        let result = if self.fail_on == Some(entry.model.0.as_str()) {
            Err("sink failed".to_owned())
        } else {
            self.rows
                .lock()
                .map(|mut rows| rows.push(entry.clone()))
                .map_err(|error| error.to_string())
        };
        std::future::ready(result)
    }
}

fn plan_ok(result: Result<ListingPlan, PlanError>) -> Result<ListingPlan, String> {
    result.map_err(|error| format!("{error:?}"))
}
fn apply_ok<E: std::fmt::Debug>(result: Result<(), ApplyError<E>>) -> Result<(), String> {
    result.map_err(|error| format!("{error:?}"))
}
async fn qplan(
    store: &PostgresPriceVersions,
    offered: &[&str],
    cands: &[ListingCandidate],
    at: u64,
) -> Result<ListingPlan, String> {
    let (ch, off, u) = (qiniu(), mids(offered), UnixMillis(at));
    plan_ok(store.plan_listing(&ch, &off, cands, u).await)
}
async fn qapply(
    store: &PostgresPriceVersions,
    cat: &FakeCatalog,
    plan: &ListingPlan,
    at: u64,
) -> Result<(), String> {
    let (ch, u) = (qiniu(), UnixMillis(at));
    apply_ok(store.apply_listing(cat, &ch, plan, u).await)
}
async fn seed_listed(
    store: &PostgresPriceVersions,
    cat: &FakeCatalog,
    models: &[&str],
    at: u64,
) -> Result<(), String> {
    for model in models {
        put_price(store, model, &format!("s-{model}"), 100, std_prices()).await?;
    }
    let cands: Vec<ListingCandidate> = models.iter().map(|model| c4k(model)).collect();
    let plan = qplan(store, models, &cands, at).await?;
    qapply(store, cat, &plan, at).await
}

#[test]
fn plan_lists_only_models_with_a_selling_price() -> TestResult {
    use SkipReason::NoPrice;
    run_pg(async {
        let store = fresh_store().await?;
        put_price(&store, "gpt-a", "s-a", 100, std_prices()).await?;
        let cand_b = SellingPriceVersion {
            model: mid("gpt-b"),
            ..selling("c-b", 100, std_prices())
        };
        pv_ok(store.insert_candidate(cand_b).await)?;
        let cands = [c4k("gpt-a"), c4k("gpt-b"), c4k("gpt-c")];
        let plan = qplan(&store, &["gpt-a", "gpt-b", "gpt-c"], &cands, 200).await?;
        assert_eq!(plan.changes, [chg("gpt-a", ListingAction::Listed, 4096)]);
        let want_skip = [skp("gpt-b", NoPrice), skp("gpt-c", NoPrice)];
        assert_eq!(plan.skipped, want_skip);
        let cat = FakeCatalog::new(None);
        qapply(&store, &cat, &plan, 200).await?;
        assert!(cat.callable("gpt-a") && !cat.callable("gpt-b") && !cat.callable("gpt-c"));
        assert_eq!(cat.writes(), 1);
        Ok(())
    })
}

#[test]
fn plan_skips_name_mismatch_and_invalid_prices() -> TestResult {
    use Currency::{Cny, Usd};
    use SkipReason::{InvalidPrice, NameDiffers};
    run_pg(async {
        let store = fresh_store().await?;
        put_price(&store, "gpt-a", "s-a", 100, std_prices()).await?;
        put_price(&store, "gpt-z", "s-z", 100, prices(Usd, 5, 3, 0)).await?;
        put_price(&store, "gpt-c", "s-c", 100, prices(Cny, 5, 3, 7)).await?;
        put_price(&store, "gpt-h", "s-h", 100, prices(Usd, 5, 6, 7)).await?;
        let offered = ["vendor/gpt-a", "gpt-z", "gpt-c", "gpt-h", "gpt-a"];
        let cands = [
            cand("vendor/gpt-a", "gpt-a", 10),
            cand("gpt-z", "gpt-z", 10),
            cand("gpt-c", "gpt-c", 10),
            cand("gpt-h", "gpt-h", 10),
            cand("gpt-a", "gpt-a", 10),
        ];
        let plan = qplan(&store, &offered, &cands, 200).await?;
        let want_skip = [
            skp("vendor/gpt-a", NameDiffers),
            skp("gpt-z", InvalidPrice),
            skp("gpt-c", InvalidPrice),
            skp("gpt-h", InvalidPrice),
        ];
        assert_eq!(plan.skipped, want_skip);
        assert_eq!(plan.changes, [chg("gpt-a", ListingAction::Listed, 10)]);
        Ok(())
    })
}

#[test]
fn plan_lists_a_model_whose_price_has_no_cache_price() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        put_price(&store, "gpt-n", "s-n", 100, prices(Currency::Usd, 5, 0, 7)).await?;
        let plan = qplan(&store, &["gpt-n"], &[cand("gpt-n", "gpt-n", 10)], 200).await?;
        assert_eq!(plan.changes, [chg("gpt-n", ListingAction::Listed, 10)]);
        assert_eq!(plan.skipped, Vec::new());
        Ok(())
    })
}

#[test]
fn plan_reads_the_price_at_request_time_for_the_channel_and_aborts_on_store_errors() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        put_price(&store, "gpt-a", "s-a", 200, std_prices()).await?;
        let cands = [c4k("gpt-a")];
        let early = qplan(&store, &["gpt-a"], &cands, 199).await?;
        assert_eq!(early.changes, Vec::new());
        assert_eq!(early.skipped, [skp("gpt-a", SkipReason::NoPrice)]);
        let exact = qplan(&store, &["gpt-a"], &cands, 200).await?;
        assert_eq!(exact.changes, [chg("gpt-a", ListingAction::Listed, 4096)]);
        assert_eq!(exact.skipped, Vec::new());
        let (ch, other, off) = (qiniu(), ChannelId("other".into()), mids(&["gpt-a"]));
        let u200 = UnixMillis(200);
        let wrong = plan_ok(store.plan_listing(&other, &off, &cands, u200).await)?;
        assert_eq!(wrong.changes, Vec::new());
        assert_eq!(wrong.skipped, [skp("gpt-a", SkipReason::NoPrice)]);
        let (bad_off, bad_c) = (mids(&[""]), [cand("", "", 1)]);
        let bad = store.plan_listing(&ch, &bad_off, &bad_c, u200).await;
        assert!(matches!(
            bad,
            Err(PlanError::Price(SnapshotError::Store(_)))
        ));
        let empty = ChannelId(String::new());
        let bad_ch = store.plan_listing(&empty, &off, &cands, u200).await;
        assert!(matches!(bad_ch, Err(PlanError::Store(StoreError::Empty))));
        assert_eq!(store.listing_records(&ch).await?, Vec::new());
        Ok(())
    })
}

#[test]
fn apply_writes_the_catalog_then_the_record_with_time_and_reason() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cat = FakeCatalog::new(None);
        seed_listed(&store, &cat, &["gpt-a"], 200).await?;
        let want = cat_entry("gpt-a", ListingAction::Listed, 4096, 200);
        assert_eq!(cat.entries(), std::slice::from_ref(&want));
        let record = ListingRecord {
            entry: want,
            reason: "mapped_with_price".to_owned(),
        };
        assert_eq!(store.listing_records(&qiniu()).await?, [record]);
        assert_eq!(REASON_LISTED, "mapped_with_price");
        assert_eq!(REASON_DELISTED, "removed_from_channel");
        let other = ChannelId("other".into());
        assert_eq!(store.listing_records(&other).await?, Vec::new());
        let r_empty = store.listing_records(&ChannelId(String::new())).await;
        assert!(matches!(r_empty, Err(StoreError::Empty)));
        let r_nul = store.listing_records(&ChannelId("a\0b".into())).await;
        assert!(matches!(r_nul, Err(StoreError::Nul)));
        Ok(())
    })
}

#[test]
fn plan_is_idempotent_and_relists_when_the_limit_changes() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cat = FakeCatalog::new(None);
        seed_listed(&store, &cat, &["gpt-a"], 200).await?;
        let p2 = qplan(&store, &["gpt-a"], &[c4k("gpt-a")], 300).await?;
        assert_eq!((p2.changes.len(), p2.skipped.len()), (0, 0));
        qapply(&store, &cat, &p2, 300).await?;
        assert_eq!(cat.writes(), 1);
        assert_eq!(store.listing_records(&qiniu()).await?.len(), 1);
        let p3 = qplan(&store, &["gpt-a"], &[cand("gpt-a", "gpt-a", 8192)], 400).await?;
        assert_eq!(p3.changes, [chg("gpt-a", ListingAction::Listed, 8192)]);
        qapply(&store, &cat, &p3, 400).await?;
        let records = store.listing_records(&qiniu()).await?;
        assert_eq!(records.len(), 2);
        let want = ListingRecord {
            entry: cat_entry("gpt-a", ListingAction::Listed, 8192, 400),
            reason: REASON_LISTED.to_owned(),
        };
        assert_eq!(records[1], want);
        let p4 = qplan(&store, &["gpt-a"], &[cand("gpt-a", "gpt-a", 2048)], 500).await?;
        assert_eq!(p4.changes, [chg("gpt-a", ListingAction::Listed, 2048)]);
        Ok(())
    })
}

#[test]
fn plan_delists_models_gone_from_the_channel_list_and_relists_them_when_back() -> TestResult {
    use ListingAction::{Delisted, Listed};
    run_pg(async {
        let store = fresh_store().await?;
        let cat = FakeCatalog::new(None);
        seed_listed(&store, &cat, &["gpt-a", "gpt-b"], 200).await?;
        let only_a = [c4k("gpt-a")];
        let p2 = qplan(&store, &["gpt-a"], &only_a, 300).await?;
        assert_eq!(p2.changes, [chg("gpt-b", Delisted, 4096)]);
        qapply(&store, &cat, &p2, 300).await?;
        assert!(!cat.callable("gpt-b") && cat.callable("gpt-a"));
        let recs = store.listing_records(&qiniu()).await?;
        let last_b = recs
            .iter()
            .rfind(|rec| rec.entry.model == mid("gpt-b"))
            .expect("gpt-b");
        let want_b = ListingRecord {
            entry: cat_entry("gpt-b", Delisted, 4096, 300),
            reason: REASON_DELISTED.to_owned(),
        };
        assert_eq!(last_b, &want_b);
        let p3 = qplan(&store, &["gpt-a"], &only_a, 400).await?;
        assert_eq!(p3.changes, Vec::new());
        let both = [c4k("gpt-a"), c4k("gpt-b")];
        let p4 = qplan(&store, &["gpt-a", "gpt-b"], &both, 500).await?;
        assert_eq!(p4.changes, [chg("gpt-b", Listed, 4096)]);
        qapply(&store, &cat, &p4, 500).await?;
        assert!(cat.callable("gpt-b"));
        let actions_b: Vec<ListingAction> = store
            .listing_records(&qiniu())
            .await?
            .into_iter()
            .filter(|rec| rec.entry.model == mid("gpt-b"))
            .map(|rec| rec.entry.action)
            .collect();
        assert_eq!(actions_b, [Listed, Delisted, Listed]);
        Ok(())
    })
}

#[test]
fn plan_does_not_mass_delist_and_keeps_listed_offered_models() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cat = FakeCatalog::new(None);
        seed_listed(&store, &cat, &["gpt-a"], 200).await?;
        let empty = qplan(&store, &[], &[], 300).await?;
        assert_eq!((empty.changes.len(), empty.skipped.len()), (0, 0));
        let partial = qplan(&store, &["gpt-a", "gpt-b"], &[c4k("gpt-b")], 300).await?;
        assert_eq!(partial.changes, Vec::new());
        assert_eq!(partial.skipped, [skp("gpt-b", SkipReason::NoPrice)]);
        Ok(())
    })
}

#[test]
fn plan_listing_rejects_duplicate_models_and_candidates_outside_offered() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, ech, u200) = (qiniu(), ChannelId(String::new()), UnixMillis(200));
        let off = mids(&["gpt-a"]);
        let outside = [c4k("gpt-a"), c4k("gpt-b")];
        let got = store.plan_listing(&ch, &off, &outside, u200).await;
        assert!(matches!(got, Err(PlanError::Input)));
        let before = store.plan_listing(&ech, &off, &outside, u200).await;
        assert!(matches!(before, Err(PlanError::Input)));
        let wrong_case = [c4k("GPT-A")];
        let got_case = store.plan_listing(&ch, &off, &wrong_case, u200).await;
        assert!(matches!(got_case, Err(PlanError::Input)));
        let official_only = [cand("vendor/gpt-a", "gpt-a", 4096)];
        let got_off = store.plan_listing(&ch, &off, &official_only, u200).await;
        assert!(matches!(got_off, Err(PlanError::Input)));
        let off_before = store.plan_listing(&ech, &off, &official_only, u200).await;
        assert!(matches!(off_before, Err(PlanError::Input)));
        let dup = [c4k("gpt-a"), cand("gpt-a", "gpt-a", 8192)];
        let got_dup = store.plan_listing(&ch, &off, &dup, u200).await;
        assert!(matches!(got_dup, Err(PlanError::Input)));
        let dup_before = store.plan_listing(&ech, &off, &dup, u200).await;
        assert!(matches!(dup_before, Err(PlanError::Input)));
        let ok = qplan(&store, &["gpt-a"], &[c4k("gpt-a")], 200).await?;
        assert_eq!(ok.changes, Vec::new());
        assert_eq!(ok.skipped, [skp("gpt-a", SkipReason::NoPrice)]);
        let sub = qplan(&store, &["gpt-a", "gpt-b"], &[c4k("gpt-b")], 200).await?;
        assert_eq!(sub.changes, Vec::new());
        assert_eq!(sub.skipped, [skp("gpt-b", SkipReason::NoPrice)]);
        put_price(&store, "gpt-a", "s-a", 100, std_prices()).await?;
        let open = qplan(&store, &[], &[c4k("gpt-a")], 200).await?;
        assert_eq!(open.changes, [chg("gpt-a", ListingAction::Listed, 4096)]);
        assert_eq!(open.skipped, Vec::new());
        let empty_dup = [c4k("gpt-a"), c4k("gpt-a")];
        let got_empty_dup = store.plan_listing(&ch, &[], &empty_dup, u200).await;
        assert!(matches!(got_empty_dup, Err(PlanError::Input)));
        Ok(())
    })
}

#[test]
fn latest_listing_records_match_scanning_all_records() -> TestResult {
    use ListingAction::{Delisted, Listed};
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, other) = (qiniu(), ChannelId("other".into()));
        let rows = [
            (cat_entry("gpt-a", Listed, 4096, 100), REASON_LISTED),
            (cat_entry("gpt-a", Delisted, 4096, 200), REASON_DELISTED),
            (cat_entry("gpt-a", Listed, 8192, 50), REASON_LISTED),
            (cat_entry("gpt-b", Listed, 2048, 300), REASON_LISTED),
            (cat_entry("gpt-b", Delisted, 2048, 150), REASON_DELISTED),
        ];
        for (entry, reason) in rows {
            store.insert_listing(&entry, reason).await?;
        }
        let other_row = CatalogEntry {
            channel: other.clone(),
            model: mid("gpt-a"),
            action: Delisted,
            max_output_tokens: nz(1024),
            at: UnixMillis(999),
        };
        store.insert_listing(&other_row, REASON_DELISTED).await?;
        let latest = store.latest_listing_records(&ch).await?;
        let all = store.listing_records(&ch).await?;
        assert_eq!(latest.len(), 2);
        assert_eq!(all.len(), 5);
        let state = crate::listing::latest_state(&latest);
        assert_eq!(state, crate::listing::latest_state(&all));
        assert_eq!(state.get("gpt-a"), Some(&(Listed, nz(8192))));
        assert_eq!(state.get("gpt-b"), Some(&(Delisted, nz(2048))));
        let want_a = ListingRecord {
            entry: cat_entry("gpt-a", Listed, 8192, 50),
            reason: REASON_LISTED.to_owned(),
        };
        let want_b = ListingRecord {
            entry: cat_entry("gpt-b", Delisted, 2048, 150),
            reason: REASON_DELISTED.to_owned(),
        };
        assert!(latest.contains(&want_a));
        assert!(latest.contains(&want_b));
        let want_other = ListingRecord {
            entry: other_row,
            reason: REASON_DELISTED.to_owned(),
        };
        let other_latest = store.latest_listing_records(&other).await?;
        assert_eq!(other_latest, [want_other]);
        let none = ChannelId("none".into());
        let none_latest = store.latest_listing_records(&none).await?;
        assert_eq!(none_latest, Vec::new());
        let empty = ChannelId(String::new());
        let l_empty = store.latest_listing_records(&empty).await;
        assert!(matches!(l_empty, Err(StoreError::Empty)));
        let r_empty = store.listing_records(&empty).await;
        assert!(matches!(r_empty, Err(StoreError::Empty)));
        let nul = ChannelId("a\0b".into());
        let l_nul = store.latest_listing_records(&nul).await;
        assert!(matches!(l_nul, Err(StoreError::Nul)));
        let r_nul = store.listing_records(&nul).await;
        assert!(matches!(r_nul, Err(StoreError::Nul)));
        let plan = qplan(&store, &["gpt-c"], &[], 400).await?;
        assert_eq!(plan.changes, [chg("gpt-a", Delisted, 8192)]);
        assert_eq!(plan.skipped, Vec::new());
        Ok(())
    })
}

#[test]
fn apply_stops_at_a_sink_failure_and_the_next_plan_resumes() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        put_price(&store, "gpt-a", "s-a", 100, std_prices()).await?;
        put_price(&store, "gpt-b", "s-b", 100, std_prices()).await?;
        let cands = [c4k("gpt-a"), c4k("gpt-b")];
        let p1 = qplan(&store, &["gpt-a", "gpt-b"], &cands, 200).await?;
        let (ch, cat1, u200) = (qiniu(), FakeCatalog::new(Some("gpt-b")), UnixMillis(200));
        let err = store.apply_listing(&cat1, &ch, &p1, u200).await;
        assert!(matches!(err, Err(ApplyError::Sink(_))));
        assert_eq!(store.listing_records(&ch).await?.len(), 1);
        assert!(cat1.callable("gpt-a") && !cat1.callable("gpt-b"));
        let cat2 = FakeCatalog::new(None);
        let p2 = qplan(&store, &["gpt-a", "gpt-b"], &cands, 300).await?;
        assert_eq!(p2.changes, [chg("gpt-b", ListingAction::Listed, 4096)]);
        qapply(&store, &cat2, &p2, 300).await?;
        assert_eq!(store.listing_records(&ch).await?.len(), 2);
        assert_eq!(cat2.writes(), 1);
        Ok(())
    })
}

#[test]
fn apply_stops_at_the_first_failure_of_either_write() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        put_price(&store, "gpt-a", "s-a", 100, std_prices()).await?;
        put_price(&store, "gpt-b", "s-b", 100, std_prices()).await?;
        let cands = [c4k("gpt-a"), c4k("gpt-b")];
        let p1 = qplan(&store, &["gpt-a", "gpt-b"], &cands, 200).await?;
        let (ch, first, u200) = (qiniu(), FakeCatalog::new(Some("gpt-a")), UnixMillis(200));
        let sink_err = store.apply_listing(&first, &ch, &p1, u200).await;
        assert!(matches!(sink_err, Err(ApplyError::Sink(_))));
        assert_eq!(first.writes(), 0);
        assert_eq!(store.listing_records(&ch).await?, Vec::new());
        let drop_sql = "DROP TABLE listing_records".to_owned();
        sqlx::query(sqlx::AssertSqlSafe(drop_sql))
            .execute(store.pool())
            .await?;
        let second = FakeCatalog::new(None);
        let record_err = store.apply_listing(&second, &ch, &p1, u200).await;
        assert!(matches!(
            record_err,
            Err(ApplyError::Store(StoreError::Database(_)))
        ));
        assert_eq!(second.writes(), 1);
        Ok(())
    })
}

#[test]
fn apply_validates_everything_before_writing() -> TestResult {
    use StoreError::{ClockOutOfRange, MinorOutOfRange};
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, cat, u200) = (qiniu(), FakeCatalog::new(None), UnixMillis(200));
        let bad = ListingPlan {
            changes: vec![
                chg("gpt-a", ListingAction::Listed, 4096),
                chg("gpt-b", ListingAction::Listed, u64::MAX),
            ],
            skipped: Vec::new(),
        };
        let err_l = store.apply_listing(&cat, &ch, &bad, u200).await;
        assert!(matches!(err_l, Err(ApplyError::Store(MinorOutOfRange))));
        assert_eq!(cat.writes(), 0);
        assert_eq!(store.listing_records(&ch).await?, Vec::new());
        let ok = ListingPlan {
            changes: vec![chg("gpt-a", ListingAction::Listed, 4096)],
            skipped: Vec::new(),
        };
        let too_big = UnixMillis(above_i64());
        let err_c = store.apply_listing(&cat, &ch, &ok, too_big).await;
        assert!(matches!(err_c, Err(ApplyError::Store(ClockOutOfRange))));
        assert_eq!(cat.writes(), 0);
        assert_eq!(store.listing_records(&ch).await?, Vec::new());
        Ok(())
    })
}

#[test]
fn apply_rejects_bad_names_before_writing() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, cat, u200) = (qiniu(), FakeCatalog::new(None), UnixMillis(200));
        let plan = |model: &str| ListingPlan {
            changes: vec![
                chg("gpt-a", ListingAction::Listed, 4096),
                chg(model, ListingAction::Listed, 4096),
            ],
            skipped: Vec::new(),
        };
        let empty_model = store.apply_listing(&cat, &ch, &plan(""), u200).await;
        assert!(matches!(
            empty_model,
            Err(ApplyError::Store(StoreError::Empty))
        ));
        let nul_model = store.apply_listing(&cat, &ch, &plan("gpt\0b"), u200).await;
        assert!(matches!(nul_model, Err(ApplyError::Store(StoreError::Nul))));
        let good = plan("gpt-b");
        let empty_ch = ChannelId(String::new());
        let bad_empty = store.apply_listing(&cat, &empty_ch, &good, u200).await;
        assert!(matches!(
            bad_empty,
            Err(ApplyError::Store(StoreError::Empty))
        ));
        let nul_ch = ChannelId("q\0x".into());
        let bad_nul = store.apply_listing(&cat, &nul_ch, &good, u200).await;
        assert!(matches!(bad_nul, Err(ApplyError::Store(StoreError::Nul))));
        assert_eq!(cat.writes(), 0);
        assert_eq!(store.listing_records(&ch).await?, Vec::new());
        Ok(())
    })
}

#[test]
fn listing_records_are_insert_only() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let cat = FakeCatalog::new(None);
        seed_listed(&store, &cat, &["gpt-a"], 200).await?;
        reject_table(store.pool(), "listing_records", "1").await;
        assert_eq!(count(store.pool(), "listing_records").await, 1);
        let prefix = concat!(
            "INSERT INTO listing_records (channel, model, action, reason, ",
            "max_output_tokens, acted_at) VALUES ",
        );
        for values in [
            "('qiniu', 'm', 'paused', 'r', 10, 1)",
            "('qiniu', 'm', 'listed', 'r', 0, 1)",
            "('qiniu', 'm', 'listed', '', 10, 1)",
        ] {
            let sql = format!("{prefix}{values}");
            let err = sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(store.pool())
                .await
                .expect_err("check");
            assert!(matches!(err, sqlx::Error::Database(_)));
        }
        assert_eq!(count(store.pool(), "listing_records").await, 1);
        Ok(())
    })
}

async fn insert_raw_pending(
    pool: &sqlx::PgPool,
    id: &str,
    channel: &str,
    model: &str,
    candidate_at: Option<i64>,
) -> Result<(), sqlx::Error> {
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "VALUES ($1, $2, $3, $4, 200, 'price_change:input')",
    ))
    .bind(id)
    .bind(channel)
    .bind(model)
    .bind(candidate_at)
    .execute(pool)
    .await?;
    Ok(())
}

type AuditRow = (String, String, String, i64, String, String, i64);

async fn audit_rows(pool: &sqlx::PgPool) -> Result<Vec<AuditRow>, sqlx::Error> {
    sqlx::query_as(concat!(
        "SELECT pending_id, channel, model, candidate_at, ",
        "selling_version_id, check_id, promoted_at ",
        "FROM pending_auto_promotions ORDER BY id",
    ))
    .fetch_all(pool)
    .await
}

async fn assert_pending_audit_schema(pool: &sqlx::PgPool) {
    let idx_def = scalar(
        pool,
        concat!(
            "SELECT indexdef FROM pg_indexes ",
            "WHERE schemaname = current_schema() ",
            "AND tablename = 'pending_confirmations' ",
            "AND indexname = 'pending_confirmations_candidate_key'",
        ),
    )
    .await;
    assert!(idx_def.contains("UNIQUE INDEX"), "{idx_def}");
    assert!(
        idx_def.contains("WHERE (candidate_at IS NOT NULL)"),
        "{idx_def}"
    );
    assert_eq!(
        columns(pool, "pending_auto_promotions").await,
        "candidate_at,channel,check_id,id,model,pending_id,promoted_at,selling_version_id"
    );
    assert_eq!(
        data_types(pool, "pending_auto_promotions").await,
        "bigint,text"
    );
    let audit_triggers = scalar(
        pool,
        concat!(
            "SELECT t.tgname FROM pg_trigger t ",
            "JOIN pg_class c ON c.oid = t.tgrelid ",
            "JOIN pg_namespace n ON n.oid = c.relnamespace ",
            "WHERE n.nspname = current_schema() ",
            "AND c.relname = 'pending_auto_promotions' ",
            "AND NOT t.tgisinternal ORDER BY t.tgname",
        ),
    )
    .await;
    assert_eq!(
        audit_triggers,
        concat!(
            "pending_auto_promotions_reject_delete|",
            "pending_auto_promotions_reject_truncate|",
            "pending_auto_promotions_reject_update",
        )
    );
}

#[test]
fn pending_confirmations_unique_index_guards_candidates_only() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        assert_pending_audit_schema(pool).await;
        insert_raw_pending(pool, "p-1", "qiniu", "gpt-4o-mini", Some(200)).await?;
        let dup = insert_raw_pending(pool, "p-2", "qiniu", "gpt-4o-mini", Some(200)).await;
        let Err(sqlx::Error::Database(db)) = dup else {
            panic!("expected unique violation, got {dup:?}");
        };
        assert_eq!(db.code().as_deref(), Some("23505"));
        assert_eq!(db.constraint(), Some(crate::store::PENDING_CANDIDATE));
        assert_eq!(
            crate::store::PENDING_CANDIDATE,
            "pending_confirmations_candidate_key"
        );
        insert_raw_pending(pool, "p-null-1", "qiniu", "gpt-4o-mini", None).await?;
        insert_raw_pending(pool, "p-null-2", "qiniu", "gpt-4o-mini", None).await?;
        insert_raw_pending(pool, "p-time", "qiniu", "gpt-4o-mini", Some(300)).await?;
        insert_raw_pending(pool, "p-model", "qiniu", "gpt-4o", Some(200)).await?;
        insert_raw_pending(pool, "p-chan", "other", "gpt-4o-mini", Some(200)).await?;
        assert_eq!(count(pool, "pending_confirmations").await, 6);
        let dup_entry = PendingConfirmation {
            id: "p-dup-api".into(),
            channel: ChannelId("qiniu".into()),
            model: ModelId("gpt-4o-mini".into()),
            candidate_at: Some(UnixMillis(200)),
            created_at: UnixMillis(200),
            reasons: vec!["price_change:input".into()],
        };
        assert_err_code(store.insert_pending(&dup_entry).await, "duplicate");
        let same_id = PendingConfirmation {
            id: "p-1".into(),
            candidate_at: Some(UnixMillis(999)),
            ..dup_entry
        };
        assert_err_code(store.insert_pending(&same_id).await, "id");
        assert_eq!(count(pool, "pending_confirmations").await, 6);
        Ok(())
    })
}

#[test]
fn migration_0009_precheck_aborts_on_duplicates_and_succeeds_when_clean() -> TestResult {
    const MIG_0009: &str = include_str!("../migrations/0009_pending_candidate_unique.sql");
    const DROP_IDX: &str = "DROP INDEX pending_confirmations_candidate_key";
    const HAS_IDX: &str = concat!(
        "SELECT indexname FROM pg_indexes ",
        "WHERE schemaname = current_schema() ",
        "AND indexname = 'pending_confirmations_candidate_key'",
    );

    run_pg(async {
        let dirty = fresh_store().await?;
        let dpool = dirty.pool();
        sqlx::query(DROP_IDX).execute(dpool).await?;
        for (id, model, at) in [
            ("d-1", "gpt-4o-mini", Some(200)),
            ("d-2", "gpt-4o-mini", Some(200)),
            ("d-3", "gpt-4o", Some(300)),
            ("d-4", "gpt-4o", Some(300)),
            ("d-null-1", "gpt-4o-mini", None),
            ("d-null-2", "gpt-4o-mini", None),
        ] {
            insert_raw_pending(dpool, id, "qiniu", model, at).await?;
        }
        let failed = sqlx::raw_sql(MIG_0009).execute(dpool).await;
        let Err(sqlx::Error::Database(db)) = failed else {
            panic!("expected precheck failure, got {failed:?}");
        };
        assert_eq!(db.code().as_deref(), Some("P0001"));
        assert!(db.message().contains("迁移 0009 中止"), "{}", db.message());
        assert!(db.message().contains("2 组"), "{}", db.message());
        assert_eq!(count(dpool, "pending_confirmations").await, 6);
        assert_eq!(scalar(dpool, HAS_IDX).await, "");

        let clean = fresh_store().await?;
        let cpool = clean.pool();
        sqlx::query(DROP_IDX).execute(cpool).await?;
        for (id, at) in [
            ("c-1", Some(200)),
            ("c-2", Some(300)),
            ("c-null-1", None),
            ("c-null-2", None),
        ] {
            insert_raw_pending(cpool, id, "qiniu", "gpt-4o-mini", at).await?;
        }
        sqlx::raw_sql(MIG_0009).execute(cpool).await?;
        assert_eq!(
            scalar(cpool, HAS_IDX).await,
            "pending_confirmations_candidate_key"
        );
        let dup = insert_raw_pending(cpool, "c-dup", "qiniu", "gpt-4o-mini", Some(200)).await;
        let Err(sqlx::Error::Database(db)) = dup else {
            panic!("expected rebuilt unique index to reject duplicate, got {dup:?}");
        };
        assert_eq!(db.code().as_deref(), Some("23505"));
        Ok(())
    })
}

#[test]
fn review_candidate_concurrent_blocks_deduplicate_to_one_row_and_alert() -> TestResult {
    run_pg(async {
        let (store, _, _) = seed_price_drop().await?;
        let sink = std::sync::Arc::new(WriteAlertSink::new(Vec::new()));
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let t = ChangeThreshold::default();
        let mut handles = Vec::new();
        for idx in 0..8 {
            let store = store.clone();
            let sink = std::sync::Arc::clone(&sink);
            let input = check(&format!("q-conc-{idx}"), 200, ok_f, mapped, t);
            handles.push(tokio::spawn(async move {
                store.review_candidate(&input, sink.as_ref()).await
            }));
        }
        let mut outcomes = Vec::new();
        for handle in handles {
            let res = handle.await??;
            let ReviewOutcome::Queued(entry) = res else {
                panic!("expected queued, got {res:?}");
            };
            outcomes.push(entry);
        }
        let winner = outcomes[0].clone();
        assert!(outcomes.iter().all(|entry| *entry == winner));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 1);
        assert_eq!(pv_ok(store.pending_confirmations().await)?, vec![winner]);
        let sink = std::sync::Arc::try_unwrap(sink).expect("single owner");
        assert_eq!(alert_text(sink)?.lines().count(), 1);
        Ok(())
    })
}

const LEGACY_LOCK_SQL: &str =
    "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':' || $1, 0))";

const LEGACY_KEY_SQL: &str = "SELECT hashtextextended(current_schema() || ':' || $1, 0)";

const WAITING_ON_ADVISORY_LOCK: &str = concat!(
    "SELECT COUNT(*)::bigint FROM pg_catalog.pg_stat_activity a ",
    "JOIN pg_catalog.pg_locks l ON l.pid = a.pid ",
    "WHERE a.pid = $1 AND a.datname = pg_catalog.current_database() ",
    "AND a.wait_event_type = 'Lock' AND a.wait_event = 'advisory' ",
    "AND l.locktype = 'advisory' AND NOT l.granted AND l.objsubid = 1 ",
    "AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d ",
    "WHERE d.datname = pg_catalog.current_database()) ",
    "AND $2 = ANY(pg_catalog.pg_blocking_pids(a.pid))",
);

const WAITING_ON_TRANSACTION: &str = concat!(
    "SELECT COUNT(*)::bigint FROM pg_catalog.pg_stat_activity a ",
    "WHERE a.pid = $1 AND a.datname = pg_catalog.current_database() ",
    "AND a.wait_event_type = 'Lock' AND a.wait_event = 'transactionid' ",
    "AND $2 = ANY(pg_catalog.pg_blocking_pids(a.pid))",
);

const HELD_BY_BACKEND: &str = concat!(
    "SELECT COUNT(*)::bigint FROM pg_catalog.pg_locks l ",
    "WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1 AND l.pid = $2 ",
    "AND l.database = (SELECT d.oid FROM pg_catalog.pg_database d ",
    "WHERE d.datname = pg_catalog.current_database()) ",
    "AND ((l.classid::bigint << 32) | l.objid::bigint) = ANY($1)",
);

async fn wait_until_blocked(pool: &sqlx::PgPool, sql: &'static str, waiter: i32, holder: i32) {
    let polling = async {
        loop {
            let blocked = sqlx::query_scalar::<_, i64>(sql)
                .bind(waiter)
                .bind(holder)
                .fetch_one(pool)
                .await
                .expect("poll waiters");
            if blocked > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    };
    let polled = tokio::time::timeout(std::time::Duration::from_secs(10), polling).await;
    assert!(
        polled.is_ok(),
        "the call never started waiting for the holder"
    );
}

async fn backend_pid(conn: &mut sqlx::PgConnection) -> Result<i32, sqlx::Error> {
    sqlx::query_scalar("SELECT pg_catalog.pg_backend_pid()")
        .fetch_one(conn)
        .await
}

async fn current_schema(store: &PostgresPriceVersions) -> Result<String, sqlx::Error> {
    sqlx::query_scalar("SELECT current_schema()")
        .fetch_one(store.pool())
        .await
}

async fn single_connection_store(
    search_path: String,
) -> Result<(PostgresPriceVersions, i32), Box<dyn std::error::Error>> {
    let url = crate::testdb::database_url();
    let pool = crate::testdb::pool_with(&url, search_path, 1).await;
    let mut conn = pool.acquire().await?;
    let pid = backend_pid(&mut conn).await?;
    sqlx::query("SET default_transaction_isolation = 'repeatable read'")
        .execute(&mut *conn)
        .await?;
    drop(conn);
    Ok((PostgresPriceVersions::new(pool), pid))
}

async fn shadowed_stores(
    store: &PostgresPriceVersions,
) -> Result<(PostgresPriceVersions, PostgresPriceVersions, i32), Box<dyn std::error::Error>> {
    let url = crate::testdb::database_url();
    let real = current_schema(store).await?;
    let first = crate::testdb::create_schema(&url).await;
    let second = crate::testdb::create_schema(&url).await;
    let pool_a = crate::testdb::pool_on(&url, format!("{first}, {real}")).await;
    let (runner, pid) = single_connection_store(format!("{second}, {real}")).await?;
    Ok((PostgresPriceVersions::new(pool_a), runner, pid))
}

async fn candidate_lock_ids(
    store: &PostgresPriceVersions,
    legacy_key: &str,
    new_key: &str,
) -> Result<Vec<i64>, sqlx::Error> {
    let legacy = sqlx::query_scalar(LEGACY_KEY_SQL)
        .bind(legacy_key)
        .fetch_one(store.pool())
        .await?;
    let new = sqlx::query_scalar("SELECT hashtextextended($1, 0)")
        .bind(new_key)
        .fetch_one(store.pool())
        .await?;
    Ok(vec![legacy, new])
}

#[test]
fn review_candidate_queue_waits_for_the_candidate_lock_then_sees_the_promotion() -> TestResult {
    run_pg(async {
        let at = 7_001;
        let (store, _, cand) = seed_price_drop_at(at).await?;
        let (holder, runner, pid) = shadowed_stores(&store).await?;
        let (ch, m) = (&cand.channel, &cand.model);
        let mut hold = holder.pool().begin().await?;
        pv_ok(crate::store::lock_candidate(&mut hold, ch, m, UnixMillis(at)).await)?;
        let holder_pid = backend_pid(&mut hold).await?;
        let sink = std::sync::Arc::new(WriteAlertSink::new(Vec::new()));
        let blocked = {
            let sink = std::sync::Arc::clone(&sink);
            let input = check(
                "q-b",
                at,
                FetchStatus::Succeeded,
                MappingStatus::Mapped,
                ChangeThreshold::default(),
            );
            tokio::spawn(async move { runner.review_candidate(&input, sink.as_ref()).await })
        };
        wait_until_blocked(holder.pool(), WAITING_ON_ADVISORY_LOCK, pid, holder_pid).await;
        assert!(!blocked.is_finished());
        pv_ok(crate::store::insert_selling_on(&mut *hold, &cand).await)?;
        hold.commit().await?;
        assert_eq!(blocked.await??, ReviewOutcome::Promoted(cand.clone()));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 0);
        assert_eq!(count(store.pool(), "pending_auto_promotions").await, 0);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        let sink = std::sync::Arc::try_unwrap(sink).expect("single owner");
        assert_eq!(alert_text(sink)?, "");
        Ok(())
    })
}

#[test]
fn review_candidate_pass_waits_for_the_candidate_lock_and_audits_the_new_pending() -> TestResult {
    run_pg(async {
        let (at, at_i) = (7_002_u64, 7_002_i64);
        let (store, old, cand) = seed_price_drop_at(at).await?;
        let (holder, runner, pid) = shadowed_stores(&store).await?;
        let (ch, m) = (&cand.channel, &cand.model);
        let mut hold = holder.pool().begin().await?;
        pv_ok(crate::store::lock_candidate(&mut hold, ch, m, UnixMillis(at)).await)?;
        let holder_pid = backend_pid(&mut hold).await?;
        let passing = {
            let input = check(
                "q-a",
                at,
                FetchStatus::Succeeded,
                MappingStatus::Mapped,
                ChangeThreshold::new(70)?,
            );
            tokio::spawn(async move {
                let sink = WriteAlertSink::new(Vec::new());
                runner.review_candidate(&input, &sink).await
            })
        };
        wait_until_blocked(holder.pool(), WAITING_ON_ADVISORY_LOCK, pid, holder_pid).await;
        assert!(!passing.is_finished());
        assert_eq!(selling_row(&store, ch, m, at).await, old);
        insert_raw_pending(store.pool(), "q-p", "qiniu", "gpt-4o-mini", Some(at_i)).await?;
        hold.commit().await?;
        assert_eq!(passing.await??, ReviewOutcome::Promoted(cand.clone()));
        assert_eq!(selling_row(&store, ch, m, at).await, cand);
        let want = vec![(
            "q-p".to_owned(),
            "qiniu".to_owned(),
            "gpt-4o-mini".to_owned(),
            at_i,
            cand.id.0.clone(),
            "q-a".to_owned(),
            at_i,
        )];
        assert_eq!(audit_rows(store.pool()).await?, want);
        Ok(())
    })
}

#[test]
fn review_candidate_waits_for_a_locker_that_only_takes_the_legacy_candidate_lock() -> TestResult {
    run_pg(async {
        let at = 7_003;
        let (store, _, cand) = seed_price_drop_at(at).await?;
        let (runner, pid) = single_connection_store(current_schema(&store).await?).await?;
        let legacy_key = "5:qiniu:11:gpt-4o-mini:7003";
        let mut hold = store.pool().begin().await?;
        sqlx::query(LEGACY_LOCK_SQL)
            .bind(legacy_key)
            .execute(&mut *hold)
            .await?;
        let holder_pid = backend_pid(&mut hold).await?;
        let sink = std::sync::Arc::new(WriteAlertSink::new(Vec::new()));
        let blocked = {
            let sink = std::sync::Arc::clone(&sink);
            let input = check(
                "q-b",
                at,
                FetchStatus::Succeeded,
                MappingStatus::Mapped,
                ChangeThreshold::default(),
            );
            tokio::spawn(async move { runner.review_candidate(&input, sink.as_ref()).await })
        };
        wait_until_blocked(store.pool(), WAITING_ON_ADVISORY_LOCK, pid, holder_pid).await;
        assert!(!blocked.is_finished());
        let new_key = "pricing.candidate:5:qiniu:11:gpt-4o-mini:7003";
        let ids = candidate_lock_ids(&store, legacy_key, new_key).await?;
        let expected = [(holder_pid, ids[0], 1), (holder_pid, ids[1], 0)];
        for (backend, id, want) in expected
            .into_iter()
            .chain([(pid, ids[0], 0), (pid, ids[1], 0)])
        {
            let owners: i64 = sqlx::query_scalar(HELD_BY_BACKEND)
                .bind(vec![id])
                .bind(backend)
                .fetch_one(store.pool())
                .await?;
            assert_eq!(owners, want, "backend {backend} holding lock {id}");
        }
        pv_ok(crate::store::insert_selling_on(&mut *hold, &cand).await)?;
        hold.commit().await?;
        assert_eq!(blocked.await??, ReviewOutcome::Promoted(cand.clone()));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 0);
        Ok(())
    })
}

#[test]
fn a_legacy_locker_waits_for_a_holder_of_the_candidate_locks() -> TestResult {
    run_pg(async {
        let at = 7_004;
        let (store, _, cand) = seed_price_drop_at(at).await?;
        let (waiter, pid) = single_connection_store(current_schema(&store).await?).await?;
        let key = "5:qiniu:11:gpt-4o-mini:7004";
        let mut hold = store.pool().begin().await?;
        let (ch, m) = (&cand.channel, &cand.model);
        pv_ok(crate::store::lock_candidate(&mut hold, ch, m, UnixMillis(at)).await)?;
        let holder_pid = backend_pid(&mut hold).await?;
        let legacy = tokio::spawn(async move {
            let mut tx = waiter.pool().begin().await?;
            sqlx::query(LEGACY_LOCK_SQL)
                .bind(key)
                .execute(&mut *tx)
                .await?;
            tx.commit().await
        });
        wait_until_blocked(store.pool(), WAITING_ON_ADVISORY_LOCK, pid, holder_pid).await;
        assert!(!legacy.is_finished());
        hold.commit().await?;
        legacy.await??;
        Ok(())
    })
}

#[test]
fn candidate_lock_takes_the_ef0ef9a_legacy_key_and_the_namespaced_key() -> TestResult {
    run_pg(async {
        let at = 7_005;
        let (store, _, cand) = seed_price_drop_at(at).await?;
        let (ch, m) = (&cand.channel, &cand.model);
        let mut hold = store.pool().begin().await?;
        pv_ok(crate::store::lock_candidate(&mut hold, ch, m, UnixMillis(at)).await)?;
        let mut taken: Vec<i64> = sqlx::query_scalar(concat!(
            "SELECT ((classid::bigint << 32) | objid::bigint) FROM pg_catalog.pg_locks ",
            "WHERE pid = pg_catalog.pg_backend_pid() AND locktype = 'advisory' AND granted",
        ))
        .fetch_all(&mut *hold)
        .await?;
        taken.sort_unstable();
        let mut want = candidate_lock_ids(
            &store,
            "5:qiniu:11:gpt-4o-mini:7005",
            "pricing.candidate:5:qiniu:11:gpt-4o-mini:7005",
        )
        .await?;
        want.sort_unstable();
        assert_eq!(taken, want);
        Ok(())
    })
}

#[test]
fn review_candidate_sees_a_committed_promotion_even_when_the_default_isolation_is_higher(
) -> TestResult {
    run_pg(async {
        let at = 7_010;
        let (store, _, cand) = seed_price_drop_at(at).await?;
        let (runner, pid) = single_connection_store(current_schema(&store).await?).await?;
        sqlx::query("SET default_transaction_isolation = 'repeatable read'")
            .execute(runner.pool())
            .await?;
        let (ch, m) = (&cand.channel, &cand.model);
        let mut hold = store.pool().begin().await?;
        pv_ok(crate::store::lock_candidate(&mut hold, ch, m, UnixMillis(at)).await)?;
        let holder_pid = backend_pid(&mut hold).await?;
        let blocked = {
            let input = check(
                "q-b",
                at,
                FetchStatus::Succeeded,
                MappingStatus::Mapped,
                ChangeThreshold::default(),
            );
            tokio::spawn(async move {
                let sink = WriteAlertSink::new(Vec::new());
                runner.review_candidate(&input, &sink).await
            })
        };
        wait_until_blocked(store.pool(), WAITING_ON_ADVISORY_LOCK, pid, holder_pid).await;
        pv_ok(crate::store::insert_selling_on(&mut *hold, &cand).await)?;
        hold.commit().await?;
        assert_eq!(blocked.await??, ReviewOutcome::Promoted(cand.clone()));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 0);
        Ok(())
    })
}

#[test]
fn candidate_lock_keys_ignore_a_text_domain_that_shadows_the_builtin_type() -> TestResult {
    run_pg(async {
        let at = 7_010;
        let (store, _, cand) = seed_price_drop_at(at).await?;
        let url = crate::testdb::database_url();
        let (real, evil) = (
            current_schema(&store).await?,
            crate::testdb::create_schema(&url).await,
        );
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "CREATE DOMAIN {evil}.text AS character(1)"
        )))
        .execute(store.pool())
        .await?;
        let (runner, _) = single_connection_store(format!("{evil}, {real}, pg_catalog")).await?;
        let mut tx = runner.pool().begin().await?;
        let cut: i32 = sqlx::query_scalar("SELECT pg_catalog.length($1::text)")
            .bind("abc")
            .fetch_one(&mut *tx)
            .await?;
        assert_eq!(
            cut, 1,
            "the shadowing domain must truncate unqualified text casts"
        );
        let (ch, m) = (&cand.channel, &cand.model);
        pv_ok(crate::store::lock_candidate(&mut tx, ch, m, UnixMillis(at)).await)?;
        let pid = backend_pid(&mut tx).await?;
        let keys = [
            format!("{evil}:5:qiniu:11:gpt-4o-mini:{at}"),
            format!("pricing.candidate:5:qiniu:11:gpt-4o-mini:{at}"),
        ];
        let mut want = Vec::new();
        for key in keys {
            let id: i64 = sqlx::query_scalar("SELECT hashtextextended($1, 0)")
                .bind(key)
                .fetch_one(store.pool())
                .await?;
            want.push(id);
        }
        for id in want {
            let held: i64 = sqlx::query_scalar(HELD_BY_BACKEND)
                .bind(vec![id])
                .bind(pid)
                .fetch_one(store.pool())
                .await?;
            assert_eq!(
                held, 1,
                "lock {id} with the shadowing domain in the search path"
            );
        }
        Ok(())
    })
}

async fn lock_ids_for(
    store: &PostgresPriceVersions,
    ch: &str,
    at: u64,
) -> Result<Vec<i64>, sqlx::Error> {
    let legacy = format!("{}:{ch}:11:gpt-4o-mini:{at}", ch.len());
    let new = format!("pricing.candidate:{legacy}");
    candidate_lock_ids(store, &legacy, &new).await
}

async fn held_by_backend(pool: &sqlx::PgPool, ids: &[i64], pid: i32) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(HELD_BY_BACKEND)
        .bind(ids)
        .bind(pid)
        .fetch_one(pool)
        .await
}

#[test]
fn review_candidate_releases_the_candidate_locks_on_every_outcome() -> TestResult {
    run_pg(async {
        let at = 7_006;
        let store = fresh_store().await?;
        let (runner, pid) = single_connection_store(current_schema(&store).await?).await?;
        let ch = format!("qiniu-{pid}");
        let (_, cand) = seed_price_drop_for(&store, &ch, at).await?;
        let ids = lock_ids_for(&store, &ch, at).await?;
        let sink = WriteAlertSink::new(Vec::new());
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let (strict, wide) = (ChangeThreshold::default(), ChangeThreshold::new(70)?);
        let steps = [
            ("q-1", strict, "queued"),
            ("q-1", strict, "duplicate id"),
            ("q-2", strict, "existing"),
            ("q-3", wide, "promoted"),
            ("q-4", strict, "recheck"),
        ];
        for (id, threshold, step) in steps {
            let mut input = check(id, at, ok_f, mapped, threshold);
            input.channel = cand.channel.clone();
            let outcome = runner.review_candidate(&input, &sink).await;
            assert_eq!(outcome.is_ok(), step != "duplicate id", "{step}");
            let held = held_by_backend(store.pool(), &ids, pid).await?;
            assert_eq!(held, 0, "locks still held by runner after {step}");
        }
        let mut conn = runner.pool().acquire().await?;
        assert_eq!(backend_pid(&mut conn).await?, pid);
        drop(conn);
        let mut other = store.pool().begin().await?;
        let (ch_id, m_id) = (&cand.channel, &cand.model);
        let locking = crate::store::lock_candidate(&mut other, ch_id, m_id, UnixMillis(at));
        let waited = tokio::time::timeout(std::time::Duration::from_secs(10), locking).await;
        pv_ok(waited.expect("other backend lock timed out"))?;
        let other_pid = backend_pid(&mut other).await?;
        assert_ne!(other_pid, pid);
        let other_held = held_by_backend(store.pool(), &ids, other_pid).await?;
        assert_eq!(
            other_held, 2,
            "expected both candidate locks on other backend"
        );
        let runner_held = held_by_backend(store.pool(), &ids, pid).await?;
        assert_eq!(
            runner_held, 0,
            "other backend lock must not look like a leak"
        );
        other.rollback().await?;
        Ok(())
    })
}

#[test]
fn review_candidate_recheck_returns_promoted_when_live_row_exists_before_enqueue() -> TestResult {
    run_pg(async {
        let at = 7_011;
        let store = fresh_store().await?;
        let (runner, pid) = single_connection_store(current_schema(&store).await?).await?;
        let ch = format!("qiniu-{pid}");
        let mut cand = selling("c-zero", at, prices(Currency::Usd, 0, 0, 100));
        cand.channel = ChannelId(ch.clone());
        pv_ok(store.insert_candidate(cand.clone()).await)?;
        pv_ok(store.insert_selling(cand.clone()).await)?;
        let strict = ChangeThreshold::default();
        let verdict = runner
            .evaluate_candidate(&cand.channel, &cand.model, UnixMillis(at), strict)
            .await?;
        assert!(matches!(
            verdict,
            crate::promote::CandidateDecision::Blocked(_)
        ));
        let ids = lock_ids_for(&store, &ch, at).await?;
        let sink = WriteAlertSink::new(Vec::new());
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let mut input = check("q-recheck-promoted", at, ok_f, mapped, strict);
        input.channel = cand.channel.clone();
        let got = runner.review_candidate(&input, &sink).await?;
        assert_eq!(got, ReviewOutcome::Promoted(cand));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 0);
        assert_eq!(count(store.pool(), "pending_auto_promotions").await, 0);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        assert_eq!(alert_text(sink)?, "");
        let held = held_by_backend(store.pool(), &ids, pid).await?;
        assert_eq!(held, 0, "locks still held after enqueue promoted");
        let mut conn = runner.pool().acquire().await?;
        assert_eq!(backend_pid(&mut conn).await?, pid);
        Ok(())
    })
}

#[test]
fn candidate_locks_of_different_candidates_do_not_block_each_other() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let mut hold = store.pool().begin().await?;
        pv_ok(crate::store::lock_candidate(&mut hold, &ch, &m, UnixMillis(7_007)).await)?;
        let (other_ch, other_m) = (ChannelId("direct".into()), ModelId("gpt-4o".into()));
        let others = [
            (&ch, &m, 7_008),
            (&other_ch, &m, 7_007),
            (&ch, &other_m, 7_007),
        ];
        for (channel, model, at) in others {
            let mut tx = store.pool().begin().await?;
            let locking = crate::store::lock_candidate(&mut tx, channel, model, UnixMillis(at));
            let waited = tokio::time::timeout(std::time::Duration::from_secs(10), locking).await;
            pv_ok(waited.expect("a different candidate must not wait for the held lock"))?;
        }
        Ok(())
    })
}

#[test]
fn review_candidate_reads_back_the_row_a_non_locking_writer_inserted_first() -> TestResult {
    run_pg(async {
        let (at, at_i) = (7_009_u64, 7_009_i64);
        let (store, _, _) = seed_price_drop_at(at).await?;
        let mut other = store.pool().begin().await?;
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "VALUES ('q-other', 'qiniu', 'gpt-4o-mini', $1, $1, 'price_change:input')",
        ))
        .bind(at_i)
        .execute(&mut *other)
        .await?;
        let holder_pid = backend_pid(&mut other).await?;
        let (runner, pid) = single_connection_store(current_schema(&store).await?).await?;
        let sink = std::sync::Arc::new(WriteAlertSink::new(Vec::new()));
        let queued = {
            let sink = std::sync::Arc::clone(&sink);
            let input = check(
                "q-late",
                at,
                FetchStatus::Succeeded,
                MappingStatus::Mapped,
                ChangeThreshold::default(),
            );
            tokio::spawn(async move { runner.review_candidate(&input, sink.as_ref()).await })
        };
        wait_until_blocked(store.pool(), WAITING_ON_TRANSACTION, pid, holder_pid).await;
        assert!(!queued.is_finished());
        other.commit().await?;
        let got = queued.await??;
        let ReviewOutcome::Queued(entry) = got else {
            panic!("expected queued, got {got:?}");
        };
        assert_eq!(entry.id, "q-other");
        assert_eq!(pv_ok(store.pending_confirmations().await)?, vec![entry]);
        let sink = std::sync::Arc::try_unwrap(sink).expect("single owner");
        assert_eq!(alert_text(sink)?, "");
        Ok(())
    })
}

#[test]
fn review_candidate_queues_a_blocked_candidate_when_another_row_is_live_at_its_time() -> TestResult
{
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let manual = SellingPriceVersion {
            id: SellingPriceVersionId("s-200".into()),
            effective_at: UnixMillis(200),
            ..old
        };
        pv_ok(store.insert_selling(manual.clone()).await)?;
        let sink = WriteAlertSink::new(Vec::new());
        let input = check(
            "q-1",
            200,
            FetchStatus::Succeeded,
            MappingStatus::Mapped,
            ChangeThreshold::default(),
        );
        let got = store.review_candidate(&input, &sink).await?;
        let ReviewOutcome::Queued(entry) = got else {
            panic!("expected queued, got {got:?}");
        };
        assert_eq!(entry.candidate_at, Some(UnixMillis(200)));
        assert_eq!(pv_ok(store.pending_confirmations().await)?, vec![entry]);
        assert_eq!(
            selling_row(&store, &cand.channel, &cand.model, 200).await,
            manual
        );
        assert_eq!(alert_text(sink)?.lines().count(), 1);
        Ok(())
    })
}

#[test]
fn pending_conflict_recovery_reads_existing_and_preserves_errors() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        insert_raw_pending(pool, "q-sql", "qiniu", "gpt-4o-mini", Some(200)).await?;
        insert_raw_pending(pool, "q-null", "qiniu", "gpt-4o", None).await?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let other_m = ModelId("gpt-4o".into());
        let found = pv_ok(store.pending_by_candidate(&ch, &m, UnixMillis(200)).await)?;
        let existing = found.expect("existing pending");
        assert_eq!(existing.id, "q-sql");
        let other_got = store
            .pending_by_candidate(&ch, &other_m, UnixMillis(200))
            .await;
        assert_eq!(pv_ok(other_got)?, None);
        let empty_ch = ChannelId(String::new());
        let nul_m = ModelId("gpt\0x".into());
        let bad_empty = store
            .pending_by_candidate(&empty_ch, &m, UnixMillis(200))
            .await;
        assert_err_code(bad_empty, "empty");
        let bad_nul = store
            .pending_by_candidate(&ch, &nul_m, UnixMillis(200))
            .await;
        assert_err_code(bad_nul, "nul");
        let bad_clock = store
            .pending_by_candidate(&ch, &m, UnixMillis(u64::MAX))
            .await;
        assert_err_code(bad_clock, "clock");

        let sink = WriteAlertSink::new(Vec::new());
        let dup = PendingConfirmation {
            id: "q-race".into(),
            channel: ch.clone(),
            model: m.clone(),
            candidate_at: Some(UnixMillis(200)),
            created_at: UnixMillis(200),
            reasons: vec!["price_change:input".into()],
        };
        assert_err_code(store.insert_pending(&dup).await, "duplicate");
        let recovered = store.insert_pending_or_existing(dup.clone(), &sink).await?;
        assert_eq!(recovered, ReviewOutcome::Queued(existing.clone()));
        assert_eq!(count(pool, "pending_confirmations").await, 2);
        let same_id = PendingConfirmation {
            id: "q-sql".into(),
            candidate_at: Some(UnixMillis(300)),
            ..dup
        };
        let id_err = store.insert_pending_or_existing(same_id, &sink).await;
        let Err(PromoteError::Store(err)) = id_err else {
            panic!("expected duplicate id, got {id_err:?}");
        };
        assert_eq!(code(&err), "id");
        assert_eq!(alert_text(sink)?, "");

        let orig = || PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt);
        let u200 = UnixMillis(200);
        let got = store
            .pending_after_conflict("q-race", &ch, &m, u200, orig())
            .await?;
        assert_eq!(got, ReviewOutcome::Queued(existing));
        let missing = store
            .pending_after_conflict("q-race", &ch, &m, UnixMillis(999), orig())
            .await;
        let Err(PromoteError::Store(err)) = missing else {
            panic!("expected original duplicate error, got {missing:?}");
        };
        assert_eq!(code(&err), "duplicate");
        let query_err = store
            .pending_after_conflict("q-race", &empty_ch, &m, u200, orig())
            .await;
        let Err(PromoteError::Store(err)) = query_err else {
            panic!("expected query error, got {query_err:?}");
        };
        assert_eq!(code(&err), "empty");
        let same_id = store
            .pending_after_conflict("q-sql", &ch, &m, u200, orig())
            .await;
        let Err(PromoteError::Store(err)) = same_id else {
            panic!("expected duplicate id, got {same_id:?}");
        };
        assert_eq!(code(&err), "id");
        Ok(())
    })
}

fn pending_row(
    id: &str,
    channel: &str,
    model: &str,
    candidate_at: Option<u64>,
    created_at: u64,
    reasons: &[&str],
) -> PendingConfirmation {
    PendingConfirmation {
        id: id.into(),
        channel: ChannelId(channel.into()),
        model: ModelId(model.into()),
        candidate_at: candidate_at.map(UnixMillis),
        created_at: UnixMillis(created_at),
        reasons: reasons.iter().map(|reason| (*reason).to_owned()).collect(),
    }
}

async fn assert_latest_pending_input_validation(store: &PostgresPriceVersions) {
    let cases = [
        ("", "gpt-4o", 500, "empty"),
        ("qiniu", "", 500, "empty"),
        ("qi\0niu", "gpt-4o", 500, "nul"),
        ("qiniu", "gpt\0x", 500, "nul"),
        ("qiniu", "gpt-4o", u64::MAX, "clock"),
        ("", "gpt-4o", u64::MAX, "empty"),
        ("qi\0niu", "gpt-4o", u64::MAX, "nul"),
    ];
    for (chan, mdl, ts, want) in cases {
        let res = store
            .latest_pending_candidate(
                &ChannelId(chan.into()),
                &ModelId(mdl.into()),
                UnixMillis(ts),
            )
            .await;
        assert_err_code(res, want);
    }
}

async fn seed_latest_pending_non_matching(
    store: &PostgresPriceVersions,
) -> Result<(PendingConfirmation, PendingConfirmation), String> {
    let null_early = pending_row("p-null-1", "qiniu", "gpt-4o", None, 50, &["fetch_failed"]);
    let null_late = pending_row(
        "p-null-2",
        "qiniu",
        "gpt-4o",
        None,
        2_000,
        &["mapping_failed"],
    );
    let other_ch_row = pending_row(
        "p-other-ch",
        "other-ch",
        "gpt-4o",
        Some(200),
        200,
        &["price_change:input"],
    );
    let other_mdl_row = pending_row(
        "p-other-mdl",
        "qiniu",
        "gpt-4o-mini",
        Some(250),
        250,
        &["price_change:output"],
    );
    for row in [&null_early, &null_late, &other_ch_row, &other_mdl_row] {
        pv_ok(store.insert_pending(row).await)?;
    }
    Ok((other_ch_row, other_mdl_row))
}

#[test]
fn latest_pending_candidate_filters_by_key_time_and_non_null() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let target_chan = ChannelId("qiniu".into());
        let foreign_chan = ChannelId("other-ch".into());
        let target_model = ModelId("gpt-4o".into());
        let foreign_model = ModelId("gpt-4o-mini".into());

        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(&target_chan, &target_model, UnixMillis(1_000))
                    .await
            )?,
            None
        );

        let (other_ch_row, other_mdl_row) = seed_latest_pending_non_matching(&store).await?;
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(&target_chan, &target_model, UnixMillis(1_000))
                    .await
            )?,
            None
        );

        let middle = pending_row(
            "p-mid",
            "qiniu",
            "gpt-4o",
            Some(200),
            900,
            &["price_change:input"],
        );
        let early = pending_row(
            "p-early",
            "qiniu",
            "gpt-4o",
            Some(100),
            1_000,
            &["price_change:output"],
        );
        let newest = pending_row(
            "p-newest",
            "qiniu",
            "gpt-4o",
            Some(400),
            400,
            &["price_change:input", "price_change:output"],
        );
        for row in [&middle, &early, &newest] {
            pv_ok(store.insert_pending(row).await)?;
        }

        let max_at = u64::try_from(i64::MAX)?;
        let expected = [
            (99, None),
            (100, Some(&early)),
            (199, Some(&early)),
            (200, Some(&middle)),
            (399, Some(&middle)),
            (400, Some(&newest)),
            (max_at, Some(&newest)),
        ];
        for (ts, want) in expected {
            let got = pv_ok(
                store
                    .latest_pending_candidate(&target_chan, &target_model, UnixMillis(ts))
                    .await,
            )?;
            assert_eq!(got.as_ref(), want, "at={ts}");
        }

        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(&foreign_chan, &target_model, UnixMillis(1_000))
                    .await
            )?,
            Some(other_ch_row)
        );
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(&target_chan, &foreign_model, UnixMillis(1_000))
                    .await
            )?,
            Some(other_mdl_row)
        );
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(
                        &ChannelId("absent-ch".into()),
                        &target_model,
                        UnixMillis(1_000),
                    )
                    .await
            )?,
            None
        );

        assert_latest_pending_input_validation(&store).await;
        Ok(())
    })
}

async fn seed_latest_pending_noise(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'noise:model:' || g::text, 'qiniu', 'gpt-noise-' || g::text, ",
        "10000 + g, 10000 + g, 'price_change:input' ",
        "FROM generate_series(1, 1000) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'noise:null:' || g::text, 'qiniu', 'null-model-' || g::text, ",
        "NULL, 20000 + g, 'mapping_failed' ",
        "FROM generate_series(1, 500) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'noise:chan:' || g::text, 'ch-noise-' || lpad(g::text, 4, '0'), ",
        "'gpt-4o', 30000 + g, 30000 + g, 'price_change:output' ",
        "FROM generate_series(1, 500) AS g",
    ))
    .execute(pool)
    .await?;
    Ok(())
}

#[test]
fn latest_pending_candidate_uses_partial_unique_index_without_seq_scan() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        seed_latest_pending_noise(pool).await?;
        let older = pending_row(
            "target-100",
            "qiniu",
            "gpt-4o",
            Some(100),
            100,
            &["price_change:input"],
        );
        let latest = pending_row(
            "target-300",
            "qiniu",
            "gpt-4o",
            Some(300),
            300,
            &["price_change:input"],
        );
        let without_cand = pending_row(
            "target-null",
            "qiniu",
            "gpt-4o",
            None,
            400,
            &["fetch_failed"],
        );
        for row in [&older, &latest, &without_cand] {
            pv_ok(store.insert_pending(row).await)?;
        }
        sqlx::query("ANALYZE pending_confirmations")
            .execute(pool)
            .await?;

        let target_chan = ChannelId("qiniu".into());
        let target_model = ModelId("gpt-4o".into());
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(&target_chan, &target_model, UnixMillis(250))
                    .await
            )?,
            Some(older)
        );
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(&target_chan, &target_model, UnixMillis(500))
                    .await
            )?,
            Some(latest)
        );
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(
                        &target_chan,
                        &ModelId("gpt-missing".into()),
                        UnixMillis(500),
                    )
                    .await
            )?,
            None
        );
        assert_eq!(
            pv_ok(
                store
                    .latest_pending_candidate(
                        &ChannelId("ch-missing".into()),
                        &target_model,
                        UnixMillis(500),
                    )
                    .await
            )?,
            None
        );

        let explain_sql = format!("EXPLAIN {}", crate::store::SELECT_LATEST_PENDING_CANDIDATE);
        for (chan, mdl, ts) in [
            ("qiniu", "gpt-4o", 500_i64),
            ("qiniu", "gpt-missing", 500_i64),
            ("ch-missing", "gpt-4o", 500_i64),
        ] {
            let lines: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(explain_sql.clone()))
                .bind(chan)
                .bind(mdl)
                .bind(ts)
                .fetch_all(pool)
                .await?;
            let plan = lines.join("\n");
            assert!(
                plan.contains("pending_confirmations_candidate_key"),
                "{plan}"
            );
            assert!(!plan.contains("Seq Scan"), "{plan}");
        }
        Ok(())
    })
}

#[test]
fn pending_conflict_read_back_prefers_the_id_hit_over_the_candidate_row() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "VALUES ('q-sql', 'qiniu', 'gpt-4o-mini', 200, 100, 'price_change:input')",
        ))
        .execute(pool)
        .await?;
        let (ch, m) = (ChannelId("qiniu".into()), ModelId("gpt-4o-mini".into()));
        let (u200, orig) = (UnixMillis(200), || {
            PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt)
        });
        let mut late = pool.begin().await?;
        sqlx::query(concat!(
            "INSERT INTO pending_confirmations ",
            "(id, channel, model, candidate_at, created_at, reasons) ",
            "VALUES ('q-id', 'qiniu', 'gpt-4o-mini', 300, 200, 'price_change:input')",
        ))
        .execute(&mut *late)
        .await?;
        let before = store
            .pending_after_conflict("q-id", &ch, &m, u200, orig())
            .await?;
        assert!(matches!(before, ReviewOutcome::Queued(ref found) if found.id == "q-sql"));
        late.commit().await?;
        let after = store
            .pending_after_conflict("q-id", &ch, &m, u200, orig())
            .await;
        let Err(PromoteError::Store(err)) = after else {
            panic!("expected duplicate id, got {after:?}");
        };
        assert_eq!(code(&err), "id");
        Ok(())
    })
}

fn pending_entry(id: &str, cand: &SellingPriceVersion, at: u64) -> PendingConfirmation {
    PendingConfirmation {
        id: id.into(),
        channel: cand.channel.clone(),
        model: cand.model.clone(),
        candidate_at: Some(UnixMillis(at)),
        created_at: UnixMillis(900),
        reasons: vec!["price_change:input".into()],
    }
}

#[test]
fn enqueue_checks_pending_rows_before_the_live_price() -> TestResult {
    run_pg(async {
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let (strict, wide) = (ChangeThreshold::default(), ChangeThreshold::new(70)?);
        let sink = WriteAlertSink::new(Vec::new());
        let (store, _, cand) = seed_price_drop_at(7_007).await?;
        let first = store
            .review_candidate(&check("q-1", 7_007, ok_f, mapped, strict), &sink)
            .await?;
        let ReviewOutcome::Queued(pending) = first else {
            panic!("expected queued, got {first:?}");
        };
        let second = store
            .review_candidate(&check("q-2", 7_007, ok_f, mapped, wide), &sink)
            .await?;
        assert_eq!(second, ReviewOutcome::Promoted(cand.clone()));
        let late = store
            .enqueue_candidate(&pending_entry("q-3", &cand, 7_007), UnixMillis(7_007))
            .await;
        assert!(
            matches!(late, Ok(crate::store::CandidateEnqueue::Existing(ref e)) if *e == pending)
        );
        let same_id = store
            .enqueue_candidate(&pending_entry("q-1", &cand, 7_007), UnixMillis(7_007))
            .await;
        assert!(matches!(
            same_id,
            Err(PriceVersionError::Storage(StoreError::DuplicateId))
        ));
        let (other, _, live) = seed_price_drop_at(7_008).await?;
        let done = other
            .review_candidate(&check("q-4", 7_008, ok_f, mapped, wide), &sink)
            .await?;
        assert_eq!(done, ReviewOutcome::Promoted(live.clone()));
        let none = other
            .enqueue_candidate(&pending_entry("q-5", &live, 7_008), UnixMillis(7_008))
            .await;
        assert!(matches!(none, Ok(crate::store::CandidateEnqueue::Promoted(ref v)) if *v == live));
        Ok(())
    })
}

#[test]
fn review_candidate_auto_promotes_queued_candidate_with_audit_and_is_idempotent() -> TestResult {
    run_pg(async {
        let (store, old, cand) = seed_price_drop().await?;
        let (ch, m) = (&cand.channel, &cand.model);
        let (ok_f, mapped) = (FetchStatus::Succeeded, MappingStatus::Mapped);
        let strict = ChangeThreshold::default();
        let wide = ChangeThreshold::new(70)?;
        let sink = WriteAlertSink::new(Vec::new());

        let c_block = check("q-1", 200, ok_f, mapped, strict);
        let queued = store.review_candidate(&c_block, &sink).await?;
        assert!(matches!(queued, ReviewOutcome::Queued(_)));
        assert_eq!(count(store.pool(), "pending_auto_promotions").await, 0);

        for (bad_id, want) in [("", "empty"), ("q-\0x", "nul")] {
            let bad = check(bad_id, 200, ok_f, mapped, wide);
            let res = store.review_candidate(&bad, &sink).await;
            let Err(PromoteError::Store(err)) = res else {
                panic!("expected {want}, got {res:?}");
            };
            assert_eq!(code(&err), want);
            assert_eq!(selling_row(&store, ch, m, 200).await, old);
            assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
            assert_eq!(count(store.pool(), "pending_auto_promotions").await, 0);
        }

        let c_pass = check("q-2", 200, ok_f, mapped, wide);
        let promoted = store.review_candidate(&c_pass, &sink).await?;
        assert_eq!(promoted, ReviewOutcome::Promoted(cand.clone()));
        assert_eq!(selling_row(&store, ch, m, 200).await, cand);
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        assert_eq!(count(store.pool(), "pending_confirmations").await, 1);
        let want_row = (
            "q-1".to_owned(),
            "qiniu".to_owned(),
            "gpt-4o-mini".to_owned(),
            200,
            "c-200".to_owned(),
            "q-2".to_owned(),
            200,
        );
        assert_eq!(audit_rows(store.pool()).await?, vec![want_row.clone()]);
        reject_table(store.pool(), "pending_auto_promotions", "1").await;

        for (id, threshold) in [("q-3", wide), ("q-4", strict)] {
            let retry = check(id, 200, ok_f, mapped, threshold);
            let again = store.review_candidate(&retry, &sink).await?;
            assert_eq!(again, ReviewOutcome::Promoted(cand.clone()));
        }
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        assert_eq!(audit_rows(store.pool()).await?, vec![want_row.clone()]);

        let pool = store.pool();
        let (u200, umax) = (UnixMillis(200), UnixMillis(u64::MAX));
        let idem = crate::store::record_auto_promotion(pool, "q-1", &cand, "q-direct", u200).await;
        pv_ok(idem)?;
        assert_eq!(audit_rows(pool).await?, vec![want_row]);
        let bad_clk = crate::store::record_auto_promotion(pool, "q-1", &cand, "q-clk", umax).await;
        assert_err_code(bad_clk, "clock");
        assert_eq!(alert_text(sink)?.lines().count(), 1);
        Ok(())
    })
}

#[test]
fn review_candidate_skips_audit_without_pending_or_after_manual_confirm() -> TestResult {
    run_pg(async {
        let (store, _, cand) = seed_price_drop().await?;
        let (ok_f, fail_f) = (FetchStatus::Succeeded, FetchStatus::Failed);
        let mapped = MappingStatus::Mapped;
        let wide = ChangeThreshold::new(70)?;
        let sink = WriteAlertSink::new(Vec::new());

        let c_pass = check("q-pass", 200, ok_f, mapped, wide);
        let r_pass = store.review_candidate(&c_pass, &sink).await?;
        assert_eq!(r_pass, ReviewOutcome::Promoted(cand));
        assert_eq!(count(store.pool(), "pending_confirmations").await, 0);
        assert_eq!(count(store.pool(), "pending_auto_promotions").await, 0);

        let (store_null, _, cand_null) = seed_price_drop().await?;
        let c_fail = check("q-fail", 200, fail_f, mapped, wide);
        let r_fail = store_null.review_candidate(&c_fail, &sink).await?;
        assert!(matches!(r_fail, ReviewOutcome::Queued(_)));
        let c_after_null = check("q-after-null", 200, ok_f, mapped, wide);
        let r_after = store_null.review_candidate(&c_after_null, &sink).await?;
        assert_eq!(r_after, ReviewOutcome::Promoted(cand_null));
        assert_eq!(count(store_null.pool(), "pending_confirmations").await, 1);
        assert_eq!(count(store_null.pool(), "pending_auto_promotions").await, 0);

        let (store_manual, _, cand_manual) = seed_price_drop().await?;
        let (ch, m) = (&cand_manual.channel, &cand_manual.model);
        let strict = ChangeThreshold::default();
        let c_block = check("q-m1", 200, ok_f, mapped, strict);
        let r_block = store_manual.review_candidate(&c_block, &sink).await?;
        assert!(matches!(r_block, ReviewOutcome::Queued(_)));
        let u200 = UnixMillis(200);
        let confirmed = store_manual.confirm_candidate(ch, m, u200, u200).await?;
        assert_eq!(confirmed, cand_manual);
        let c_recheck = check("q-m2", 200, ok_f, mapped, wide);
        let r_recheck = store_manual.review_candidate(&c_recheck, &sink).await?;
        assert_eq!(r_recheck, ReviewOutcome::Promoted(cand_manual));
        assert_eq!(
            count(store_manual.pool(), "pending_auto_promotions").await,
            0
        );
        Ok(())
    })
}

#[test]
fn selling_and_candidate_rows_keep_cost_apart_from_selling() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let mut row = selling("s-cost", 100, prices(Currency::Usd, 105, 21, 420));
        row.cost = prices(Currency::Usd, 100, 20, 400);
        let (ch, m) = (row.channel.clone(), row.model.clone());
        pv_ok(store.insert_selling(row.clone()).await)?;
        pv_ok(store.insert_candidate(row.clone()).await)?;
        assert_eq!(
            pv_ok(store.selling_at(&ch, &m, UnixMillis(100)).await)?,
            row
        );
        assert_eq!(
            pv_ok(store.candidate_at(&ch, &m, UnixMillis(100)).await)?,
            row
        );
        let table = pv_ok(store.selling_table_at(&ch, UnixMillis(100)).await)?;
        assert_eq!(table, [row.clone()]);
        let mut mixed = selling("s-mixed", 200, prices(Currency::Usd, 105, 21, 420));
        mixed.cost.output.currency = Currency::Cny;
        expect_code(store.insert_selling(mixed.clone()).await, "mixed");
        expect_code(store.insert_candidate(mixed).await, "mixed");
        let mut big = selling("s-big", 200, prices(Currency::Usd, 105, 21, 420));
        big.cost.cached_input.minor_units = above_i64();
        expect_code(store.insert_selling(big).await, "minor");
        assert_eq!(count(store.pool(), "selling_price_versions").await, 1);
        assert_eq!(count(store.pool(), "selling_candidate_versions").await, 1);
        let bad = "UPDATE selling_candidate_versions SET cost_currency = 'EUR'";
        sqlx::query("ALTER TABLE selling_candidate_versions DISABLE TRIGGER USER")
            .execute(store.pool())
            .await?;
        sqlx::query("ALTER TABLE selling_candidate_versions DROP CONSTRAINT selling_candidate_versions_cost_currency_check")
            .execute(store.pool())
            .await?;
        sqlx::query(bad).execute(store.pool()).await?;
        expect_code(
            store.candidate_at(&ch, &m, UnixMillis(100)).await,
            "corrupt",
        );
        Ok(())
    })
}

const MIG_0011: &str = include_str!("../migrations/0011_selling_cost.sql");
const INSERT_OLD_SELLING: &str = concat!(
    "INSERT INTO {table} (id, channel, model, input_currency, input_minor, ",
    "cached_input_currency, cached_input_minor, output_currency, output_minor, ",
    "effective_at, official, discount) VALUES ",
    "($1, 'qiniu', 'gpt-4o-mini', 'USD', 1, 'USD', 1, 'USD', 1, $2, $3, $4)",
);
const COST_AFTER_0011: &str = concat!(
    "SELECT id || ':' || cost_currency || ',' || cost_input_minor || ',' || ",
    "cost_cached_input_minor || ',' || cost_output_minor FROM {table} ORDER BY id",
);
const SELLING_SNAPSHOT: &str = concat!(
    "SELECT id || ',' || channel || ',' || model || ',' || ",
    "input_currency || ',' || input_minor || ',' || ",
    "cached_input_currency || ',' || cached_input_minor || ',' || ",
    "output_currency || ',' || output_minor || ',' || ",
    "effective_at || ',' || official || ',' || discount FROM {table} ORDER BY id",
);
const REJECT_TRIGGERS: &str = concat!(
    "SELECT tgname::text || ':' || tgenabled::text FROM pg_trigger ",
    "WHERE tgrelid IN ('selling_price_versions'::regclass, ",
    "'selling_candidate_versions'::regclass) ",
    "AND tgname LIKE '%reject_update' ORDER BY tgname",
);

async fn seed_official_and_discount(store: &PostgresPriceVersions) -> TestResult {
    let off = official("o-100", 100, prices(Currency::Usd, 1_000, 101, 4_001));
    pv_ok(store.insert_official(off).await)?;
    pv_ok(
        store
            .insert_discount(discount("d-9", DiscountScope::Channel, 100, 9))
            .await,
    )?;
    Ok(())
}

async fn rewind_selling_cost(pool: &sqlx::PgPool) -> TestResult {
    for table in ["selling_price_versions", "selling_candidate_versions"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {table} DROP COLUMN cost_currency, DROP COLUMN cost_input_minor, DROP COLUMN cost_cached_input_minor, DROP COLUMN cost_output_minor"
        )))
        .execute(pool)
        .await?;
    }
    Ok(())
}

async fn insert_pre_0011_row(
    pool: &sqlx::PgPool,
    table: &str,
    row: (&str, i64, &str, &str),
) -> TestResult {
    sqlx::query(sqlx::AssertSqlSafe(
        INSERT_OLD_SELLING.replace("{table}", table),
    ))
    .bind(row.0)
    .bind(row.1)
    .bind(row.2)
    .bind(row.3)
    .execute(pool)
    .await?;
    Ok(())
}

fn selling_snapshot(table: &str) -> String {
    SELLING_SNAPSHOT.replace("{table}", table)
}

fn missing_source_sql(table: &str, kind: &str) -> String {
    let (source, column, skip) = match kind {
        "official" => ("official_price_versions", "s.official", ""),
        "discount" => (
            "discount_versions",
            "s.discount",
            " AND s.discount <> 'pricing:no-discount'",
        ),
        other => panic!("{other}"),
    };
    format!(
        "SELECT s.id FROM {table} s WHERE NOT EXISTS (SELECT 1 FROM {source} t WHERE t.id = {column}){skip} ORDER BY s.id"
    )
}

struct Pre0011Row {
    table: &'static str,
    id: &'static str,
    at: i64,
    official: &'static str,
    discount: &'static str,
}

const fn pre_row(
    table: &'static str,
    id: &'static str,
    at: i64,
    official: &'static str,
    discount: &'static str,
) -> Pre0011Row {
    Pre0011Row {
        table,
        id,
        at,
        official,
        discount,
    }
}

async fn drop_migration_0011(pool: &sqlx::PgPool) -> TestResult {
    sqlx::query("DELETE FROM _pricing_sqlx_migrations WHERE version >= 11")
        .execute(pool)
        .await?;
    sqlx::query("DROP INDEX IF EXISTS pending_confirmations_null_candidate_idx")
        .execute(pool)
        .await?;
    rewind_selling_cost(pool).await
}

async fn migration_0011_rejects_missing_source(
    orphan: Pre0011Row,
    kind: &str,
    extras: &[Pre0011Row],
) -> TestResult {
    let broken = fresh_store().await?;
    let pool = broken.pool();
    seed_official_and_discount(&broken).await?;
    drop_migration_0011(pool).await?;
    insert_pre_0011_row(
        pool,
        orphan.table,
        (orphan.id, orphan.at, orphan.official, orphan.discount),
    )
    .await?;
    for row in extras {
        insert_pre_0011_row(
            pool,
            row.table,
            (row.id, row.at, row.official, row.discount),
        )
        .await?;
    }
    assert_eq!(
        scalar(pool, &missing_source_sql(orphan.table, kind)).await,
        orphan.id
    );
    let before_sold = scalar(pool, &selling_snapshot("selling_price_versions")).await;
    let before_cand = scalar(pool, &selling_snapshot("selling_candidate_versions")).await;
    let Err(StoreError::Migrate(error)) = broken.migrate().await else {
        panic!("expected a failed migration");
    };
    let sqlx::migrate::MigrateError::ExecuteMigration(sqlx::Error::Database(db), 11) = *error
    else {
        panic!("expected migration 11 to fail in the database, got {error:?}");
    };
    assert_eq!(db.code().as_deref(), Some("23502"));
    assert_eq!(db.table(), Some(orphan.table));
    assert_eq!(
        db.try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
            .and_then(sqlx::postgres::PgDatabaseError::column),
        Some("cost_currency")
    );
    assert_eq!(
        scalar(
            pool,
            "SELECT max(version)::text FROM _pricing_sqlx_migrations"
        )
        .await,
        "10"
    );
    let added = concat!(
        "SELECT count(*)::text FROM information_schema.columns ",
        "WHERE table_schema = current_schema() AND starts_with(column_name, 'cost_')",
    );
    assert_eq!(scalar(pool, added).await, "0");
    assert_eq!(
        scalar(pool, REJECT_TRIGGERS).await,
        "selling_candidate_versions_reject_update:O|selling_price_versions_reject_update:O"
    );
    assert_eq!(
        scalar(pool, &selling_snapshot("selling_price_versions")).await,
        before_sold
    );
    assert_eq!(
        scalar(pool, &selling_snapshot("selling_candidate_versions")).await,
        before_cand
    );
    Ok(())
}

#[test]
fn migration_0011_backfills_cost_from_official_and_discount() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        seed_official_and_discount(&store).await?;
        rewind_selling_cost(pool).await?;
        insert_pre_0011_row(pool, "selling_price_versions", ("s-1", 100, "o-100", "d-9")).await?;
        insert_pre_0011_row(
            pool,
            "selling_price_versions",
            ("s-2", 200, "o-100", NO_DISCOUNT_VERSION_ID),
        )
        .await?;
        insert_pre_0011_row(
            pool,
            "selling_candidate_versions",
            ("c-1", 100, "o-100", "d-9"),
        )
        .await?;
        sqlx::raw_sql(MIG_0011).execute(pool).await?;
        let sold = scalar(
            pool,
            &COST_AFTER_0011.replace("{table}", "selling_price_versions"),
        )
        .await;
        assert_eq!(sold, "s-1:USD,900,91,3601|s-2:USD,1000,101,4001");
        let cands = scalar(
            pool,
            &COST_AFTER_0011.replace("{table}", "selling_candidate_versions"),
        )
        .await;
        assert_eq!(cands, "c-1:USD,900,91,3601");
        let update = sqlx::query("UPDATE selling_price_versions SET cost_input_minor = 1")
            .execute(pool)
            .await;
        assert!(update.is_err(), "update trigger must be back on");

        migration_0011_rejects_missing_source(
            pre_row("selling_price_versions", "s-x", 100, "o-missing", "d-9"),
            "official",
            &[],
        )
        .await?;
        migration_0011_rejects_missing_source(
            pre_row("selling_price_versions", "s-y", 100, "o-100", "d-missing"),
            "discount",
            &[pre_row(
                "selling_price_versions",
                "s-ok",
                200,
                "o-100",
                NO_DISCOUNT_VERSION_ID,
            )],
        )
        .await?;
        migration_0011_rejects_missing_source(
            pre_row("selling_candidate_versions", "c-x", 100, "o-missing", "d-9"),
            "official",
            &[pre_row(
                "selling_price_versions",
                "s-ok",
                100,
                "o-100",
                "d-9",
            )],
        )
        .await?;
        Ok(())
    })
}

async fn insert_raw_pending_with_reason(
    pool: &sqlx::PgPool,
    id: &str,
    channel: &str,
    model: &str,
    candidate_at: Option<i64>,
    reasons: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "VALUES ($1, $2, $3, $4, 100, $5)",
    ))
    .bind(id)
    .bind(channel)
    .bind(model)
    .bind(candidate_at)
    .bind(reasons)
    .execute(pool)
    .await?;
    Ok(())
}

async fn assert_null_candidate_index(pool: &sqlx::PgPool) {
    let idx_def = scalar(
        pool,
        concat!(
            "SELECT indexdef FROM pg_indexes ",
            "WHERE schemaname = current_schema() ",
            "AND tablename = 'pending_confirmations' ",
            "AND indexname = 'pending_confirmations_null_candidate_idx'",
        ),
    )
    .await;
    assert!(idx_def.contains("USING btree"), "{idx_def}");
    assert!(
        idx_def.contains("channel, model, reasons, id COLLATE"),
        "{idx_def}"
    );
    assert!(idx_def.contains("\"C\""), "{idx_def}");
    assert!(
        idx_def.contains("WHERE (candidate_at IS NULL)"),
        "{idx_def}"
    );
}

async fn assert_numeric_suffix_input_validation(store: &PostgresPriceVersions) {
    let ch = ChannelId("ch-qiniu-1".into());
    let model = ModelId("*".into());
    let fetch = [BlockReason::FetchFailed];
    let cases = [
        ("", "*", &fetch[..], "p:", "empty"),
        ("ch-qiniu-1", "", &fetch[..], "p:", "empty"),
        ("ch-qiniu-1", "*", &fetch[..], "", "empty"),
        ("ch-qiniu-1", "*", &[], "p:", "empty"),
        ("ch\0", "*", &fetch[..], "p:", "nul"),
        ("ch-qiniu-1", "*\0", &fetch[..], "p:", "nul"),
        ("ch-qiniu-1", "*", &fetch[..], "p\0:", "nul"),
    ];
    for (c, m, reasons, prefix, want) in cases {
        let res = store
            .has_pending_without_candidate_numeric_suffix(
                &ChannelId(c.into()),
                &ModelId(m.into()),
                reasons,
                prefix,
            )
            .await;
        assert_err_code(res, want);
    }
    assert!(pv_ok(
        store
            .has_pending_without_candidate_numeric_suffix(
                &ch,
                &model,
                &fetch,
                "onboard:fetch:10:ch-qiniu-1:*:",
            )
            .await
    )
    .expect("valid"));
}

const NUMERIC_SUFFIX_NEGATIVES: [(&str, &str, &str, Option<i64>, &str); 12] = [
    (
        "onboard:fetch:10:ch-qiniu-2:*",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:abc",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:100a",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:a100",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:100:1",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:+100",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:gpt-5:100",
        "ch-qiniu-2",
        "gpt-5",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:100",
        "ch-qiniu-2",
        "*",
        Some(100),
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:200",
        "ch-qiniu-2",
        "*",
        None,
        "mapping_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:300",
        "ch-other",
        "*",
        None,
        "fetch_failed",
    ),
    (
        "onboard:fetch:10:ch-qiniu-2:*:400",
        "ch-qiniu-2",
        "*",
        None,
        "fetch_failed,mapping_failed",
    ),
];

async fn assert_numeric_suffix_utf8_and_special(store: &PostgresPriceVersions) -> TestResult {
    let pool = store.pool();
    let star = ModelId("*".into());
    let fetch = [BlockReason::FetchFailed];
    let utf8 = ChannelId("渠".into());
    insert_raw_pending_with_reason(
        pool,
        "onboard:fetch:1:渠:*:7",
        "渠",
        "*",
        None,
        "fetch_failed",
    )
    .await?;
    assert!(!pv_ok(
        store
            .has_pending_without_candidate_numeric_suffix(
                &utf8,
                &star,
                &fetch,
                "onboard:fetch:3:渠:*:",
            )
            .await
    )?);
    insert_raw_pending_with_reason(
        pool,
        "onboard:fetch:3:渠:*:7",
        "渠",
        "*",
        None,
        "fetch_failed",
    )
    .await?;
    assert!(pv_ok(
        store
            .has_pending_without_candidate_numeric_suffix(
                &utf8,
                &star,
                &fetch,
                "onboard:fetch:3:渠:*:",
            )
            .await
    )?);
    insert_raw_pending_with_reason(
        pool,
        "onboard:fetch:6:a:b%_\\:*:42",
        "a:b%_\\",
        "*",
        None,
        "fetch_failed",
    )
    .await?;
    assert!(pv_ok(
        store
            .has_pending_without_candidate_numeric_suffix(
                &ChannelId("a:b%_\\".into()),
                &star,
                &fetch,
                "onboard:fetch:6:a:b%_\\:*:",
            )
            .await
    )?);
    Ok(())
}

#[test]
fn pending_numeric_suffix_matches_only_target_null_candidate_rows() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        assert_null_candidate_index(pool).await;
        for (id, channel, model, candidate_at, reasons) in NUMERIC_SUFFIX_NEGATIVES {
            insert_raw_pending_with_reason(pool, id, channel, model, candidate_at, reasons).await?;
        }
        let star = ModelId("*".into());
        let fetch = [BlockReason::FetchFailed];
        let ch2 = ChannelId("ch-qiniu-2".into());
        assert!(!pv_ok(
            store
                .has_pending_without_candidate_numeric_suffix(
                    &ch2,
                    &star,
                    &fetch,
                    "onboard:fetch:10:ch-qiniu-2:*:",
                )
                .await
        )?);
        assert!(pv_ok(
            store
                .has_pending_without_candidate_numeric_suffix(
                    &ch2,
                    &star,
                    &[BlockReason::FetchFailed, BlockReason::MappingFailed],
                    "onboard:fetch:10:ch-qiniu-2:*:",
                )
                .await
        )?);
        insert_raw_pending_with_reason(
            pool,
            "onboard:fetch:10:ch-qiniu-1:*:100",
            "ch-qiniu-1",
            "*",
            None,
            "fetch_failed",
        )
        .await?;
        assert_numeric_suffix_utf8_and_special(&store).await?;
        assert_numeric_suffix_input_validation(&store).await;
        Ok(())
    })
}

async fn seed_noise_pending_rows(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'onboard:price:10:ch-qiniu-1:gpt-' || g::text || ':' || (10000 + g)::text, ",
        "'ch-qiniu-1', 'gpt-' || g::text, 10000 + g, 10000 + g, 'price_change:input' ",
        "FROM generate_series(1, 1000) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'onboard:map:10:ch-qiniu-1:unknown-' || g::text, ",
        "'ch-qiniu-1', 'unknown-' || g::text, NULL, 20000 + g, 'mapping_failed' ",
        "FROM generate_series(1, 500) AS g",
    ))
    .execute(pool)
    .await?;
    sqlx::query(concat!(
        "INSERT INTO pending_confirmations ",
        "(id, channel, model, candidate_at, created_at, reasons) ",
        "SELECT 'onboard:fetch:13:ch-noise-' || lpad(g::text, 4, '0') || ':*:100', ",
        "'ch-noise-' || lpad(g::text, 4, '0'), '*', NULL, 30000 + g, 'fetch_failed' ",
        "FROM generate_series(1, 500) AS g",
    ))
    .execute(pool)
    .await?;
    Ok(())
}

#[test]
fn pending_numeric_suffix_query_uses_partial_index_without_seq_scan() -> TestResult {
    run_pg(async {
        let store = fresh_store().await?;
        let pool = store.pool();
        seed_noise_pending_rows(pool).await?;
        insert_raw_pending_with_reason(
            pool,
            "onboard:fetch:10:ch-qiniu-1:*:100",
            "ch-qiniu-1",
            "*",
            None,
            "fetch_failed",
        )
        .await?;
        sqlx::query("ANALYZE pending_confirmations")
            .execute(pool)
            .await?;
        let star = ModelId("*".into());
        let fetch = [BlockReason::FetchFailed];
        assert!(pv_ok(
            store
                .has_pending_without_candidate_numeric_suffix(
                    &ChannelId("ch-qiniu-1".into()),
                    &star,
                    &fetch,
                    "onboard:fetch:10:ch-qiniu-1:*:",
                )
                .await
        )?);
        assert!(!pv_ok(
            store
                .has_pending_without_candidate_numeric_suffix(
                    &ChannelId("ch-qiniu-2".into()),
                    &star,
                    &fetch,
                    "onboard:fetch:10:ch-qiniu-2:*:",
                )
                .await
        )?);
        let explain_sql = format!("EXPLAIN {}", crate::store::SELECT_PENDING_NUMERIC_ID_EXISTS);
        for channel in ["ch-qiniu-1", "ch-qiniu-2"] {
            let prefix = format!("onboard:fetch:{}:{channel}:*:", channel.len());
            let lower = format!("{prefix}0");
            let upper = format!("{prefix}:");
            let lines: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(explain_sql.clone()))
                .bind(channel)
                .bind("*")
                .bind("fetch_failed")
                .bind(&lower)
                .bind(&upper)
                .bind(&prefix)
                .fetch_all(pool)
                .await?;
            let plan = lines.join("\n");
            assert!(
                plan.contains("pending_confirmations_null_candidate_idx"),
                "{plan}"
            );
            assert!(!plan.contains("Seq Scan"), "{plan}");
        }
        Ok(())
    })
}
