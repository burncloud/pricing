use std::future::Future;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, ModelUsage,
    OfficialPriceVersion, OfficialPriceVersionId, SellingPriceVersion, SellingPriceVersionId,
    TokenPrices, TokenUsage, VersionOrigin,
};
use billing::ports::{PriceVersions, Pricing};
use kernel::model::{ChannelId, Currency, ModelId, Money, PlatformId, UnixMillis};

use pricing_guard::{BlockReason, ChangeThreshold, FetchStatus, MappingStatus, PriceKind};

use crate::{
    decode_candidate_discount, CalcError, CandidateCheck, CandidateDiscount, PendingConfirmation,
    PostgresPriceVersions, PromoteError, PromoteOutcome, ProposeError, ReviewOutcome,
    SaleCoefficientVersion, SellingSnapshot, SnapshotError, SnapshotPriceError, StoreError,
    WriteAlertSink, MIGRATIONS_TABLE, NO_DISCOUNT_VERSION_ID,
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
        prices,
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
        mixed.prices.output.currency = Currency::Cny;
        let mut clock = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        clock.effective_at = UnixMillis(u64::MAX);
        let mut minor = selling("s", 1, prices(Currency::Usd, 1, 0, 1));
        minor.prices.input.minor_units = above_i64();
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
            "1,official|2,discount|3,selling|4,selling_candidates|5,channel_sale_coefficients|6,discount_reserved_id|7,pending_confirmations"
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
                "cached_input_currency,cached_input_minor,channel,discount,",
                "effective_at,id,input_currency,input_minor,model,official,",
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
        let want_ch = want_cand("cand-150", 150, p_ch, "o-100", "d-ch-100");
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
        let want_mod = want_cand("cand-400", 400, p_mod, "o-100", "d-mod-300");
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
        let o_zero = official("o-zero", 100, prices(Currency::Usd, 1_000, 0, 2_000));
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
        let want = want_cand("cand-150", 150, scaled, "o-100", "d-ch-100");
        assert_eq!(got, want);
        let read = pv_ok(store.candidate_at(&ch, &m, UnixMillis(150)).await)?;
        assert_eq!(read, want);
        put_coeff(&store, "k-300", "qiniu", ratio(1, 1), 300).await?;
        let got_full = propose_at(&store, "qiniu", ratio(1, 1), 350, "cand-350").await?;
        let want_full = want_cand("cand-350", 350, orig, "o-100", "d-ch-100");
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
fn decode_candidate_discount_tells_marker_from_real_ids() -> TestResult {
    assert_eq!(NO_DISCOUNT_VERSION_ID, "pricing:no-discount");
    let ver = |s: &str| CandidateDiscount::Version(DiscountVersionId(s.into()));
    for (raw, want) in [
        ("pricing:no-discount", CandidateDiscount::NoDiscount),
        ("d-ch-100", ver("d-ch-100")),
        ("pricing:no-discount-2", ver("pricing:no-discount-2")),
        ("Pricing:no-discount", ver("Pricing:no-discount")),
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

type Seed = (
    PostgresPriceVersions,
    SellingPriceVersion,
    SellingPriceVersion,
);

async fn seed_price_drop() -> Result<Seed, Box<dyn std::error::Error>> {
    let store = fresh_store().await?;
    let p0 = prices(Currency::Usd, 1_000_000_000, 200_000_000, 4_000_000_000);
    let p1 = prices(Currency::Usd, 400_000_000, 80_000_000, 1_600_000_000);
    pv_ok(store.insert_official(official("o-100", 100, p0)).await)?;
    pv_ok(store.insert_official(official("o-150", 150, p1)).await)?;
    let old = selling("s-100", 100, p0);
    pv_ok(store.insert_selling(old.clone()).await)?;
    let cand = propose_at(&store, "qiniu", ratio(1, 1), 200, "c-200").await?;
    Ok((store, old, cand))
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
        assert!(store.confirm_candidate(ch, m, u200, u250).await.is_err());
        assert_eq!(count(store.pool(), "selling_price_versions").await, 2);
        assert_no_cand(store.confirm_candidate(ch, m, u250, u300).await);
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
        let z1 = selling("c-zero", 300, prices(Currency::Usd, 5, 0, 7));
        let z2 = selling("c-zero2", 400, prices(Currency::Usd, 0, 3, 0));
        pv_ok(store.insert_candidate(z1).await)?;
        pv_ok(store.insert_candidate(z2).await)?;
        let zero = |kind| BlockReason::ZeroPrice { kind };
        let zc = vec![zero(PriceKind::CachedInput)];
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
        let zero = selling("c-zero", 300, prices(Currency::Usd, 5, 0, 7));
        pv_ok(store.insert_candidate(zero).await)?;
        let c_zero = check("q-5", 300, ok_f, mapped, t);
        let got_zero = store.review_candidate(&c_zero, &sink).await?;
        let want_zero = PendingConfirmation {
            id: "q-5".into(),
            channel: ch.clone(),
            model: m.clone(),
            candidate_at: Some(UnixMillis(300)),
            created_at: UnixMillis(300),
            reasons: vec!["zero_price:cached_input".into()],
        };
        assert_eq!(got_zero, ReviewOutcome::Queued(want_zero.clone()));
        let u300 = UnixMillis(300);
        let res = store.confirm_candidate(&ch, &m, u300, u300).await;
        let Err(PromoteError::Rejected(reasons)) = res else {
            panic!("expected rejected, got {res:?}");
        };
        let want_reason = BlockReason::ZeroPrice {
            kind: PriceKind::CachedInput,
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
            "reasons=\"zero_price:cached_input\"\n",
        );
        assert_eq!(alert_text(sink)?, want_log);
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

fn is_price_source_ready<T: Pricing<Usage = ModelUsage, Error: Send> + Send + 'static>() {}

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
    let z_ca = snap(prices(Currency::Usd, 9, 0, 7));
    assert!(matches!(z_ca, Err(ZeroPrice(CachedInput))));
    let z_out = snap(prices(Currency::Usd, 9, 5, 0));
    assert!(matches!(z_out, Err(ZeroPrice(Output))));
    let z_in_ca = snap(prices(Currency::Usd, 0, 0, 7));
    assert!(matches!(z_in_ca, Err(ZeroPrice(Input))));
    let z_ca_out = snap(prices(Currency::Usd, 9, 0, 0));
    assert!(matches!(z_ca_out, Err(ZeroPrice(CachedInput))));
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
    assert_eq!(equal.version().prices.cached_input.minor_units, 5);
    Ok(())
}

#[test]
fn snapshot_exposes_the_frozen_version_and_is_send_static() -> TestResult {
    let want = selling("s-1", 100, prices(Currency::Usd, 9, 5, 7));
    let snapshot = snap(want.prices)?;
    assert_eq!(snapshot.version().id.0, "s-1");
    assert_eq!(snapshot.version(), &want);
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
    use pricing_guard::PriceKind::{CachedInput, Input};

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
        let zero = selling("s-zero", 100, prices(Currency::Usd, 5, 0, 7));
        pv_ok(store.insert_selling(zero).await)?;
        let got_zero = store.selling_snapshot(&ch, &m, u100).await;
        assert!(matches!(got_zero, Err(ZeroPrice(CachedInput))));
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
