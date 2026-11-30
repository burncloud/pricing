use std::future::Future;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, OfficialPriceVersionId,
    SellingPriceVersion, SellingPriceVersionId, TokenPrices, VersionOrigin,
};
use billing::ports::PriceVersions;
use kernel::model::{ChannelId, Currency, ModelId, Money, UnixMillis};

use crate::{PostgresPriceVersions, StoreError};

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
