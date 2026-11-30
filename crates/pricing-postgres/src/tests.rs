use std::future::Future;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, VersionOrigin,
};
use kernel::model::{ChannelId, ModelId, UnixMillis};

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

pub(crate) async fn drive_rejections(
    store: &PostgresPriceVersions,
    table: &str,
    cases: Vec<(&str, Result<(), PriceVersionError<StoreError>>)>,
) {
    let before = count(store.pool(), table).await;
    for (expected, result) in cases {
        expect_code(result, expected);
    }
    assert_eq!(count(store.pool(), table).await, before);
}

fn above_i64() -> u64 {
    u64::try_from(i64::MAX).expect("max") + 1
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
                .discount_at(&channel, &model, UnixMillis(u64::MAX))
                .await,
            "none",
        );
        let mut empty_id = discount("d", model.clone(), 1, 1);
        empty_id.id = DiscountVersionId(String::new());
        let mut empty_channel = discount("d", model.clone(), 1, 1);
        empty_channel.channel = ChannelId(String::new());
        let mut empty_origin = discount("d", model.clone(), 1, 1);
        empty_origin.origin = VersionOrigin(String::new());
        let mut clock = discount("d", model.clone(), 1, 1);
        clock.effective_at = UnixMillis(u64::MAX);
        let mut zero = discount("d", model.clone(), 1, 1);
        zero.ratio.denominator = 0;
        drive_rejections(
            &store,
            "discount_versions",
            vec![
                ("empty", store.insert_discount(empty_id).await),
                ("empty", store.insert_discount(empty_channel).await),
                ("empty", store.insert_discount(empty_origin).await),
                ("clock", store.insert_discount(clock).await),
                (
                    "minor",
                    store
                        .insert_discount(discount("d", model, 1, above_i64()))
                        .await,
                ),
                ("zero", store.insert_discount(zero).await),
            ],
        )
        .await;
    });
}
