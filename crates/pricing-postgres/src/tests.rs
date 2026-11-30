use std::future::Future;

use billing::errors::{PriceVersionError, PriceVersionRejection};
use billing::model::{OfficialPriceVersion, OfficialPriceVersionId, TokenPrices, VersionOrigin};
use kernel::model::{Currency, ModelId, Money, PlatformId, UnixMillis};

use crate::{MIGRATIONS_TABLE, PostgresPriceVersions, StoreError};

fn block(future: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread().enable_io().enable_time().build().expect("runtime").block_on(future);
}

fn code(error: &PriceVersionError<StoreError>) -> &'static str {
    match error {
        PriceVersionError::Rejected(PriceVersionRejection::NoEffectiveVersion) => "none",
        PriceVersionError::Rejected(PriceVersionRejection::DuplicateEffectiveAt) => "duplicate",
        PriceVersionError::Storage(StoreError::Empty) => "empty", PriceVersionError::Storage(StoreError::Nul) => "nul",
        PriceVersionError::Storage(StoreError::MixedCurrency) => "mixed", PriceVersionError::Storage(StoreError::MinorOutOfRange) => "minor",
        PriceVersionError::Storage(StoreError::ClockOutOfRange) => "clock", PriceVersionError::Storage(StoreError::DuplicateId) => "id",
        PriceVersionError::Storage(StoreError::Corrupt) => "corrupt", PriceVersionError::Storage(StoreError::Database(_)) => "database",
        PriceVersionError::Storage(StoreError::Migrate(_)) => "migrate",
    }
}

fn prices(currency: Currency, input: u64, cached: u64, output: u64) -> TokenPrices {
    let money = |minor_units| Money { currency, minor_units };
    TokenPrices { input: money(input), cached_input: money(cached), output: money(output) }
}

fn official(id: &str, at: u64, prices: TokenPrices) -> OfficialPriceVersion {
    OfficialPriceVersion { id: OfficialPriceVersionId(id.into()), platform: PlatformId("openai".into()), model: ModelId("gpt-4o-mini".into()), prices, effective_at: UnixMillis(at), origin: VersionOrigin("page".into()) }
}

fn expect_code<T: std::fmt::Debug>(result: Result<T, PriceVersionError<StoreError>>, expected: &str) {
    assert_eq!(code(&result.expect_err("error")), expected);
}

async fn columns(pool: &sqlx::PgPool, table: &str) -> String {
    let names: Vec<String> = sqlx::query_scalar("SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1 ORDER BY column_name").bind(table).fetch_all(pool).await.expect("columns");
    names.join(",")
}

async fn scalar(pool: &sqlx::PgPool, sql: &str) -> String {
    sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(sql.to_owned())).fetch_all(pool).await.expect("scalar").join("|")
}

#[test]
fn migration_columns_and_effective_time() { block(async {
    let pool = crate::testdb::schema_pool(&crate::testdb::database_url()).await;
    let store = PostgresPriceVersions::new(pool);
    for table in ["_sqlx_migrations", "_supply_sqlx_migrations", "_channel_registry_sqlx_migrations"] {
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE TABLE {table} (version BIGINT PRIMARY KEY, description TEXT NOT NULL, installed_on TIMESTAMPTZ NOT NULL DEFAULT now(), success BOOLEAN NOT NULL, checksum BYTEA NOT NULL, execution_time BIGINT NOT NULL)"))).execute(store.pool()).await.expect("fake");
        sqlx::query(sqlx::AssertSqlSafe(format!("INSERT INTO {table} (version, description, success, checksum, execution_time) VALUES (1, 'occupied', true, $1, 7)"))).bind(vec![0xdeu8, 0xad]).execute(store.pool()).await.expect("row");
    }
    let shot = "SELECT version::text || ',' || description || ',' || success::text || ',' || encode(checksum, 'hex') || ',' || execution_time::text || ',' || installed_on::text FROM ";
    let before = format!("{}|{}|{}", scalar(store.pool(), &format!("{shot}_sqlx_migrations")).await, scalar(store.pool(), &format!("{shot}_supply_sqlx_migrations")).await, scalar(store.pool(), &format!("{shot}_channel_registry_sqlx_migrations")).await);
    store.migrate().await.expect("migrate");
    store.migrate().await.expect("again");
    assert_eq!(MIGRATIONS_TABLE, "_pricing_sqlx_migrations");
    assert_eq!(before, format!("{}|{}|{}", scalar(store.pool(), &format!("{shot}_sqlx_migrations")).await, scalar(store.pool(), &format!("{shot}_supply_sqlx_migrations")).await, scalar(store.pool(), &format!("{shot}_channel_registry_sqlx_migrations")).await));
    assert!(before.contains("1,occupied,true,dead,7,"), "{before}");
    assert_eq!(scalar(store.pool(), "SELECT version::text || ',' || description FROM _pricing_sqlx_migrations ORDER BY version").await, "1,official");
    assert_eq!(columns(store.pool(), "official_price_versions").await, "cached_input_currency,cached_input_minor,effective_at,id,input_currency,input_minor,model,origin,output_currency,output_minor,platform");
    assert_eq!(scalar(store.pool(), "SELECT string_agg(DISTINCT data_type, ',' ORDER BY data_type) FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = 'official_price_versions'").await, "bigint,text");
    let early = official("o-100", 100, prices(Currency::Cny, 10, 0, 20));
    let later = official("o-200", 200, prices(Currency::Usd, 30, 40, 50));
    let backfill = official("o-50", 50, prices(Currency::Usd, 1, 2, 3));
    store.insert_official(early.clone()).await.expect("early");
    let (platform, model) = (early.platform.clone(), early.model.clone());
    expect_code(store.official_at(&platform, &model, UnixMillis(99)).await, "none");
    assert_eq!(store.official_at(&platform, &model, UnixMillis(100)).await.expect("100"), early);
    assert_eq!(store.official_at(&platform, &model, UnixMillis(150)).await.expect("150"), early);
    store.insert_official(later.clone()).await.expect("later");
    assert_eq!(store.official_at(&platform, &model, UnixMillis(200)).await.expect("200"), later);
    assert_eq!(store.official_at(&platform, &model, UnixMillis(10_000)).await.expect("future"), later);
    store.insert_official(backfill.clone()).await.expect("backfill");
    assert_eq!(store.official_at(&platform, &model, UnixMillis(50)).await.expect("50"), backfill);
    assert_eq!(store.official_at(&platform, &model, UnixMillis(200)).await.expect("kept"), later);
    expect_code(store.official_at(&PlatformId("OpenAI".into()), &model, UnixMillis(200)).await, "none");
    expect_code(store.official_at(&platform, &ModelId("GPT-4o-mini".into()), UnixMillis(200)).await, "none");
    expect_code(store.official_at(&platform, &model, UnixMillis(u64::MAX)).await, "none");
}); }

