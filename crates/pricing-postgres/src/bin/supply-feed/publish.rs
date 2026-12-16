use std::collections::{BTreeMap, BTreeSet};

use billing::model::{
    DiscountRatio, DiscountScope, DiscountVersion, DiscountVersionId, VersionOrigin,
};
use kernel::model::{ChannelId, ModelId, UnixMillis};
use pricing_postgres::{PostgresPriceVersions, SellingSnapshot, REASON_DELISTED, REASON_LISTED};
use sqlx::{PgConnection, PgPool};

use super::wire::{Catalog, Discount, Document, Payload, Verified};
use super::{check, Error};

async fn clock(db: &mut PgConnection, doc: &Document) -> Result<i64, Error> {
    let now: i64 =
        sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
            .fetch_one(db)
            .await?;
    check(
        in_window(doc.issued_ms, now, doc.expires_ms),
        Error::Conflict,
    )?;
    Ok(now)
}

fn in_window(start: i64, now: i64, end: i64) -> bool {
    (start..end).contains(&now)
}

#[test]
fn validity_window_is_half_open() {
    assert!(!in_window(2, 1, 5));
    assert!(in_window(2, 2, 5));
    assert!(in_window(2, 4, 5));
    assert!(!in_window(2, 5, 5));
}

async fn replay(db: &mut PgConnection, update: &Verified) -> Result<bool, Error> {
    let doc = &update.document;
    let (stream, scope) = doc.payload.stream();
    let account: Vec<u8> = sqlx::query_scalar(
        "SELECT sha256(convert_to(account,'UTF8')) FROM channel_registry WHERE id=$1 FOR UPDATE",
    )
    .bind(&doc.channel)
    .fetch_optional(&mut *db)
    .await?
    .ok_or(Error::Auth)?;
    check(account == update.account, Error::Auth)?;
    let previous: Option<(i64, Vec<u8>, i64)> = sqlx::query_as(
        "SELECT revision,document_sha256,issued_ms FROM pricing_feed_history
        WHERE channel=$1 AND stream=$2 AND scope_model=$3 ORDER BY revision DESC LIMIT 1",
    )
    .bind(&doc.channel)
    .bind(stream)
    .bind(scope)
    .fetch_optional(db)
    .await?;
    if let Some((revision, digest, issued)) = previous {
        check(
            doc.revision >= revision && doc.issued_ms >= issued,
            Error::Conflict,
        )?;
        if doc.revision == revision {
            check(update.digest == digest, Error::Conflict)?;
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) async fn apply(pool: &PgPool, update: Verified) -> Result<serde_json::Value, Error> {
    let doc = &update.document;
    let (stream, scope) = doc.payload.stream();
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL lock_timeout='5s'")
        .execute(&mut *tx)
        .await?;
    let duplicate = replay(&mut tx, &update).await?;
    let now = clock(&mut tx, doc).await?;
    let mut changed = 0;
    if !duplicate {
        changed = match &doc.payload {
            Payload::Catalog(batch) => catalog(&mut tx, doc, batch, &update.account).await?,
            Payload::Discount(terms) => discount(&mut tx, doc, terms, &update.digest, now).await?,
        };
        let writes=sqlx::query("INSERT INTO pricing_feed_history
            (channel,stream,scope_model,revision,source,account_sha256,document_sha256,issued_ms,received_ms,changed)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)")
            .bind(&doc.channel).bind(stream).bind(scope).bind(doc.revision).bind(&doc.source)
            .bind(&update.account).bind(&update.digest).bind(doc.issued_ms).bind(now).bind(changed)
            .execute(&mut *tx).await?;
        check(writes.rows_affected() == 1, Error::Database)?;
    }
    clock(&mut tx, doc).await?;
    tx.commit().await?;
    Ok(
        serde_json::json!({"stream":stream,"revision":doc.revision,"replay":duplicate,"changed":changed}),
    )
}

async fn discount(
    db: &mut PgConnection,
    doc: &Document,
    terms: &Discount,
    digest: &[u8],
    now: i64,
) -> Result<i64, Error> {
    let scope = if terms.scope_model.is_empty() {
        DiscountScope::Channel
    } else {
        DiscountScope::Model(ModelId(terms.scope_model.clone()))
    };
    let version = DiscountVersion {
        channel: ChannelId(doc.channel.clone()),
        scope,
        id: DiscountVersionId(format!("feed:{}", hex::encode(digest))),
        ratio: DiscountRatio {
            numerator: terms.numerator,
            denominator: terms.denominator,
        },
        effective_at: UnixMillis(u64::try_from(now).map_err(|_| Error::Conflict)?),
        origin: VersionOrigin(format!("hmac-sha256:{}:{}", doc.source, doc.revision)),
    };
    PostgresPriceVersions::insert_discount_on(&mut *db, &version)
        .await
        .map_err(|_| Error::Database)?;
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM discount_versions WHERE id=$1)")
            .bind(&version.id.0)
            .fetch_one(db)
            .await?;
    check(exists, Error::Database)?;
    Ok(1)
}

async fn catalog(
    db: &mut PgConnection,
    doc: &Document,
    batch: &Catalog,
    account: &[u8],
) -> Result<i64, Error> {
    let expected: BTreeMap<String, i64> = batch
        .pages
        .iter()
        .flat_map(|page| &page.routes)
        .map(|route| (route.model.clone(), route.max_output_tokens))
        .collect();
    if !expected.is_empty() {
        let enabled: Option<bool> = sqlx::query_scalar(
            "SELECT l.enabled AND p.enabled AND s.enabled AND l.account_digest=$2
            FROM supply_channel_limits l JOIN supply_platforms p ON p.id=l.platform_id
            JOIN supply_suppliers s ON s.id=p.supplier_id WHERE channel=$1 FOR SHARE OF l,p,s",
        )
        .bind(&doc.channel)
        .bind(account)
        .fetch_optional(&mut *db)
        .await?;
        check(enabled == Some(true), Error::Auth)?;
    }
    sqlx::query("LOCK TABLE catalog IN SHARE ROW EXCLUSIVE MODE")
        .execute(&mut *db)
        .await?;
    if !expected.is_empty() {
        sqlx::query("LOCK TABLE selling_price_versions IN SHARE MODE")
            .execute(&mut *db)
            .await?;
    }
    let now = clock(db, doc).await?;
    if !expected.is_empty() {
        let versions = PostgresPriceVersions::selling_table_on(
            &mut *db,
            &ChannelId(doc.channel.clone()),
            UnixMillis(u64::try_from(now).map_err(|_| Error::Conflict)?),
        )
        .await
        .map_err(|_| Error::Price)?;
        let available: BTreeSet<String> = versions
            .into_iter()
            .filter_map(|row| SellingSnapshot::new(row).ok())
            .map(|quote| quote.version().model.0.clone())
            .collect();
        check(
            expected.keys().all(|id| available.contains(id)),
            Error::Price,
        )?;
    }
    let last: Option<i64> =
        sqlx::query_scalar("SELECT max(updated_at) FROM catalog WHERE channel=$1")
            .bind(&doc.channel)
            .fetch_one(&mut *db)
            .await?;
    check(last.is_none_or(|at| at <= doc.issued_ms), Error::Conflict)?;
    let changes: i64 = sqlx::query_scalar(APPLY_CATALOG)
        .bind(&doc.channel)
        .bind(expected.keys().cloned().collect::<Vec<_>>())
        .bind(expected.values().copied().collect::<Vec<_>>())
        .bind(now)
        .bind(REASON_LISTED)
        .bind(REASON_DELISTED)
        .fetch_one(&mut *db)
        .await?;
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT model,max_output_tokens FROM catalog WHERE channel=$1 AND status='listed'",
    )
    .bind(&doc.channel)
    .fetch_all(db)
    .await?;
    check(changes >= 0, Error::Database)?;
    check(
        rows.into_iter().collect::<BTreeMap<_, _>>() == expected,
        Error::Database,
    )?;
    Ok(changes)
}

const APPLY_CATALOG: &str = r#"WITH incoming AS (
    SELECT * FROM unnest($2::text[],$3::bigint[]) AS t(model,tokens)
), withdrawn AS (
    UPDATE catalog AS current SET status='delisted',updated_at=$4
    WHERE channel=$1 AND status='listed'
        AND NOT EXISTS (SELECT FROM incoming WHERE incoming.model=current.model)
    RETURNING model,status,max_output_tokens
), listed AS (
    INSERT INTO catalog AS current(model,channel,status,max_output_tokens,updated_at)
    SELECT model,$1,'listed',tokens,$4 FROM incoming
    ON CONFLICT (model,channel) DO UPDATE
        SET status='listed',max_output_tokens=excluded.max_output_tokens,updated_at=excluded.updated_at
        WHERE (current.status,current.max_output_tokens) IS DISTINCT FROM ('listed',excluded.max_output_tokens)
    RETURNING model,status,max_output_tokens
), changes AS (
    SELECT * FROM withdrawn UNION ALL SELECT * FROM listed
), logged AS (
    INSERT INTO listing_records(channel,model,action,reason,max_output_tokens,acted_at)
    SELECT $1,model,status,CASE WHEN status='listed' THEN $5 ELSE $6 END,max_output_tokens,$4
    FROM changes ORDER BY model COLLATE "C"
    RETURNING id
)
SELECT CASE WHEN count(*)=(SELECT count(*) FROM changes) THEN count(*) ELSE -1 END FROM logged
"#;
