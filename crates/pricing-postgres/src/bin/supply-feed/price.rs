//! T-0045: apply the approved markup to the actual channel's estimated cost.
//! Each step rounds upwards to a nano-unit, as in `pricing-postgres::calc`.
use billing::model::{DiscountRatio, TokenPrices};
use kernel::model::{Currency, Money};
use pricing_guard::{ChangeThreshold, FetchStatus, GuardInput, MappingStatus};
use pricing_openai::{parse_official_pricing, OpenAiModelKey};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

use super::publish::clock;
use super::wire::{Review, Source, Verified};
use super::{check, Error};

fn prices(
    official: TokenPrices,
    discount: DiscountRatio,
) -> Result<(TokenPrices, TokenPrices), Error> {
    check(
        official.cached_input.minor_units <= official.input.minor_units,
        Error::Price,
    )?;
    let cost =
        pricing_postgres::selling_prices(official, discount, discount).map_err(|_| Error::Price)?;
    let sale = pricing_postgres::selling_prices(
        cost,
        DiscountRatio {
            numerator: 105,
            denominator: 100,
        },
        DiscountRatio {
            numerator: 1,
            denominator: 1,
        },
    )
    .map_err(|_| Error::Price)?;
    Ok((cost, sale))
}

fn units(p: TokenPrices) -> Result<Vec<i64>, Error> {
    [p.input, p.cached_input, p.output]
        .iter()
        .map(|m| i64::try_from(m.minor_units).map_err(|_| Error::Price))
        .collect()
}

fn parse(input: &Source) -> Result<TokenPrices, Error> {
    let mut sections = input.markdown.split("### Standard pricing data");
    let body = sections.nth(1).ok_or(Error::Input)?;
    check(
        sections.next().is_none()
            && body
                .lines()
                .any(|l| matches!(l.trim(), "Batch" | "### Fast pricing data")),
        Error::Input,
    )?;
    let table = parse_official_pricing(&input.markdown).map_err(|_| Error::Input)?;
    let key = OpenAiModelKey::new(input.model.clone()).map_err(|_| Error::Input)?;
    let p = table
        .get(&key)
        .ok_or(Error::Price)?
        .to_token_prices()
        .map_err(|_| Error::Price)?;
    check(p.input.currency == Currency::Usd, Error::Price)?;
    Ok(p)
}

async fn lock(db: &mut PgConnection) -> Result<(), Error> {
    sqlx::query(
        "LOCK TABLE official_price_versions, selling_price_versions IN SHARE ROW EXCLUSIVE MODE",
    )
    .execute(&mut *db)
    .await?;
    sqlx::query("LOCK TABLE discount_versions IN SHARE MODE")
        .execute(db)
        .await?;
    Ok(())
}

async fn official(db: &mut PgConnection, input: &Source, p: TokenPrices) -> Result<String, Error> {
    let digest = hex::encode(Sha256::digest(input.markdown.as_bytes()));
    let id = format!("openai:{}:{}:{}", input.model, input.effective_ms, digest);
    let origin = format!("{}#sha256={digest}", input.url);
    let old: Option<(String, i64)> = sqlx::query_as(
        "SELECT id,effective_at FROM official_price_versions
        WHERE platform='openai' AND model=$1 ORDER BY effective_at DESC LIMIT 1",
    )
    .bind(&input.model)
    .fetch_optional(&mut *db)
    .await?;
    if let Some((prev, at)) = old {
        if id == prev {
            return Ok(id);
        }
        check(input.effective_ms > at, Error::Conflict)?;
    }
    let values = units(p)?;
    let writes=sqlx::query("INSERT INTO official_price_versions
       (id,platform,model,input_currency,input_minor,cached_input_currency,cached_input_minor,output_currency,output_minor,effective_at,origin)
       VALUES ($1,'openai',$2,'USD',$3,'USD',$4,'USD',$5,$6,$7)")
       .bind(&id).bind(&input.model).bind(values[0]).bind(values[1]).bind(values[2])
       .bind(input.effective_ms).bind(origin).execute(db).await?;
    check(writes.rows_affected() == 1, Error::Database)?;
    Ok(id)
}

fn valid_terms(authorized: bool, n: i64, d: i64) -> bool {
    authorized && n > 0 && n <= d
}
fn previous_sale(currency: &str, at: i64, now: i64) -> bool {
    currency == "USD" && at < now
}

async fn terms(
    db: &mut PgConnection,
    channel: &str,
    model: &str,
    now: i64,
) -> Result<(String, DiscountRatio), Error> {
    let (id,n,d):(String,i64,i64)=sqlx::query_as("SELECT id,numerator,denominator FROM discount_versions
        WHERE channel=$1 AND effective_at <= $3 AND ((scope_kind='model' AND scope_model=$2) OR scope_kind='channel')
        ORDER BY (scope_kind='model') DESC,effective_at DESC LIMIT 1")
        .bind(channel).bind(model).bind(now).fetch_optional(&mut *db).await?.ok_or(Error::Price)?;
    let authorized:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM pricing_feed_history f JOIN channel_registry r ON r.id=f.channel
        WHERE f.channel=$1 AND f.stream='discount' AND f.account_sha256=sha256(convert_to(r.account,'UTF8'))
          AND ('feed:'||encode(f.document_sha256,'hex'))=$2)")
        .bind(channel).bind(&id).fetch_one(db).await?;
    check(valid_terms(authorized, n, d), Error::Price)?;
    Ok((
        id,
        DiscountRatio {
            numerator: n.cast_unsigned(),
            denominator: d.cast_unsigned(),
        },
    ))
}

async fn current(
    db: &mut PgConnection,
    channel: &str,
    model: &str,
    now: i64,
) -> Result<Option<TokenPrices>, Error> {
    let row:Option<(String,i64,i64,i64,i64)>=sqlx::query_as("SELECT input_currency,input_minor,cached_input_minor,output_minor,effective_at FROM selling_price_versions
        WHERE channel=$1 AND model=$2 ORDER BY effective_at DESC LIMIT 1")
        .bind(channel).bind(model).fetch_optional(db).await?;
    let Some((currency, i, c, o, at)) = row else {
        return Ok(None);
    };
    check(previous_sale(&currency, at, now), Error::Conflict)?;
    let m = |n: i64| Money {
        currency: Currency::Usd,
        minor_units: n.cast_unsigned(),
    };
    Ok(Some(TokenPrices {
        input: m(i),
        cached_input: m(c),
        output: m(o),
    }))
}

pub(super) async fn offer(
    db: &mut PgConnection,
    update: &Verified,
    input: &Source,
) -> Result<(i64, Value), Error> {
    let doc = &update.document;
    let base = parse(input)?;
    lock(db).await?;
    let now = clock(db, doc).await?;
    let (discount, ratio) = terms(db, &doc.channel, &input.model, now).await?;
    let (cost, sale) = prices(base, ratio)?;
    let official = official(db, input, base).await?;
    let unchanged: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT FROM pricing_feed_proposals p
        LEFT JOIN pricing_feed_decisions d ON p.id=d.proposal
        WHERE p.channel=$1 AND p.model=$2 AND p.official=$3 AND p.discount=$4
          AND (d.proposal IS NOT NULL OR p.expires_ms>$5))",
    )
    .bind(&doc.channel)
    .bind(&input.model)
    .bind(&official)
    .bind(&discount)
    .bind(now)
    .fetch_one(&mut *db)
    .await?;
    if unchanged {
        return Ok((0, json!({"state":"unchanged"})));
    }
    let previous = current(db, &doc.channel, &input.model, now).await?;
    let verdict = pricing_guard::evaluate(&GuardInput::new(
        FetchStatus::Succeeded,
        previous,
        Some(sale),
        MappingStatus::Mapped,
        ChangeThreshold::default(),
    ));
    let id = format!("sale:{}", hex::encode(&update.digest));
    let writes=sqlx::query("INSERT INTO pricing_feed_proposals
        (id,channel,model,revision,created_ms,expires_ms,official,discount,policy,costs,prices,review_needed)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,'T-0045',$9,$10,$11)")
        .bind(&id).bind(&doc.channel).bind(&input.model).bind(doc.revision).bind(now).bind(doc.expires_ms)
        .bind(&official).bind(&discount).bind(units(cost)?).bind(units(sale)?).bind(!verdict.is_pass())
        .execute(&mut *db).await?;
    check(writes.rows_affected() == 1, Error::Database)?;
    let state = if verdict.is_pass() {
        decide(db, &id, "T-0045:auto", true, now, &update.digest).await?;
        "published"
    } else {
        "pending"
    };
    Ok((
        1,
        json!({"state":state,"proposal":id,"guard":format!("{:?}",verdict.reasons())}),
    ))
}

pub(super) async fn review(
    db: &mut PgConnection,
    update: &Verified,
    input: &Review,
) -> Result<i64, Error> {
    let doc = &update.document;
    lock(db).await?;
    let now = clock(db, doc).await?;
    let prior: Option<(String, bool)> =
        sqlx::query_as("SELECT d.actor,d.approved FROM pricing_feed_decisions d
            JOIN pricing_feed_proposals p ON p.id=d.proposal
            JOIN pricing_feed_history h ON h.channel=p.channel AND h.scope_model=p.model
              AND h.stream='openai' AND h.revision=p.revision
            WHERE d.proposal=$1 AND p.channel=$2 AND p.model=$3 AND h.account_sha256=$4 AND p.review_needed")
            .bind(&input.proposal).bind(&doc.channel).bind(&input.model).bind(&update.account)
            .fetch_optional(&mut *db)
            .await?;
    if let Some((by, ok)) = prior {
        check(ok == input.approve && by == doc.source, Error::Conflict)?;
        return Ok(0);
    }
    let (discount, _) = terms(db, &doc.channel, &input.model, now).await?;
    let fresh:bool=sqlx::query_scalar("SELECT EXISTS(SELECT FROM pricing_feed_proposals p
        JOIN pricing_feed_history h ON h.channel=p.channel AND h.revision=p.revision AND h.stream='openai' AND h.scope_model=p.model
        WHERE p.id=$1 AND p.channel=$2 AND p.model=$3 AND p.review_needed
         AND p.expires_ms>$4 AND p.discount=$5 AND h.source<>$6 AND h.account_sha256=$7
         AND p.official=(SELECT id FROM official_price_versions WHERE platform='openai' AND model=$3 ORDER BY effective_at DESC LIMIT 1)
         AND NOT EXISTS(SELECT FROM pricing_feed_proposals WHERE channel=p.channel AND model=p.model AND revision>p.revision))")
        .bind(&input.proposal).bind(&doc.channel).bind(&input.model).bind(now).bind(&discount).bind(&doc.source)
        .bind(&update.account).fetch_one(&mut *db).await?;
    check(fresh && doc.source != "T-0045:auto", Error::Conflict)?;
    decide(
        db,
        &input.proposal,
        &doc.source,
        input.approve,
        now,
        &update.digest,
    )
    .await?;
    Ok(1)
}

async fn decide(
    db: &mut PgConnection,
    id: &str,
    actor: &str,
    approved: bool,
    now: i64,
    proof: &[u8],
) -> Result<(), Error> {
    let write = sqlx::query(
        "INSERT INTO pricing_feed_decisions(proposal,actor,approved,decided_ms,proof)
        VALUES($1,$2,$3,$4,$5)",
    )
    .bind(id)
    .bind(actor)
    .bind(approved)
    .bind(now)
    .bind(proof)
    .execute(&mut *db)
    .await?;
    check(write.rows_affected() == 1, Error::Database)?;
    if approved {
        let writes=sqlx::query("INSERT INTO selling_price_versions
            (id,channel,model,input_currency,input_minor,cached_input_currency,cached_input_minor,output_currency,output_minor,
             effective_at,official,discount,cost_currency,cost_input_minor,cost_cached_input_minor,cost_output_minor)
            SELECT id,channel,model,'USD',prices[1],'USD',prices[2],'USD',prices[3],$2,official,discount,'USD',costs[1],costs[2],costs[3]
            FROM pricing_feed_proposals p WHERE p.id=$1 AND prices[2]<=prices[1] AND costs[2]<=costs[1]
              AND EXISTS (SELECT FROM official_price_versions o WHERE o.id=p.official AND o.cached_input_minor<=o.input_minor)")
            .bind(id).bind(now).execute(db).await?;
        check(writes.rows_affected() == 1, Error::Database)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn discount_and_previous_sale_limits() {
        assert!(valid_terms(true, 1, 1));
        assert!(!valid_terms(false, 1, 1));
        assert!(!valid_terms(true, 0, 1));
        assert!(!valid_terms(true, 2, 1));
        assert!(previous_sale("USD", 1, 2));
        assert!(!previous_sale("USD", 2, 2));
        assert!(!previous_sale("CNY", 1, 2));
    }
    #[test]
    fn t0045_actual_channel_cost_plus_five_percent() {
        let money = |n| Money {
            currency: Currency::Usd,
            minor_units: n,
        };
        let base = TokenPrices {
            input: money(125),
            cached_input: money(0),
            output: money(250),
        };
        assert!(prices(
            TokenPrices {
                cached_input: money(126),
                ..base
            },
            DiscountRatio {
                numerator: 4,
                denominator: 5
            },
        )
        .is_err());
        let (cost, sale) = prices(
            base,
            DiscountRatio {
                numerator: 4,
                denominator: 5,
            },
        )
        .unwrap();
        assert_eq!(units(cost).unwrap(), [100, 0, 200]);
        assert_eq!(units(sale).unwrap(), [105, 0, 210]);
    }
}
