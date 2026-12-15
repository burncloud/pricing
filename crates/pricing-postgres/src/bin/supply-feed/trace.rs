//! Operations-only lookup. Never return private policy material to gateway customers.
use serde::Deserialize;
use sqlx::PgPool;

use super::{check, wire::valid, Error};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    account: String,
    request: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Lookup {
    platform: String,
    channel: String,
    model: String,
    at: i64,
}

const BILL:&str="SELECT DISTINCT b.channel,b.model,b.at,b.price_version
    FROM holds h JOIN entries e ON e.account_id=h.account AND e.reference=h.request
       AND e.entry_key=h.hold_key AND e.reference_kind='request' AND e.account_kind='held'
       AND e.direction='debit' AND e.currency='usd'
    JOIN settlement_bases b ON b.id=e.basis_id
    JOIN selling_price_versions p ON p.id=b.price_version AND b.channel=p.channel AND b.model=p.model
       AND ARRAY[b.cost_input,b.cost_cached_input,b.cost_output]=ARRAY[p.cost_input_minor,p.cost_cached_input_minor,p.cost_output_minor]
       AND ARRAY[b.selling_input,b.selling_cached_input,b.selling_output]=ARRAY[p.input_minor,p.cached_input_minor,p.output_minor]
    WHERE h.account=$1 AND h.request=$2 AND h.state='settled' LIMIT 2";
const LINEAGE:&str="SELECT json_build_object(
    'channel',s.channel,'model',s.model,'at',$3::bigint,'effective',s.effective_at,
    'sale_id',s.id,'prices',p.prices,'costs',p.costs,'policy',p.policy,
    'actor',d.actor,'proof',encode(d.proof,'hex'),
    'source',o.origin,'official_id',o.id,'official_effective',o.effective_at,
    'platform',o.platform,'supplier',f.origin,'discount_id',f.id,'scope',f.scope_kind,
    'discount_effective',f.effective_at,'ratio',ARRAY[f.numerator,f.denominator],
    'price_signer',a.source,'discount_signer',r.source)::text
    FROM (SELECT * FROM selling_price_versions WHERE channel=$1 AND model=$2 AND effective_at<=$3
        ORDER BY effective_at DESC LIMIT 1) s
    JOIN pricing_feed_proposals p ON p.id=s.id AND p.channel=s.channel AND p.model=s.model
      AND p.official=s.official AND p.discount=s.discount
    JOIN pricing_feed_decisions d ON d.proposal=p.id AND d.approved AND d.decided_ms=s.effective_at
    JOIN official_price_versions o ON o.id=s.official AND o.platform=$4 AND o.model=s.model
      AND o.effective_at<=p.created_ms
    JOIN discount_versions f ON f.id=s.discount AND f.channel=s.channel AND f.effective_at<=p.created_ms
      AND (f.scope_kind='channel' OR f.scope_model=s.model)
    JOIN pricing_feed_history r ON r.channel=s.channel AND r.stream='discount'
      AND r.scope_model=f.scope_model AND 'feed:'||encode(r.document_sha256,'hex')=s.discount
    JOIN pricing_feed_history a ON a.channel=s.channel AND a.stream='openai'
      AND a.scope_model=s.model AND a.revision=p.revision AND 'sale:'||encode(a.document_sha256,'hex')=s.id
    WHERE ($5::text IS NULL OR s.id=$5)
      AND EXISTS(SELECT FROM pricing_feed_history h WHERE h.channel=s.channel AND h.scope_model=s.model
        AND h.document_sha256=d.proof AND ((h.stream='review' AND h.source=d.actor)
            OR (d.actor='T-0045:auto' AND h.stream='openai' AND h.revision=p.revision)))";

pub(super) async fn query(
    pool: &PgPool,
    data: &[u8],
    bill: bool,
) -> Result<serde_json::Value, Error> {
    let (args, version) = if bill {
        let req: Request = serde_json::from_slice(data).map_err(|_| Error::Input)?;
        check(valid(&req.account) && valid(&req.request), Error::Input)?;
        let mut rows: Vec<(String, String, i64, String)> = sqlx::query_as(BILL)
            .bind(req.account)
            .bind(req.request)
            .fetch_all(pool)
            .await?;
        check(rows.len() == 1, Error::Price)?;
        let (channel, model, at, id) = rows.pop().ok_or(Error::Price)?;
        (
            Lookup {
                platform: "openai".into(),
                channel,
                model,
                at,
            },
            Some(id),
        )
    } else {
        (
            serde_json::from_slice(data).map_err(|_| Error::Input)?,
            None,
        )
    };
    check(
        valid(&args.channel) && valid(&args.model) && valid(&args.platform) && args.at >= 0,
        Error::Input,
    )?;
    let result: String = sqlx::query_scalar(LINEAGE)
        .bind(args.channel)
        .bind(args.model)
        .bind(args.at)
        .bind(args.platform)
        .bind(version)
        .fetch_optional(pool)
        .await?
        .ok_or(Error::Price)?;
    serde_json::from_str(&result).map_err(|_| Error::Database)
}
