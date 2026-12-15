use std::collections::BTreeSet;
use std::path::Path;

use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{check, read, Error};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Policy {
    channel: String,
    source: String,
    account_sha256: String,
    stream: String,
    scope_model: String,
    key_hex: String,
    max_age_ms: i64,
    #[serde(default)]
    mappings: Vec<Binding>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Document {
    schema: String,
    pub channel: String,
    pub source: String,
    pub account_sha256: String,
    pub revision: i64,
    pub issued_ms: i64,
    pub expires_ms: i64,
    pub payload: Payload,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Payload {
    Catalog(Catalog),
    Discount(Discount),
    Openai(Source),
    Review(Review),
    Qiniu(Discovery),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Catalog {
    complete: bool,
    success: bool,
    total: usize,
    page_count: usize,
    pub pages: Vec<Page>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Page {
    number: usize,
    pub routes: Vec<Route>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Route {
    pub model: String,
    pub upstream: String,
    pub max_output_tokens: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Discount {
    pub scope_model: String,
    pub numerator: u64,
    pub denominator: u64,
}

pub(super) struct Verified {
    pub document: Document,
    pub digest: Vec<u8>,
    pub account: Vec<u8>,
    pub routes: Option<Catalog>,
}

pub(super) fn valid(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && id.trim() == id && !id.chars().any(char::is_control)
}

impl Policy {
    pub fn open(path: &Path) -> Result<Self, Error> {
        let meta = path.symlink_metadata().map_err(|_| Error::Input)?;
        check(meta.is_file(), Error::Input)?;
        let handle = std::fs::File::open(path).map_err(|_| Error::Input)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let actual = handle.metadata().map_err(|_| Error::Input)?;
            check(
                matches!(actual.mode() & 0o7777, 0o600 | 0o400)
                    && actual.dev() == meta.dev()
                    && actual.ino() == meta.ino(),
                Error::Auth,
            )?;
        }
        #[cfg(not(unix))]
        check(false, Error::Auth)?;
        serde_json::from_slice(&read(handle, 8192)?).map_err(|_| Error::Input)
    }

    pub fn verify(&self, data: &[u8]) -> Result<Verified, Error> {
        let key = hex::decode(&self.key_hex).map_err(|_| Error::Auth)?;
        check(key.len() == 32 && key.iter().any(|&b| b != 0), Error::Auth)?;
        let (tag, body) = data.split_at_checked(65).ok_or(Error::Input)?;
        check(tag[64] == b'\n', Error::Input)?;
        let expected = hex::decode(&tag[..64]).map_err(|_| Error::Input)?;
        let mut mac = Hmac::<Sha256>::new_from_slice(&key).map_err(|_| Error::Auth)?;
        mac.update(body);
        mac.verify_slice(&expected).map_err(|_| Error::Auth)?;
        let doc: Document = serde_json::from_slice(body).map_err(|_| Error::Input)?;
        check(
            doc.schema == "burncloud.supply.v1"
                && doc.channel == self.channel
                && doc.source == self.source
                && valid(&doc.channel)
                && valid(&doc.source)
                && doc.account_sha256 == self.account_sha256,
            Error::Auth,
        )?;
        let account = hex::decode(&doc.account_sha256).map_err(|_| Error::Auth)?;
        check(account.len() == 32, Error::Auth)?;
        check(
            doc.issued_ms > 0
                && doc.revision > 0
                && doc.expires_ms > doc.issued_ms
                && doc.expires_ms - doc.issued_ms <= self.max_age_ms,
            Error::Input,
        )?;
        let (stream, scope) = doc.payload.stream();
        check(
            stream == self.stream && scope == self.scope_model,
            Error::Auth,
        )?;
        let mut routes = None;
        match &doc.payload {
            Payload::Openai(v) => check(
                valid(scope)
                    && v.effective_ms > 0
                    && v.effective_ms <= doc.issued_ms
                    && v.url == pricing_openai::OPENAI_PRICING_URL,
                Error::Input,
            )?,
            Payload::Review(v) => check(valid(scope) && valid(&v.proposal), Error::Input)?,
            Payload::Qiniu(v) => routes = Some(self.discover(v)?),
            Payload::Catalog(batch) => batch.validate()?,
            Payload::Discount(d) => check(
                (scope.is_empty() || valid(scope))
                    && d.denominator > 0
                    && d.numerator <= d.denominator
                    && i64::try_from(d.denominator).is_ok(),
                Error::Input,
            )?,
        }
        let mut hash = Sha256::new();
        hash.update(serde_json::to_vec(&doc).map_err(|_| Error::Input)?);
        if let Some(ref bindings) = routes {
            hash.update(serde_json::to_vec(bindings).map_err(|_| Error::Input)?);
        }
        let digest = hash.finalize().to_vec();
        Ok(Verified {
            routes,
            document: doc,
            digest,
            account,
        })
    }
}

impl Payload {
    pub fn stream(&self) -> (&'static str, &str) {
        match self {
            Self::Openai(v) => ("openai", &v.model),
            Self::Review(v) => ("review", &v.model),
            Self::Qiniu(_) => ("qiniu", ""),
            Self::Catalog(_) => ("catalog", ""),
            Self::Discount(d) => ("discount", &d.scope_model),
        }
    }
}

impl Catalog {
    fn validate(&self) -> Result<(), Error> {
        check(
            self.success
                && self.complete
                && self.page_count == self.pages.len()
                && self.page_count > 0,
            Error::Input,
        )?;
        let mut seen = BTreeSet::new();
        for (index, page) in self.pages.iter().enumerate() {
            check(
                index + 1 == page.number && (!page.routes.is_empty() || self.page_count == 1),
                Error::Input,
            )?;
            for route in &page.routes {
                check(
                    valid(&route.model)
                        && route.model == route.upstream
                        && seen.insert(&route.model)
                        && route.max_output_tokens > 0,
                    Error::Input,
                )?;
            }
        }
        check(seen.len() == self.total, Error::Input)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source {
    pub model: String,
    pub effective_ms: i64,
    pub markdown: String,
    pub url: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Review {
    pub model: String,
    pub proposal: String,
    pub approve: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    model: String,
    upstream: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Discovery {
    raw: String,
    total: usize,
    success: bool,
    complete: bool,
}

impl Policy {
    fn discover(&self, snapshot: &Discovery) -> Result<Catalog, Error> {
        check(snapshot.complete && snapshot.success, Error::Input)?;
        let list =
            pricing_qiniu::parse_qiniu_model_list(&snapshot.raw).map_err(|_| Error::Input)?;
        check(list.len() == snapshot.total, Error::Input)?;
        let mut aliases = std::collections::BTreeMap::new();
        let mut seen = BTreeSet::new();
        for name in &self.mappings {
            check(
                valid(&name.model)
                    && valid(&name.upstream)
                    && seen.insert(&name.model)
                    && aliases
                        .insert(name.upstream.as_str(), &name.model)
                        .is_none(),
                Error::Auth,
            )?;
        }
        let mut routes = Vec::new();
        for item in list.entries() {
            if item.service_status == pricing_qiniu::QiniuServiceStatus::Unavailable {
                continue;
            }
            let upstream = item.id.as_str();
            let model = aliases.get(upstream).ok_or(Error::Auth)?;
            let limit = item.max_output_tokens.get();
            check(limit > 0, Error::Input)?;
            routes.push(Route {
                model: (*model).clone(),
                upstream: upstream.to_owned(),
                max_output_tokens: i64::try_from(limit).map_err(|_| Error::Input)?,
            });
        }
        Ok(Catalog {
            success: true,
            complete: true,
            total: routes.len(),
            page_count: 1,
            pages: vec![Page { number: 1, routes }],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> Policy {
        Policy {
            channel: "primary".into(),
            source: "test".into(),
            account_sha256: "f0".repeat(32),
            stream: "catalog".into(),
            scope_model: String::new(),
            key_hex: "a0".repeat(32),
            max_age_ms: 100,
            mappings: Vec::new(),
        }
    }

    fn sign(payload: &str) -> Vec<u8> {
        let body = format!(
            r#"{{"schema":"burncloud.supply.v1","source":"test","account_sha256":"{}","channel":"primary","revision":1,"issued_ms":20,"expires_ms":99,"payload":{payload}}}"#,
            "f0".repeat(32)
        );
        let mut mac = Hmac::<Sha256>::new_from_slice(&[0xa0; 32]).unwrap();
        mac.update(body.as_bytes());
        format!("{}\n{body}", hex::encode(mac.finalize().into_bytes())).into_bytes()
    }

    #[test]
    fn complete_snapshot_has_every_page_once_and_exact_mapping() {
        let valid = r#"{"catalog":{"success":true,"complete":true,"total":2,"page_count":2,"pages":[{"number":1,"routes":[{"model":"one","upstream":"one","max_output_tokens":9}]},{"number":2,"routes":[{"model":"two","upstream":"two","max_output_tokens":7}]}]}}"#;
        let p = policy();
        assert!(p.verify(&sign(valid)).is_ok());
        for malformed in [
            valid.replace("two", "one"),
            valid.replace("true", "false"),
            valid.replace("number\":2", "number\":1"),
            valid.replace("total\":2", "total\":1"),
            valid.replace("upstream\":\"two", "upstream\":\"one"),
            valid.replace("tokens\":7", "tokens\":0"),
            valid.replace("count\":2", "count\":3"),
            valid.replace("count\":2", "count\":2,\"next\":1"),
        ] {
            assert!(p.verify(&sign(&malformed)).is_err());
        }
        let mut tampered = sign(valid);
        tampered.push(b' ');
        assert!(matches!(p.verify(&tampered), Err(Error::Auth)));
    }

    #[test]
    fn only_a_signed_explicit_ratio_for_the_exact_scope_is_accepted() {
        let payload = r#"{"discount":{"scope_model":"one","numerator":1,"denominator":1}}"#;
        let mut p = policy();
        assert!(p.verify(&sign(payload)).is_err());
        p.stream = "discount".into();
        assert!(p.verify(&sign(payload)).is_err());
        p.scope_model = "one".into();
        assert!(p.verify(&sign(payload)).is_ok());
        assert!(p
            .verify(&sign(
                &payload.replace("denominator\":1", "denominator\":0")
            ))
            .is_err());
        p.key_hex.clear();
        assert!(p.verify(&sign(payload)).is_err());
    }
}

#[test]
fn identifier_rejects_each_invalid_shape() {
    for id in ["", " leading", "trailing ", "a\nb", &"a".repeat(257)] {
        assert!(!valid(id));
    }
    assert!(valid(&"a".repeat(256)));
}
