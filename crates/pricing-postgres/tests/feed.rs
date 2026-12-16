//! Feed ingestion in a fresh database schema with synthetic channel data.
#![cfg(unix)]

use hmac::{Hmac, KeyInit, Mac};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::PgPool;
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::process::{Command, Stdio};

struct Feed {
    pool: PgPool,
    url: String,
    path: PathBuf,
    issued: i64,
}

impl Drop for Feed {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

impl Feed {
    async fn new() -> Self {
        let base = std::env::var("DATABASE_URL").unwrap();
        let admin = PgPool::connect(&base).await.unwrap();
        let id: i64 = sqlx::query_scalar("SELECT txid_current()")
            .fetch_one(&admin)
            .await
            .unwrap();
        let schema = format!("feed_{id}");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let sep = if base.contains('?') { '&' } else { '?' };
        let url = format!("{base}{sep}options[search_path]={schema}");
        let pool = PgPool::connect(&url).await.unwrap();
        pricing_postgres::PostgresPriceVersions::new(pool.clone())
            .migrate()
            .await
            .unwrap();
        let path = std::env::temp_dir().join(format!("{schema}_{}.json", std::process::id()));
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        let issued =
            sqlx::query_scalar("SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint")
                .fetch_one(&pool)
                .await
                .unwrap();
        let feed = Self {
            pool,
            url,
            path,
            issued,
        };
        feed.sql("CREATE TABLE channel_registry(id text PRIMARY KEY, account text);
        INSERT INTO channel_registry VALUES ('c','test');
        CREATE TABLE supply_suppliers(id text,enabled bool);
        CREATE TABLE supply_platforms(id text,supplier_id text,enabled bool);
        CREATE TABLE supply_channel_limits(channel text,platform_id text,account_digest bytea,enabled bool);
        INSERT INTO supply_suppliers VALUES ('s',true);
        INSERT INTO supply_platforms VALUES ('p','s',true);
        INSERT INTO supply_channel_limits VALUES ('c','p',sha256('test'),true);
        CREATE TABLE catalog(model text,channel text,status text,max_output_tokens bigint,updated_at bigint,
            PRIMARY KEY(model,channel));
        CREATE TABLE catalog_feed_channels(channel text PRIMARY KEY,revision bigint);
        CREATE TABLE catalog_feed_names(channel text,model text,upstream text);
        CREATE FUNCTION assert_price_lock() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NOT EXISTS (SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND mode='ShareLock'
              AND relation='selling_price_versions'::regclass) THEN RAISE EXCEPTION 'missing lock'; END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER listing_lock BEFORE INSERT ON catalog FOR EACH ROW EXECUTE FUNCTION assert_price_lock();").await;
        assert_eq!(
            feed.run("--migrate", b"").unwrap(),
            json!({"migrated":true})
        );
        feed
    }

    async fn sql(&self, sql: &'static str) {
        sqlx::raw_sql(sql).execute(&self.pool).await.unwrap();
    }

    fn run(&self, arg: &str, input: &[u8]) -> Result<Value, String> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_supply-feed"))
            .env("DATABASE_URL", &self.url)
            .arg(arg)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _ = child.stdin.take().unwrap().write_all(input);
        let output = child.wait_with_output().unwrap();
        if !output.status.success() {
            return Err(String::from_utf8(output.stderr).unwrap());
        }
        Ok(serde_json::from_slice(&output.stdout).unwrap())
    }

    fn doc(&self, rev: i64, payload: &Value) -> Value {
        json!({"schema":"burncloud.supply.v1","channel":"c","source":"supplier",
             "account_sha256":hex::encode(Sha256::digest(b"test")),"revision":rev,
             "issued_ms":self.issued,"expires_ms":self.issued+120_000,"payload":payload})
    }

    fn sign(&self, doc: &Value, scope: &str, key: &[u8]) -> Vec<u8> {
        let payload = doc["payload"].as_object().unwrap();
        let policy = json!({"source":doc["source"],"channel":"c","account_sha256":doc["account_sha256"],
            "stream":payload.keys().next().unwrap(),"scope_model":scope,"key_hex":hex::encode(key),"max_age_ms":120_000});
        std::fs::write(&self.path, policy.to_string()).unwrap();
        let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
        let body = doc.to_string();
        mac.update(body.as_bytes());
        format!("{}\n{body}", hex::encode(mac.finalize().into_bytes())).into_bytes()
    }

    fn send(&self, doc: &Value, scope: &str) -> Result<Value, String> {
        self.run(
            self.path.to_str().unwrap(),
            &self.sign(doc, scope, &[11; 32]),
        )
    }
}

fn discount(n: u64, d: u64) -> Value {
    json!({"discount":{"scope_model":"","numerator":n,"denominator":d}})
}

fn listing(routes: &[&str]) -> Value {
    let rows: Vec<_> = routes
        .iter()
        .map(|m| json!({"model":m,"upstream":m,"max_output_tokens":8}))
        .collect();
    json!({"catalog":{"success":true,"complete":true,"total":rows.len(),"page_count":1,
              "pages":[{"number":1,"routes":rows}]}})
}

fn execute(test: impl AsyncFnOnce(Feed)) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let feed = Feed::new().await;
            let pool = feed.pool.clone();
            test(feed).await;
            let schema: String = sqlx::query_scalar("SELECT current_schema()")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert!(schema.strip_prefix("feed_").unwrap().parse::<i64>().is_ok());
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&pool)
                .await
                .unwrap();
        });
}

#[test]
fn signed_discount_binds_source_time_and_replay_order() {
    execute(async |f| {
        let d = f.doc(2, &discount(1, 2));
        let path = f.path.to_str().unwrap();
        for key in [&[0; 32][..], &[1; 31]] {
            assert!(f
                .run(path, &f.sign(&d, "", key))
                .unwrap_err()
                .contains("授权"));
        }
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(f.send(&d, "").unwrap_err().contains("授权"));
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).unwrap();
        for (field, bad) in [
            ("schema", json!("invalid")),
            ("source", json!("")),
            ("channel", json!("other")),
            ("issued_ms", json!(0)),
            ("revision", json!(0)),
            ("expires_ms", json!(f.issued)),
            ("expires_ms", json!(f.issued + 120_001)),
            ("issued_ms", json!(f.issued + 100_000)),
            ("account_sha256", json!("00".repeat(32))),
        ] {
            let mut invalid = d.clone();
            invalid[field] = bad.clone();
            if field == "issued_ms" && bad == 0 {
                invalid["expires_ms"] = json!(100);
            }
            let error = f.send(&invalid, "").unwrap_err();
            if matches!(field, "issued_ms" | "expires_ms" | "revision") && bad != f.issued + 100_000
            {
                assert!(error.contains("输入"), "{field}");
            }
        }
        assert!(f
            .send(&f.doc(1, &discount(0, 0)), "")
            .unwrap_err()
            .contains("输入"));
        assert_eq!(
            f.send(&d, "").unwrap(),
            json!({"changed":1,"stream":"discount","revision":2,"replay":false})
        );
        assert_eq!(f.send(&d, "").unwrap()["replay"], true);

        assert!(f.send(&f.doc(2, &discount(1, 3)), "").is_err());
        assert!(f.send(&f.doc(1, &discount(1, 3)), "").is_err());
        let mut older = f.doc(3, &discount(1, 3));
        older["issued_ms"] = json!(f.issued - 1);
        older["expires_ms"] = json!(f.issued + 1000);
        assert!(f.send(&older, "").is_err());
        assert_eq!(
            f.send(&f.doc(3, &discount(1, 3)), "").unwrap()["changed"],
            1
        );
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM discount_versions WHERE numerator=1 AND denominator=2",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        assert_eq!(count, 1);
    });
}

#[test]
fn catalog_requires_active_priced_routes_and_records_real_changes() {
    execute(async |mut f| {
        let missing = f.doc(1, &listing(&["a"]));
        assert!(f.send(&missing, "").unwrap_err().contains("渠道售价"));
        f.sql("INSERT INTO selling_price_versions
          SELECT m,'c',m,'USD',10,'USD',1,'USD',20,1,'o','d','USD',1,1,1 FROM unnest(ARRAY['a','b']) t(m);
          UPDATE supply_channel_limits SET enabled=false").await;
        assert!(f.send(&missing, "").unwrap_err().contains("授权"));
        f.sql("UPDATE supply_channel_limits SET enabled=true").await;
        let first = f.doc(1, &listing(&["a", "b"]));
        let mut padded = f.sign(&first, "", &[11; 32]);
        padded.resize(4_194_305, b' ');
        assert!(f
            .run(f.path.to_str().unwrap(), &padded)
            .unwrap_err()
            .contains("输入"));
        assert_eq!(f.send(&first, "").unwrap()["changed"], 2);
        let at: i64 = sqlx::query_scalar("SELECT max(updated_at) FROM catalog")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        f.issued = at - 1;
        assert!(f
            .send(&f.doc(2, &listing(&[])), "")
            .unwrap_err()
            .contains("冲突"));
        f.issued = at;
        assert_eq!(f.send(&f.doc(2, &listing(&[])), "").unwrap()["changed"], 2);
        let empty =
            json!({"catalog":{"complete":true,"success":true,"total":0,"page_count":0,"pages":[]}});
        assert!(f.send(&f.doc(3, &empty), "").unwrap_err().contains("输入"));
    });
}

fn offer(at: i64, input: u32) -> Value {
    let page = format!(
        "Flagship models\nPrices per 1M tokens.\nStandard\n### Standard pricing data\n\n\
        | Model | Input | Output | Cached input |\n| --- | --- | --- | --- |\n\
        | gpt-4o | ${input} | $10 | $1 |\n\nBatch\n"
    );
    json!({"openai":{"model":"gpt-4o","effective_ms":at,"url":pricing_openai::OPENAI_PRICING_URL,"markdown":page}})
}

#[test]
fn signed_offers_publish_then_require_an_independent_decision() {
    execute(async |f| {
        let model = "gpt-4o";
        let send = |rev, payload| f.send(&f.doc(rev, &payload), model);
        f.sql("CREATE FUNCTION verify_rate_lock() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
              IF NOT EXISTS(SELECT FROM pg_locks WHERE pid=pg_backend_pid() AND mode='ShareLock'
                  AND relation='discount_versions'::regclass) THEN RAISE EXCEPTION 'missing discount lock'; END IF;
              RETURN NEW;
            END $$;
            CREATE TRIGGER verify_rate_lock BEFORE INSERT ON official_price_versions
                FOR EACH ROW EXECUTE FUNCTION verify_rate_lock()").await;
        f.send(&f.doc(1, &discount(0, 2)), "").unwrap();
        assert!(send(1, offer(1, 2)).unwrap_err().contains("渠道售价"));
        f.send(&f.doc(2, &discount(1, 2)), "").unwrap();
        assert!(send(1, offer(0, 2)).unwrap_err().contains("输入"));
        let mut incomplete = offer(1, 2);
        incomplete["openai"]["markdown"] = json!(incomplete["openai"]["markdown"]
            .as_str()
            .unwrap()
            .replace("Batch", ""));
        assert!(send(1, incomplete).unwrap_err().contains("输入"));
        assert_eq!(
            send(1, offer(1, 2)).unwrap()["result"]["state"],
            "published"
        );
        assert!(send(2, offer(1, 3)).unwrap_err().contains("冲突"));
        let pending = send(2, offer(2, 8)).unwrap();
        let id = &pending["result"]["proposal"];
        assert_eq!(pending["result"]["state"], "pending");
        let empty = json!({"review":{"model":model,"proposal":"","approve":true}});
        assert!(send(1, empty).unwrap_err().contains("输入"));
        let review = |rev, actor, approve| {
            let mut doc = f.doc(
                rev,
                &json!({"review":{"model":model,"proposal":id,"approve":approve}}),
            );
            doc["source"] = json!(actor);
            f.send(&doc, model)
        };
        assert!(review(1, "supplier", true).is_err());
        assert_eq!(review(1, "operator", true).unwrap()["changed"], 1);
        assert!(review(2, "operator", false).is_err());
        assert_eq!(review(2, "operator", true).unwrap()["changed"], 0);
        f.sql("CREATE VIEW holds AS SELECT 'user' AS account,'req' AS request,'k' AS hold_key,'settled' AS state;
            CREATE VIEW entries AS SELECT 'user' AS account_id,'req' AS reference,'k' AS entry_key,
               'request' AS reference_kind,'held' AS account_kind,'debit' AS direction,'usd' AS currency,1 AS basis_id;
            CREATE VIEW settlement_bases AS SELECT 1 AS id,channel,model,effective_at AS at,id AS price_version,
               cost_input_minor AS cost_input,cost_cached_input_minor AS cost_cached_input,cost_output_minor AS cost_output,
               input_minor AS selling_input,cached_input_minor AS selling_cached_input,output_minor AS selling_output
               FROM selling_price_versions ORDER BY effective_at DESC LIMIT 1").await;
        let trace = |who| {
            f.run(
                "--trace",
                json!({"account":who,"request":"req"})
                    .to_string()
                    .as_bytes(),
            )
        };
        let lookup = |time| {
            f.run(
                "--at",
                json!({"channel":"c","model":model,"platform":"openai","at":time})
                    .to_string()
                    .as_bytes(),
            )
        };
        let bill = trace("user").unwrap();
        assert_eq!(&bill["sale_id"], id);
        assert_eq!(
            bill["prices"],
            json!([4_200_000_000_i64, 525_000_000_i64, 5_250_000_000_i64])
        );
        assert_eq!(lookup(bill["at"].clone()).unwrap(), bill);
        assert!(trace("").unwrap_err().contains("输入"));
        assert!(lookup(json!(-1)).unwrap_err().contains("输入"));
    });
}

#[test]
fn replay_restores_legacy_names_and_watch_applies_bound_discovery() {
    use std::io::{BufRead, BufReader};
    execute(async |mut f| {
        f.sql(
            "INSERT INTO selling_price_versions VALUES
              ('a','c','a','USD',10,'USD',1,'USD',20,1,'o','d','USD',1,1,1)",
        )
        .await;
        let doc = f.doc(1, &listing(&["a"]));
        f.send(&doc, "").unwrap();
        f.sql(
            "INSERT INTO pricing_feed_legacy_direct(channel,revision) VALUES('c',1);
             DELETE FROM catalog_feed_names",
        )
        .await;
        assert_eq!(f.send(&doc, "").unwrap()["replay"], true);
        let name = || {
            sqlx::query_scalar::<_, String>("SELECT upstream FROM catalog_feed_names")
                .fetch_one(&f.pool)
        };
        assert_eq!(name().await.unwrap(), "a");
        f.issued = sqlx::query_scalar("SELECT max(updated_at) FROM catalog")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        let feed = |limit, success| {
            let raw = json!({"object":"list","data":[{"object":"model","id":"alias","created":1,
                "owned_by":"system","context_length":99,"service_status":"available","max_tokens":limit}]});
            let snapshot = json!({"qiniu":{"raw":raw.to_string(),"total":1,"success":success,"complete":true}});
            f.sign(&f.doc(2, &snapshot), "", &[11; 32])
        };
        let policy = f.path.to_str().unwrap();
        let bind = |data: Vec<u8>, alias: &str| {
            let mut p: Value = serde_json::from_slice(&std::fs::read(policy).unwrap()).unwrap();
            p["mappings"] =
                json!([{"model":"a","upstream":"alias"},{"model":alias,"upstream":"other"}]);
            std::fs::write(policy, p.to_string()).unwrap();
            data
        };
        assert!(f.run(policy, &bind(feed(1, false), "b")).is_err());
        assert!(f
            .run(policy, &bind(feed(0, true), "b"))
            .unwrap_err()
            .contains("输入"));
        assert!(f.run(policy, &bind(feed(1, true), "a")).is_err());
        let file = f.path.with_extension("signed");
        std::fs::File::create_new(&file)
            .unwrap()
            .write_all(&bind(feed(5, true), "b"))
            .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_supply-feed"))
            .env("DATABASE_URL", &f.url)
            .args(["--watch", policy])
            .arg(&file)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(BufReader::new(stdout).lines().next()).unwrap());
        let line = rx.recv_timeout(std::time::Duration::from_secs(15));
        let _ = child.kill();
        child.wait().unwrap();
        std::fs::remove_file(file).unwrap();
        let tick: Value = serde_json::from_str(&line.unwrap().unwrap().unwrap()).unwrap();
        assert_eq!(tick["stream"], "catalog");
        assert_eq!(name().await.unwrap(), "alias");
    });
}
