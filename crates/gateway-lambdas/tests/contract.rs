//! Contract tests: the consumer API v1 as documented in docs/API.md, driven
//! end to end through the poller (mock feed) and the axum router on the in-memory store.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{DateTime, TimeZone, Utc};
use gateway_core::webhook;
use gateway_lambdas::admin::{NoFnb, Poller};
use gateway_lambdas::api::{router, AppState, CallerArn};
use gateway_lambdas::config::Config;
use gateway_lambdas::dispatcher::{Dispatcher, NoAlerts, SecretSource, Sender};
use gateway_store::memory::MemoryStore;
use gateway_store::{Account, AccountSource, Consumer, DeliveryStatus, Store, WebhookMode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

const C3: &str = "arn:aws:iam::111122223333:role/c3-rest";
const OTHER: &str = "arn:aws:iam::111122223333:role/other-business";

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 29, 10, 0, 0).unwrap()
}

struct World {
    store: Arc<MemoryStore>,
    poller: Poller,
    app: axum::Router,
    mock_account: String,
}

async fn world() -> World {
    world_with(false).await
}

/// `demo = false` keeps consumers on the small `basic` scenario account only, which the
/// detailed assertions below are written against; `demo = true` grants the demo accounts too.
async fn world_with(demo: bool) -> World {
    let store = Arc::new(MemoryStore::new());
    let mut cfg = Config::for_tests();
    cfg.window.backfill_days = 30;
    cfg.c3_principals = vec![C3.to_string()];
    cfg.c3_webhook_secret_id = "fnb-gateway/sandbox/webhook-c3".into();
    cfg.c3_webhook_url = "https://c3.example.test/v1/internal/fnb/events".into();
    let poller = Poller {
        store: store.clone(),
        cfg,
        fnb: Arc::new(NoFnb),
    };
    let seeded = poller
        .handle(json!({"action": "seed"}), now(), "t")
        .await
        .unwrap();
    let mock_account = seeded["mockAccountId"].as_str().unwrap().to_string();
    if !demo {
        for mut c in store.list_consumers().await.unwrap() {
            c.allowed_account_ids.retain(|a| *a == mock_account);
            store.put_consumer(&c).await.unwrap();
        }
    }
    // A second business with its own (FNB, unpolled) account and consumer.
    store
        .put_account(&Account {
            account_id: "acc_OTHERBUSINESS".into(),
            label: "Other business".into(),
            masked_number: "****9876".into(),
            currency: "ZAR".into(),
            business_id: "other".into(),
            source: AccountSource::Fnb,
            simulated: false,
            enabled: true,
            history_starts_at: None,
            created_at: "2026-11-01T00:00:00Z".into(),
        })
        .await
        .unwrap();
    store
        .put_consumer(&Consumer {
            consumer_id: "other".into(),
            principals: vec![OTHER.into()],
            allowed_account_ids: vec!["acc_OTHERBUSINESS".into()],
            webhook: None,
            description: "".into(),
        })
        .await
        .unwrap();
    let clock: gateway_lambdas::api::Clock = Arc::new(now);
    let app = router(AppState::new(store.clone(), "sandbox", "test", clock));
    World {
        store,
        poller,
        app,
        mock_account,
    }
}

async fn call(app: &axum::Router, caller: Option<&str>, uri: &str) -> (StatusCode, Value) {
    let mut req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    if let Some(c) = caller {
        // Simulates API Gateway's SigV4-verified identity (assumed-role session ARN).
        let arn = c
            .replace("arn:aws:iam::", "arn:aws:sts::")
            .replace(":role/", ":assumed-role/")
            + "/lambda-session";
        req.extensions_mut().insert(CallerArn(arn));
    }
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn replay(w: &World, step: u32) -> Value {
    w.poller
        .handle(json!({"action": "mock_replay", "step": step}), now(), "t")
        .await
        .unwrap()
}

fn assert_transaction_shape(t: &Value) {
    for k in [
        "id",
        "accountId",
        "bookingDate",
        "valueDate",
        "amount",
        "creditDebit",
        "availability",
        "remittanceUnstructured",
        "endToEndId",
        "entryId",
        "seenAt",
        "ingestSeq",
        "futureDated",
        "simulated",
        "backfill",
        "lateArrival",
        "reversal",
    ] {
        assert!(t.get(k).is_some(), "transaction missing {k}: {t}");
    }
    assert!(t["id"].as_str().unwrap().starts_with("gt_"));
    assert!(t["amount"]["cents"].is_i64());
    assert_eq!(t["amount"]["currency"], "ZAR");
    assert!(
        t.get("dedupeKey").is_none(),
        "dedupeKey must not be exposed"
    );
    assert!(t.get("contentHash").is_none());
    assert!(t.get("raw").is_none());
}

#[tokio::test]
async fn auth_and_scope() {
    let w = world().await;
    let (s, b) = call(&w.app, None, "/v1/accounts").await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
    assert_eq!(b["error"]["code"], "unauthenticated");
    let (s, _) = call(
        &w.app,
        Some("arn:aws:iam::111122223333:role/stranger"),
        "/v1/accounts",
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN);
    let (s, b) = call(&w.app, Some(C3), "/v1/accounts").await;
    assert_eq!(s, StatusCode::OK);
    let items = b["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "c3 sees only its accounts");
    assert_eq!(items[0]["simulated"], true);
    assert!(items[0]["label"].as_str().unwrap().contains("SYNTHETIC"));
    // Out of scope is 404, not 403.
    let (s, b) = call(
        &w.app,
        Some(C3),
        "/v1/accounts/acc_OTHERBUSINESS/transactions?fromDate=2026-11-01&toDate=2026-11-29",
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(b["error"]["code"], "not_found");
    let (s, _) = call(
        &w.app,
        Some(OTHER),
        &format!(
            "/v1/accounts/{}/transactions?fromDate=2026-11-01&toDate=2026-11-29",
            w.mock_account
        ),
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _) = call(&w.app, Some(C3), "/v1/health").await;
    assert_eq!(s, StatusCode::OK);
}

#[tokio::test]
async fn full_replay_contract() {
    let w = world().await;
    // Before any poll: not healthy, no coverage.
    let (_, b) = call(&w.app, Some(C3), "/v1/sync-status").await;
    assert_eq!(b["healthy"], false);
    assert!(b["coveredThrough"].is_null());

    let r1 = replay(&w, 1).await;
    assert_eq!(r1["pass"]["inserted"], 7, "{r1}");
    assert_eq!(r1["pass"]["backfill"], true);
    // Idempotent: replaying the same step creates nothing new.
    let again = replay(&w, 1).await;
    assert_eq!(again["pass"]["inserted"], 0, "{again}");
    assert_eq!(again["pass"]["existing"], 7);
    let r2 = replay(&w, 2).await;
    assert_eq!(r2["pass"]["inserted"], 2, "{r2}");
    assert_eq!(r2["pass"]["reversalsSuspected"], 1);
    assert_eq!(r2["pass"]["observedChanged"], 1);
    assert_eq!(w.store.txn_count().await, 9);

    let acc = &w.mock_account;
    // List: ordered by bookingDate then ingestSeq, with coveredThrough and sync.
    let (s, b) = call(
        &w.app,
        Some(C3),
        &format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-20&toDate=2026-11-29"),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    let items = b["items"].as_array().unwrap();
    assert_eq!(items.len(), 9);
    for t in items {
        assert_transaction_shape(t);
    }
    let keys: Vec<(String, u64)> = items
        .iter()
        .map(|t| {
            (
                t["bookingDate"].as_str().unwrap().to_string(),
                t["ingestSeq"].as_u64().unwrap(),
            )
        })
        .collect();
    let mut sorted = keys.clone();
    sorted.sort();
    assert_eq!(keys, sorted);
    assert_eq!(b["coveredThrough"], "2026-11-29");
    assert_eq!(b["sync"]["healthy"], true);
    assert_eq!(b["sync"]["state"], "ok");

    // The legitimate identical pair is stored twice with distinct ids.
    let pair: Vec<&Value> = items
        .iter()
        .filter(|t| t["remittanceUnstructured"] == "c3-ab2k-1")
        .collect();
    assert_eq!(pair.len(), 2);
    assert_ne!(pair[0]["id"], pair[1]["id"]);

    // futureDated, lateArrival, backfill flags.
    let future = items
        .iter()
        .find(|t| t["remittanceUnstructured"] == "c3-mn3x-16")
        .unwrap();
    assert_eq!(future["futureDated"], true);
    let late = items
        .iter()
        .find(|t| t["remittanceUnstructured"] == "c3-zz9a-17")
        .unwrap();
    assert_eq!(late["lateArrival"], true);
    assert_eq!(late["backfill"], false);
    assert_eq!(
        items
            .iter()
            .find(|t| t["remittanceUnstructured"] == "c3-ab2k-14")
            .unwrap()["backfill"],
        true
    );

    // creditDebit filter, dateField=value, pagination.
    let (_, b) = call(&w.app, Some(C3), &format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-20&toDate=2026-11-29&creditDebit=DEBIT")).await;
    assert_eq!(b["items"].as_array().unwrap().len(), 2);
    let (_, b) = call(
        &w.app,
        Some(C3),
        &format!(
            "/v1/accounts/{acc}/transactions?fromDate=2026-12-01&toDate=2026-12-31&dateField=value"
        ),
    )
    .await;
    assert_eq!(
        b["items"].as_array().unwrap().len(),
        1,
        "future value date found by dateField=value"
    );
    let mut seen = Vec::new();
    let mut uri =
        format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-20&toDate=2026-11-29&limit=2");
    loop {
        let (s, b) = call(&w.app, Some(C3), &uri).await;
        assert_eq!(s, StatusCode::OK, "{b}");
        for t in b["items"].as_array().unwrap() {
            seen.push(t["id"].as_str().unwrap().to_string());
        }
        match b["nextCursor"].as_str() {
            Some(c) => uri = format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-20&toDate=2026-11-29&limit=2&cursor={c}"),
            None => break,
        }
    }
    assert_eq!(seen.len(), 9);
    let uniq: std::collections::HashSet<_> = seen.iter().collect();
    assert_eq!(uniq.len(), 9);

    // Get by id, and 404 for unknown or out of scope.
    let id = &seen[0];
    let (s, t) = call(&w.app, Some(C3), &format!("/v1/transactions/{id}")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(&t["id"], id);
    let (s, _) = call(&w.app, Some(OTHER), &format!("/v1/transactions/{id}")).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    let (s, _) = call(&w.app, Some(C3), "/v1/transactions/gt_DOESNOTEXIST").await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    // Search: exact (default, normalised), contains, amountCents, endToEndId.
    let (s, b) = call(
        &w.app,
        Some(C3),
        "/v1/transactions?reference=C3%20AB2K%2014",
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["items"].as_array().unwrap().len(), 1);
    assert_eq!(b["items"][0]["matchedOn"], "remittance");
    assert_eq!(b["coveredThrough"], "2026-11-29");
    assert_eq!(b["sync"]["healthy"], true);
    let (_, b) = call(&w.app, Some(C3), "/v1/transactions?reference=c3-ab2k-1").await;
    assert_eq!(
        b["items"].as_array().unwrap().len(),
        2,
        "exact does not return the c3-ab2k-14 prefix match"
    );
    let (_, b) = call(
        &w.app,
        Some(C3),
        "/v1/transactions?reference=c3-ab2k-1&match=contains",
    )
    .await;
    assert_eq!(
        b["items"].as_array().unwrap().len(),
        3,
        "contains returns prefix candidates; c3 applies the boundary rule"
    );
    let (_, b) = call(
        &w.app,
        Some(C3),
        "/v1/transactions?reference=c3-ab2k-1&match=contains&amountCents=25000",
    )
    .await;
    assert_eq!(b["items"].as_array().unwrap().len(), 1);
    let (_, b) = call(
        &w.app,
        Some(C3),
        "/v1/transactions?reference=c3-pq7r-15&creditDebit=CREDIT",
    )
    .await;
    assert_eq!(b["items"].as_array().unwrap().len(), 1);
    let (_, b) = call(&w.app, Some(C3), "/v1/transactions?reference=MOCKE2E0001").await;
    assert_eq!(b["items"].as_array().unwrap().len(), 2);
    assert!(b["items"]
        .as_array()
        .unwrap()
        .iter()
        .all(|t| t["matchedOn"] == "endToEndId"));
    let (s, _) = call(&w.app, Some(C3), "/v1/transactions?reference=x&match=fuzzy").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, _) = call(&w.app, Some(C3), "/v1/transactions").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
    let (s, _) = call(
        &w.app,
        Some(C3),
        "/v1/transactions?reference=x&accountId=acc_OTHERBUSINESS",
    )
    .await;
    assert_eq!(s, StatusCode::NOT_FOUND);

    // Reversal annotations on both sides.
    let (_, b) = call(&w.app, Some(C3), "/v1/transactions?reference=MOCKE2E0001").await;
    let credit = b["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["creditDebit"] == "CREDIT")
        .unwrap()
        .clone();
    let debit = b["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["creditDebit"] == "DEBIT")
        .unwrap()
        .clone();
    assert_eq!(debit["reversal"]["suspected"], true);
    assert_eq!(debit["reversal"]["role"], "reversal");
    assert_eq!(debit["reversal"]["relatedTransactionId"], credit["id"]);
    assert_eq!(debit["reversal"]["confidence"], "high");
    assert!(debit["reversal"]["matchBasis"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m == "amount+endToEndId"));
    assert_eq!(
        debit["reversal"]["candidates"][0]["transactionId"],
        credit["id"]
    );
    assert_eq!(credit["reversal"]["role"], "original");
    assert_eq!(credit["reversal"]["relatedTransactionId"], debit["id"]);

    // Events: full log, envelope shape, every transaction once, cursor resume.
    let (s, b) = call(&w.app, Some(C3), "/v1/events?limit=500").await;
    assert_eq!(s, StatusCode::OK);
    let evs = b["items"].as_array().unwrap();
    let count = |t: &str| evs.iter().filter(|e| e["type"] == t).count();
    assert_eq!(
        count("transaction.created"),
        9,
        "credits and debits, once each"
    );
    assert_eq!(count("transaction.reversed_suspected"), 1);
    assert_eq!(count("transaction.observed_changed"), 1);
    assert!(count("sync.status") >= 1);
    for e in evs {
        for k in ["eventId", "type", "occurredAt", "accountId", "simulated"] {
            assert!(e.get(k).is_some(), "event missing {k}");
        }
        assert!(e["eventId"].as_str().unwrap().starts_with("ev_"));
        assert!(serde_json::to_vec(e).unwrap().len() < 256 * 1024);
    }
    let created_ids: std::collections::HashSet<_> = evs
        .iter()
        .filter(|e| e["type"] == "transaction.created")
        .map(|e| e["transaction"]["id"].as_str().unwrap())
        .collect();
    assert_eq!(created_ids.len(), 9);
    let created_debits = evs
        .iter()
        .filter(|e| {
            e["type"] == "transaction.created" && e["transaction"]["creditDebit"] == "DEBIT"
        })
        .count();
    assert_eq!(created_debits, 2);
    let rev = evs
        .iter()
        .find(|e| e["type"] == "transaction.reversed_suspected")
        .unwrap();
    for k in [
        "transaction",
        "originalTransactionId",
        "matchBasis",
        "confidence",
        "candidates",
    ] {
        assert!(rev.get(k).is_some(), "reversed_suspected missing {k}");
    }
    let obs = evs
        .iter()
        .find(|e| e["type"] == "transaction.observed_changed")
        .unwrap();
    assert_eq!(obs["observation"]["field"], "availability");
    let created_flags = evs
        .iter()
        .find(|e| e["type"] == "transaction.created")
        .unwrap();
    assert!(created_flags.get("backfill").is_some() && created_flags.get("lateArrival").is_some());
    let cursor = b["nextCursor"].as_str().unwrap().to_string();
    let (_, b2) = call(&w.app, Some(C3), &format!("/v1/events?after={cursor}")).await;
    assert_eq!(b2["items"].as_array().unwrap().len(), 0);
    let (_, p1) = call(&w.app, Some(C3), "/v1/events?limit=5").await;
    assert_eq!(p1["items"].as_array().unwrap().len(), 5);
    assert_eq!(p1["hasMore"], true);
    let (_, p2) = call(
        &w.app,
        Some(C3),
        &format!(
            "/v1/events?limit=500&after={}",
            p1["nextCursor"].as_str().unwrap()
        ),
    )
    .await;
    assert_eq!(
        p1["items"].as_array().unwrap().len() + p2["items"].as_array().unwrap().len(),
        evs.len()
    );
    // Another business sees none of these events.
    let (_, b) = call(&w.app, Some(OTHER), "/v1/events").await;
    assert_eq!(b["items"].as_array().unwrap().len(), 0);

    // Reconciliation with the chain check.
    let (s, b) = call(&w.app, Some(C3), "/v1/reconciliation/daily?date=2026-11-26").await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(b["accounts"][0]["status"], "ties", "{b}");
    let (_, b) = call(&w.app, Some(C3), "/v1/reconciliation/daily?date=2026-11-27").await;
    assert_eq!(
        b["accounts"][0]["status"], "break",
        "the late arrival breaks the booking-order chain: {b}"
    );
    let (_, b) = call(&w.app, Some(C3), "/v1/reconciliation/daily?date=2026-11-01").await;
    assert_eq!(b["accounts"][0]["status"], "cannot_verify");
    let (s, _) = call(&w.app, Some(C3), "/v1/reconciliation/daily").await;
    assert_eq!(s, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn validation_errors_use_the_error_shape() {
    let w = world().await;
    let acc = &w.mock_account;
    for uri in [
        format!("/v1/accounts/{acc}/transactions?toDate=2026-11-29"),
        format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-29&toDate=2026-11-01"),
        format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-01&toDate=2026-11-29&limit=501"),
        format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-01&toDate=2026-11-29&dateField=posted"),
        format!("/v1/accounts/{acc}/transactions?fromDate=2026-11-01&toDate=2026-11-29&cursor=%%%"),
        "/v1/events?after=garbage".to_string(),
    ] {
        let (s, b) = call(&w.app, Some(C3), &uri).await;
        assert_eq!(s, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(b["error"]["code"], "invalid_request");
    }
    let (s, b) = call(&w.app, Some(C3), "/v1/nope").await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    assert_eq!(b["error"]["code"], "not_found");
}

#[tokio::test]
async fn mock_feed_is_impossible_outside_sandbox() {
    let store = Arc::new(MemoryStore::new());
    let mut cfg = Config::for_tests();
    cfg.stage = "prod".into();
    let p = Poller {
        store: store.clone(),
        cfg,
        fnb: Arc::new(NoFnb),
    };
    let seeded = p
        .handle(json!({"action": "seed"}), now(), "t")
        .await
        .unwrap();
    assert!(seeded["mockAccountId"].is_null());
    assert!(p
        .handle(json!({"action": "mock_replay", "step": 1}), now(), "t")
        .await
        .is_err());
    // Even if a mock account exists in the table, a prod poller refuses to read it.
    store
        .put_account(&Account {
            account_id: "acc_M".into(),
            source: AccountSource::Mock,
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    let out = p.handle(json!({}), now(), "t").await.unwrap();
    assert_eq!(out["passes"][0]["errorClass"], "not_configured");
    assert_eq!(store.txn_count().await, 0);
}

#[tokio::test]
async fn fnb_accounts_without_credentials_report_not_configured() {
    let w = world().await;
    let out = w.poller.handle(json!({}), now(), "t").await.unwrap();
    let other = out["passes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["accountId"] == "acc_OTHERBUSINESS")
        .unwrap();
    assert_eq!(other["state"], "degraded");
    assert_eq!(other["errorClass"], "not_configured");
    let (_, b) = call(&w.app, Some(OTHER), "/v1/sync-status").await;
    assert_eq!(b["healthy"], false);
    assert_eq!(b["accounts"][0]["errorClass"], "not_configured");
    // Backoff: the next scheduled poll is skipped.
    let out = w.poller.handle(json!({}), now(), "t").await.unwrap();
    let other = out["passes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["accountId"] == "acc_OTHERBUSINESS")
        .unwrap();
    assert_eq!(other["skipped"], "backoff");
}

#[tokio::test]
async fn poller_lease_is_exclusive() {
    let w = world().await;
    assert!(w
        .store
        .acquire_lease("poller", "someone-else", now().timestamp(), 240)
        .await
        .unwrap());
    let out = w.poller.handle(json!({}), now(), "me").await.unwrap();
    assert_eq!(out["skipped"], "lease_held");
    // Expired leases can be taken over.
    let later = now() + chrono::Duration::seconds(300);
    let out = w.poller.handle(json!({}), later, "me").await.unwrap();
    assert!(out.get("passes").is_some());
}

struct StaticSecret;
#[async_trait::async_trait]
impl SecretSource for StaticSecret {
    async fn get_string(&self, _: &str) -> anyhow::Result<String> {
        Ok("test-hmac-key".into())
    }
}

struct HttpTo(String);
#[async_trait::async_trait]
impl Sender for HttpTo {
    async fn post(
        &self,
        _url: &str,
        headers: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<u16, String> {
        gateway_lambdas::dispatcher::HttpSender::new()
            .post(&self.0, headers, body)
            .await
    }
}

#[tokio::test]
async fn webhook_dry_run_sends_nothing_and_live_signs_one_event_per_post() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let w = world().await;
    replay(&w, 1).await;
    replay(&w, 2).await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/internal/fnb/events"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let url = format!("{}/v1/internal/fnb/events", server.uri());

    // Dry run (the deployed default): signed, recorded, never sent.
    let d = Dispatcher {
        store: w.store.clone(),
        secrets: Arc::new(StaticSecret),
        sender: Arc::new(HttpTo(url.clone())),
        alerter: Arc::new(NoAlerts),
        global_mode: WebhookMode::DryRun,
    };
    let rep = d.run_once(now()).await.unwrap();
    assert!(rep.dry_run > 0);
    assert_eq!(rep.delivered, 0);
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(w
        .store
        .all_deliveries()
        .await
        .iter()
        .all(|x| x.status == DeliveryStatus::DryRun));

    // Live, with consumer mode live: new events are POSTed, one per request, signed.
    w.poller
        .handle(
            json!({"action": "set_webhook_mode", "consumerId": "c3", "mode": "live"}),
            now(),
            "t",
        )
        .await
        .unwrap();
    let d = Dispatcher {
        global_mode: WebhookMode::Live,
        ..d
    };
    replay(&w, 2).await; // nothing new
    w.poller
        .handle(
            json!({"action": "mock_replay", "step": 2, "anchorDate": "2026-11-28"}),
            now(),
            "t",
        )
        .await
        .unwrap();
    let rep = d.run_once(now()).await.unwrap();
    assert!(rep.delivered > 0, "{rep:?}");
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), rep.delivered);
    for r in &reqs {
        let h = |n: &str| r.headers.get(n).unwrap().to_str().unwrap().to_string();
        let ts: i64 = h("X-Gateway-Timestamp").parse().unwrap();
        assert_eq!(h("X-Gateway-Key-Id"), "c3-sandbox-1");
        assert!(webhook::verify(
            b"test-hmac-key",
            ts,
            &r.body,
            &h("X-Gateway-Signature"),
            now().timestamp(),
            300
        ));
        let v: Value = serde_json::from_slice(&r.body).unwrap();
        assert!(v.is_object(), "one event per delivery, no batches");
        assert_eq!(v["eventId"], h("X-Gateway-Event-Id"));
        assert!(r.body.len() <= 256 * 1024);
    }
    // Running again delivers nothing twice.
    let rep2 = d.run_once(now()).await.unwrap();
    assert_eq!(rep2.delivered, 0);

    // An operator replay re-sends exactly the named event, with the same eventId and body.
    let first = reqs[0].clone();
    let ev_id = first
        .headers
        .get("X-Gateway-Event-Id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    let out = w
        .poller
        .handle(
            json!({"action": "webhook_replay", "consumerId": "c3", "eventIds": [ev_id, "ev_UNKNOWN"]}),
            now(),
            "t",
        )
        .await
        .unwrap();
    assert_eq!(out["requeued"].as_array().unwrap().len(), 1);
    assert_eq!(out["missing"][0], "ev_UNKNOWN");
    let rep3 = d.run_once(now()).await.unwrap();
    assert_eq!(rep3.delivered, 1);
    let reqs = server.received_requests().await.unwrap();
    let last = reqs.last().unwrap();
    assert_eq!(last.body, first.body);
    assert_eq!(
        last.headers.get("X-Gateway-Event-Id"),
        first.headers.get("X-Gateway-Event-Id")
    );
    // Replays are capped.
    let many: Vec<String> = (0..11).map(|i| format!("ev_{i}")).collect();
    assert!(w
        .poller
        .handle(
            json!({"action": "webhook_replay", "consumerId": "c3", "eventIds": many}),
            now(),
            "t"
        )
        .await
        .is_err());
}

#[tokio::test]
async fn webhook_retries_with_backoff_then_dead_letters_after_24h() {
    use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
    let w = world().await;
    w.poller
        .handle(
            json!({"action": "set_webhook_mode", "consumerId": "c3", "mode": "live"}),
            now(),
            "t",
        )
        .await
        .unwrap();
    replay(&w, 1).await;
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;
    let d = Dispatcher {
        store: w.store.clone(),
        secrets: Arc::new(StaticSecret),
        sender: Arc::new(HttpTo(server.uri())),
        alerter: Arc::new(NoAlerts),
        global_mode: WebhookMode::Live,
    };
    let rep = d.run_once(now()).await.unwrap();
    assert!(rep.retried > 0 && rep.delivered == 0);
    let first: Vec<_> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| {
            r.headers
                .get("X-Gateway-Event-Id")
                .unwrap()
                .to_str()
                .unwrap()
                .to_string()
        })
        .collect();
    // Not due yet: nothing re-sent immediately.
    let rep = d.run_once(now()).await.unwrap();
    assert_eq!(rep.retried, 0);
    // Due later: same event ids are retried.
    let rep = d
        .run_once(now() + chrono::Duration::minutes(5))
        .await
        .unwrap();
    assert!(rep.retried > 0);
    let all: Vec<_> = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| {
            r.headers
                .get("X-Gateway-Event-Id")
                .unwrap()
                .to_str()
                .unwrap()
                .to_string()
        })
        .collect();
    assert!(
        all[first.len()..].iter().all(|id| first.contains(id)),
        "retries reuse eventId"
    );
    let rep = d
        .run_once(now() + chrono::Duration::hours(25))
        .await
        .unwrap();
    assert!(rep.dead > 0);
    assert!(w
        .store
        .all_deliveries()
        .await
        .iter()
        .all(|x| x.status == DeliveryStatus::Dead));
}

#[tokio::test]
async fn demo_scenarios_cover_the_test_data_contract() {
    let w = world_with(true).await;
    let (_, b) = call(&w.app, Some(C3), "/v1/accounts").await;
    let accounts = b["items"].as_array().unwrap().clone();
    assert_eq!(accounts.len(), 3);
    assert!(accounts.iter().all(|a| a["simulated"] == true));
    for scenario in ["demo-operating", "demo-collections"] {
        for step in [1, 2] {
            w.poller
                .handle(
                    json!({"action": "mock_replay", "step": step, "scenario": scenario}),
                    now(),
                    "t",
                )
                .await
                .unwrap();
        }
    }
    let q = "fromDate=2026-10-30&toDate=2026-11-29";
    // The duplicate-looking pair is two distinct transactions.
    let (_, b) = call(
        &w.app,
        Some(C3),
        &format!("/v1/transactions?reference=CC-ORDER-1234&{q}"),
    )
    .await;
    assert_eq!(b["items"].as_array().unwrap().len(), 2, "{b}");
    assert_ne!(b["items"][0]["id"], b["items"][1]["id"]);
    // Same day, same amount, different payers.
    let (_, b) = call(
        &w.app,
        Some(C3),
        &format!("/v1/transactions?reference=CC-ORDER-200&match=contains&amountCents=20000&{q}"),
    )
    .await;
    assert_eq!(b["items"].as_array().unwrap().len(), 2, "{b}");
    // The reversal is matched to its original credit with high confidence.
    let (_, b) = call(
        &w.app,
        Some(C3),
        &format!("/v1/transactions?reference=CC-ORDER-5150&match=contains&{q}"),
    )
    .await;
    let items = b["items"].as_array().unwrap();
    assert_eq!(items.len(), 2, "{b}");
    let original = items.iter().find(|t| t["creditDebit"] == "CREDIT").unwrap();
    let (_, ev) = call(&w.app, Some(C3), "/v1/events?limit=500").await;
    let rev = ev["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "transaction.reversed_suspected")
        .expect("a reversed_suspected event");
    assert_eq!(rev["originalTransactionId"], original["id"], "{rev}");
    assert_eq!(rev["confidence"], "high", "{rev}");
    // The late item for yesterday is flagged.
    let late = ev["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "transaction.created" && e.to_string().contains("CC-ORDER-7788"))
        .unwrap();
    assert_eq!(late["lateArrival"], true, "{late}");
    // Every day of the demo history reconciles.
    for d in 1..=29 {
        let date = (now().date_naive() - chrono::Duration::days(d)).format("%Y-%m-%d");
        let (_, r) = call(
            &w.app,
            Some(C3),
            &format!("/v1/reconciliation/daily?date={date}"),
        )
        .await;
        for a in r["accounts"].as_array().unwrap() {
            if a["accountId"] == w.mock_account.as_str() || a["entryCount"] == 0 {
                continue; // the basic scenario was not replayed here; empty days can't verify
            }
            assert_eq!(a["status"], "ties", "{date}: {a}");
        }
    }
}
