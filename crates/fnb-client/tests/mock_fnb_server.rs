//! Mock HTTP server tests for the FNB error codes and paging (wiremock).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{NaiveDate, Utc};
use fnb_client::token::OAuthConfig;
use fnb_client::{
    ClientAuth, FnbClient, FnbError, RetryPolicy, TokenManager, TokenPersistence, TokenSet,
};
use tokio::sync::Mutex;
use wiremock::matchers::{header, method, path, path_regex, query_param};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

#[derive(Default)]
struct MemTokens(Mutex<Option<TokenSet>>, Mutex<u32>);

#[async_trait]
impl TokenPersistence for MemTokens {
    async fn load(&self) -> Result<Option<TokenSet>, FnbError> {
        Ok(self.0.lock().await.clone())
    }
    async fn save(&self, t: &TokenSet) -> Result<(), FnbError> {
        *self.1.lock().await += 1;
        *self.0.lock().await = Some(t.clone());
        Ok(())
    }
}

fn tokens(access: &str) -> Arc<MemTokens> {
    Arc::new(MemTokens(
        Mutex::new(Some(TokenSet {
            access_token: access.into(),
            refresh_token: Some("refresh-1".into()),
            expires_at: None,
            obtained_at: Utc::now(),
        })),
        Mutex::new(0),
    ))
}

fn fast() -> RetryPolicy {
    RetryPolicy {
        max_204_attempts: 5,
        max_rate_limit_attempts: 3,
        max_server_attempts: 3,
        base_delay: Duration::from_millis(1),
        max_delay: Duration::from_millis(5),
    }
}

fn client(server: &MockServer, store: Arc<MemTokens>) -> FnbClient {
    let http = reqwest::Client::new();
    let tm = TokenManager::new(
        http.clone(),
        OAuthConfig {
            token_url: format!("{}/oauth2/token/v2", server.uri()),
            client_id: "cid".into(),
            client_secret: "csecret".into(),
            auth: ClientAuth::Basic,
            refresh_margin: chrono::Duration::seconds(60),
        },
        store,
    );
    FnbClient::new(http, &server.uri(), Arc::new(tm), fast())
}

fn d(s: &str) -> NaiveDate {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
}

fn report(entries: usize, last: bool, key: Option<&str>) -> serde_json::Value {
    let e: Vec<_> = (0..entries)
        .map(|i| {
            serde_json::json!({
                "entryId": format!("E{i}"),
                "bookingDate": {"Date": "2026-11-27"},
                "valueDate": {"Date": "2026-11-27"},
                "amount": {"amount": "1.00", "currency": "ZAR"},
                "creditDebitIndicator": "CREDIT"
            })
        })
        .collect();
    serde_json::json!({"entry": e, "groupHeader": {"pagination": {"lastPageIndicator": last, "lastItemKey": key}}})
}

const ACC_PATH: &str = "/transaction-history/retrieve/v2/62000000001";

fn hdr(r: &Request, name: &str) -> String {
    r.headers
        .get(name)
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default()
}

#[tokio::test]
async fn pages_through_last_page_with_required_headers() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(ACC_PATH))
        .and(query_param("lastItemKey", "K1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(report(1, true, None)))
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(ACC_PATH))
        .and(query_param("fromDate", "2026-11-20"))
        .and(query_param("toDate", "2026-11-27"))
        .and(header("Authorization", "Bearer tok"))
        .respond_with(ResponseTemplate::new(200).set_body_json(report(2, false, Some("K1"))))
        .with_priority(2)
        .mount(&server)
        .await;
    let c = client(&server, tokens("tok"));
    let all = c
        .fetch_window("62000000001", d("2026-11-20"), d("2026-11-27"))
        .await
        .unwrap();
    assert_eq!(all.len(), 3);
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 2);
    for r in &reqs {
        assert!(uuid::Uuid::parse_str(&hdr(r, "X-Request-ID")).is_ok());
        assert!(uuid::Uuid::parse_str(&hdr(r, "X-Idempotency-ID")).is_ok());
    }
    assert_ne!(
        hdr(&reqs[0], "X-Idempotency-ID"),
        hdr(&reqs[1], "X-Idempotency-ID"),
        "new logical request per page"
    );
}

#[tokio::test]
async fn retries_204_reusing_idempotency_id() {
    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(204))
        .up_to_n_times(2)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(200).set_body_json(report(1, true, None)))
        .with_priority(2)
        .mount(&server)
        .await;
    let c = client(&server, tokens("tok"));
    let r = c
        .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
        .await
        .unwrap();
    assert_eq!(r.entry.len(), 1);
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs.len(), 3);
    let idem: Vec<_> = reqs.iter().map(|r| hdr(r, "X-Idempotency-ID")).collect();
    assert!(
        idem.iter().all(|i| *i == idem[0]),
        "same X-Idempotency-ID on every retry"
    );
    let rids: std::collections::HashSet<_> = reqs.iter().map(|r| hdr(r, "X-Request-ID")).collect();
    assert_eq!(rids.len(), 3, "new X-Request-ID per attempt");
}

#[tokio::test]
async fn gives_up_on_endless_204() {
    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(204))
        .expect(5)
        .mount(&server)
        .await;
    let c = client(&server, tokens("tok"));
    let e = c
        .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
        .await
        .unwrap_err();
    assert_eq!(e, FnbError::StillProcessing);
}

#[tokio::test]
async fn rate_limits_429_and_423() {
    for code in [429u16, 423] {
        let server = MockServer::start().await;
        Mock::given(path_regex("/transaction-history/.*"))
            .respond_with(ResponseTemplate::new(code).insert_header("Retry-After", "0"))
            .expect(3)
            .mount(&server)
            .await;
        let c = client(&server, tokens("tok"));
        let e = c
            .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
            .await
            .unwrap_err();
        assert_eq!(
            e,
            FnbError::RateLimited {
                status: code,
                retry_after_secs: Some(0)
            }
        );
    }
}

#[tokio::test]
async fn recovers_after_429() {
    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(429))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(200).set_body_json(report(0, true, None)))
        .with_priority(2)
        .mount(&server)
        .await;
    let c = client(&server, tokens("tok"));
    assert!(c
        .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
        .await
        .is_ok());
}

#[tokio::test]
async fn server_errors_retry_then_fail() {
    for code in [500u16, 503] {
        let server = MockServer::start().await;
        Mock::given(path_regex("/transaction-history/.*"))
            .respond_with(ResponseTemplate::new(code))
            .expect(3)
            .mount(&server)
            .await;
        let c = client(&server, tokens("tok"));
        let e = c
            .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
            .await
            .unwrap_err();
        assert_eq!(e, FnbError::Server(code));
        assert_eq!(e.class(), "server_error");
    }
}

#[tokio::test]
async fn forbidden_and_client_errors_do_not_retry() {
    for (code, want) in [
        (403u16, FnbError::ConsentRevoked),
        (400, FnbError::Client(400)),
        (404, FnbError::Client(404)),
        (406, FnbError::Client(406)),
    ] {
        let server = MockServer::start().await;
        Mock::given(path_regex("/transaction-history/.*"))
            .respond_with(ResponseTemplate::new(code))
            .expect(1)
            .mount(&server)
            .await;
        let c = client(&server, tokens("tok"));
        let e = c
            .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
            .await
            .unwrap_err();
        assert_eq!(e, want);
    }
}

#[tokio::test]
async fn refreshes_once_on_401_single_flight() {
    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .and(header("Authorization", "Bearer old"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    Mock::given(path_regex("/transaction-history/.*"))
        .and(header("Authorization", "Bearer new"))
        .respond_with(ResponseTemplate::new(200).set_body_json(report(1, true, None)))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token/v2"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(50))
                .set_body_json(serde_json::json!({"access_token": "new", "refresh_token": "refresh-2", "expires_in": 3600})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let store = tokens("old");
    let c = client(&server, store.clone());
    let mut handles = Vec::new();
    for _ in 0..8 {
        let c = c.clone();
        handles.push(tokio::spawn(async move {
            c.fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
                .await
        }));
    }
    for h in handles {
        assert!(h.await.unwrap().is_ok());
    }
    let saved = store.0.lock().await.clone().unwrap();
    assert_eq!(saved.access_token, "new");
    assert_eq!(saved.refresh_token.as_deref(), Some("refresh-2"));
    assert_eq!(*store.1.lock().await, 1, "persisted exactly once");
    let token_req = server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.url.path() == "/oauth2/token/v2")
        .unwrap();
    let body = String::from_utf8(token_req.body.clone()).unwrap();
    assert!(body.contains("grant_type=refresh_token"));
    assert!(hdr(&token_req, "Authorization").starts_with("Basic "));
}

#[tokio::test]
async fn reauth_required_when_refresh_rejected_or_401_persists() {
    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(401))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token/v2"))
        .respond_with(
            ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": "invalid_grant"})),
        )
        .mount(&server)
        .await;
    let c = client(&server, tokens("old"));
    let e = c
        .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
        .await
        .unwrap_err();
    assert_eq!(e.class(), "reauth_required");

    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(401))
        .expect(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/oauth2/token/v2"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"access_token": "new2"})),
        )
        .mount(&server)
        .await;
    let c = client(&server, tokens("old"));
    let e = c
        .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
        .await
        .unwrap_err();
    assert_eq!(e, FnbError::ReauthRequired("401_after_refresh".into()));
}

#[tokio::test]
async fn no_tokens_means_reauth_without_calling_fnb() {
    let server = MockServer::start().await;
    Mock::given(path_regex(".*"))
        .respond_with(ResponseTemplate::new(200))
        .expect(0)
        .mount(&server)
        .await;
    let c = client(&server, Arc::new(MemTokens::default()));
    let e = c
        .fetch_page("62000000001", d("2026-11-20"), d("2026-11-27"), None)
        .await
        .unwrap_err();
    assert_eq!(e, FnbError::ReauthRequired("no_tokens".into()));
}

#[tokio::test]
async fn pagination_without_key_fails_instead_of_looping() {
    let server = MockServer::start().await;
    Mock::given(path_regex("/transaction-history/.*"))
        .respond_with(ResponseTemplate::new(200).set_body_json(report(1, false, None)))
        .mount(&server)
        .await;
    let c = client(&server, tokens("tok"));
    let e = c
        .fetch_window("62000000001", d("2026-11-20"), d("2026-11-27"))
        .await
        .unwrap_err();
    assert_eq!(e.class(), "pagination");
}

#[test]
fn token_debug_is_redacted() {
    let t = TokenSet {
        access_token: "SECRET".into(),
        refresh_token: Some("R".into()),
        expires_at: None,
        obtained_at: Utc::now(),
    };
    let s = format!("{t:?}");
    assert!(!s.contains("SECRET") && !s.contains("\"R\""));
}
