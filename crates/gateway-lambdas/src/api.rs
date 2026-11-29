//! Consumer API v1 (see docs/API.md).
//!
//! Authentication is API Gateway IAM (SigV4). The caller's IAM ARN arrives in the request
//! context, never from a header, and is mapped to a consumer record that lists the accounts the
//! consumer may see. Anything outside that scope is 404, so ids are not enumerable.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Duration, NaiveDate, Utc};
use gateway_core::recon::daily_report;
use gateway_core::search::{match_reference, MatchMode};
use gateway_core::sync::{summary, SyncState};
use gateway_core::time::{fmt_date, jhb_today, parse_date, rfc3339};
use gateway_core::txn::{CreditDebit, StoredTxn};
use gateway_store::{list_all, Consumer, DateField, PageKey, Store};
use serde_json::{json, Value};
use tokio::sync::RwLock;

/// The authenticated caller, inserted by the Lambda adapter (or by tests). Never from headers.
#[derive(Clone, Debug)]
pub struct CallerArn(pub String);

#[derive(Clone, Debug)]
pub struct RequestId(pub String);

pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;
type ConsumerCache = Arc<RwLock<(Option<DateTime<Utc>>, Vec<Consumer>)>>;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn Store>,
    pub stage: String,
    pub version: String,
    pub clock: Clock,
    consumers: ConsumerCache,
}

impl AppState {
    pub fn new(store: Arc<dyn Store>, stage: &str, version: &str, clock: Clock) -> Self {
        Self {
            store,
            stage: stage.into(),
            version: version.into(),
            clock,
            consumers: Arc::new(RwLock::new((None, Vec::new()))),
        }
    }

    async fn consumers(&self) -> anyhow::Result<Vec<Consumer>> {
        let now = Utc::now();
        {
            let g = self.consumers.read().await;
            if let Some(t) = g.0 {
                if now - t < Duration::seconds(30) {
                    return Ok(g.1.clone());
                }
            }
        }
        let list = self.store.list_consumers().await?;
        *self.consumers.write().await = (Some(now), list.clone());
        Ok(list)
    }
}

/// `arn:aws:sts::<acct>:assumed-role/<Role>/<session>` matches `arn:aws:iam::<acct>:role[/path]/<Role>`.
pub fn principal_matches(configured: &str, caller: &str) -> bool {
    if configured == caller {
        return true;
    }
    let Some(rest) = caller.strip_prefix("arn:aws:sts::") else {
        return false;
    };
    let Some((acct, tail)) = rest.split_once(":assumed-role/") else {
        return false;
    };
    let Some((role, _session)) = tail.split_once('/') else {
        return false;
    };
    let Some(crest) = configured.strip_prefix("arn:aws:iam::") else {
        return false;
    };
    let Some((cacct, ctail)) = crest.split_once(":role/") else {
        return false;
    };
    cacct == acct && ctail.rsplit('/').next() == Some(role)
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }
    fn bad(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }
    fn not_found() -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", "Not found")
    }
}

impl From<anyhow::Error> for ApiError {
    fn from(e: anyhow::Error) -> Self {
        tracing::error!(error = %e, "internal error");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "Internal error",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({"error": {"code": self.code, "message": self.message}});
        (self.status, Json(body)).into_response()
    }
}

type ApiResult = Result<Json<Value>, ApiError>;
type Q = Query<HashMap<String, String>>;

async fn auth(State(st): State<AppState>, mut req: Request, next: Next) -> Response {
    let rid = req
        .extensions()
        .get::<RequestId>()
        .cloned()
        .unwrap_or_else(|| RequestId(uuid::Uuid::new_v4().to_string()));
    let caller = req.extensions().get::<CallerArn>().cloned();
    let path = req.uri().path().to_string();
    let mut resp = if path == "/v1/health" && caller.is_some() {
        next.run(req).await
    } else {
        match caller {
            None => ApiError::new(
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "SigV4 authentication required",
            )
            .into_response(),
            Some(CallerArn(arn)) => match st.consumers().await {
                Err(e) => ApiError::from(e).into_response(),
                Ok(list) => match list
                    .into_iter()
                    .find(|c| c.principals.iter().any(|p| principal_matches(p, &arn)))
                {
                    None => {
                        tracing::warn!(caller = %arn, "caller is not a configured consumer");
                        ApiError::new(
                            StatusCode::FORBIDDEN,
                            "forbidden",
                            "Caller is not a configured consumer",
                        )
                        .into_response()
                    }
                    Some(c) => {
                        req.extensions_mut().insert(c);
                        next.run(req).await
                    }
                },
            },
        }
    };
    if let Ok(v) = rid.0.parse() {
        resp.headers_mut().insert("x-request-id", v);
    }
    resp
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/health", get(health))
        .route("/v1/accounts", get(accounts))
        .route(
            "/v1/accounts/{account_id}/transactions",
            get(list_transactions),
        )
        .route("/v1/transactions", get(search_transactions))
        .route("/v1/transactions/{id}", get(get_transaction))
        .route("/v1/sync-status", get(sync_status))
        .route("/v1/events", get(events))
        .route("/v1/reconciliation/daily", get(recon_daily))
        .fallback(|| async { ApiError::not_found() })
        .layer(middleware::from_fn_with_state(state.clone(), auth))
        .with_state(state)
}

// ---------- helpers ----------

fn date_param(q: &HashMap<String, String>, k: &str) -> Result<Option<NaiveDate>, ApiError> {
    match q.get(k) {
        None => Ok(None),
        Some(v) if v.len() == 10 => parse_date(v)
            .map(Some)
            .ok_or_else(|| ApiError::bad(format!("{k} must be YYYY-MM-DD"))),
        Some(_) => Err(ApiError::bad(format!("{k} must be YYYY-MM-DD"))),
    }
}

fn limit_param(q: &HashMap<String, String>) -> Result<usize, ApiError> {
    match q.get("limit") {
        None => Ok(100),
        Some(v) => match v.parse::<usize>() {
            Ok(n) if (1..=500).contains(&n) => Ok(n),
            _ => Err(ApiError::bad("limit must be 1..500")),
        },
    }
}

fn cd_param(q: &HashMap<String, String>) -> Result<Option<CreditDebit>, ApiError> {
    match q.get("creditDebit") {
        None => Ok(None),
        Some(v) => CreditDebit::parse(v)
            .map(Some)
            .ok_or_else(|| ApiError::bad("creditDebit must be CREDIT or DEBIT")),
    }
}

fn enc_cursor(v: &Value) -> String {
    URL_SAFE_NO_PAD.encode(serde_json::to_vec(v).unwrap_or_default())
}

fn dec_cursor(s: &str) -> Result<Value, ApiError> {
    URL_SAFE_NO_PAD
        .decode(s)
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .ok_or_else(|| ApiError::bad("invalid cursor"))
}

async fn sync_states(st: &AppState, ids: &[String]) -> anyhow::Result<Vec<SyncState>> {
    let mut v = Vec::new();
    for id in ids {
        v.push(
            st.store
                .get_sync(id)
                .await?
                .unwrap_or_else(|| SyncState::new(id, 0)),
        );
    }
    Ok(v)
}

async fn scoped_accounts(
    st: &AppState,
    c: &Consumer,
) -> anyhow::Result<Vec<gateway_store::Account>> {
    Ok(st
        .store
        .list_accounts()
        .await?
        .into_iter()
        .filter(|a| a.enabled && c.may_see(&a.account_id))
        .collect())
}

fn with_sync(mut body: Value, states: &[SyncState], now: DateTime<Utc>) -> Value {
    let s = summary(states, now);
    body["coveredThrough"] = s["coveredThrough"].clone();
    body["sync"] = s;
    body
}

// ---------- handlers ----------

async fn health(State(st): State<AppState>) -> Json<Value> {
    Json(
        json!({"status": "ok", "stage": st.stage, "version": st.version, "time": rfc3339((st.clock)())}),
    )
}

async fn accounts(State(st): State<AppState>, Extension(c): Extension<Consumer>) -> ApiResult {
    let now = (st.clock)();
    let accs = scoped_accounts(&st, &c).await?;
    let mut items = Vec::new();
    for a in accs {
        let s = st
            .store
            .get_sync(&a.account_id)
            .await?
            .unwrap_or_else(|| SyncState::new(&a.account_id, 0));
        items.push(json!({
            "accountId": a.account_id,
            "label": a.label,
            "maskedNumber": a.masked_number,
            "currency": a.currency,
            "simulated": a.simulated,
            "historyStartsAt": s.covered_from.clone().or(a.history_starts_at.clone()),
            "sync": s.to_json(now),
        }));
    }
    Ok(Json(json!({"items": items})))
}

async fn list_transactions(
    State(st): State<AppState>,
    Extension(c): Extension<Consumer>,
    Path(account_id): Path<String>,
    Query(q): Q,
) -> ApiResult {
    let now = (st.clock)();
    if !c.may_see(&account_id)
        || st
            .store
            .get_account(&account_id)
            .await?
            .map(|a| !a.enabled)
            .unwrap_or(true)
    {
        return Err(ApiError::not_found());
    }
    let from = date_param(&q, "fromDate")?.ok_or_else(|| ApiError::bad("fromDate is required"))?;
    let to = date_param(&q, "toDate")?.ok_or_else(|| ApiError::bad("toDate is required"))?;
    if from > to || (to - from).num_days() > 366 {
        return Err(ApiError::bad(
            "fromDate must be <= toDate and the range at most 366 days",
        ));
    }
    let field = match q.get("dateField").map(String::as_str) {
        None | Some("booking") => DateField::Booking,
        Some("value") => DateField::Value,
        Some(_) => return Err(ApiError::bad("dateField must be booking or value")),
    };
    let cd = cd_param(&q)?;
    let limit = limit_param(&q)?;
    let mut after: Option<PageKey> = None;
    if let Some(cur) = q.get("cursor") {
        let v = dec_cursor(cur)?;
        if v["k"] != "list" || v["a"] != account_id.as_str() {
            return Err(ApiError::bad("cursor does not belong to this listing"));
        }
        after = Some((
            v["d"].as_str().unwrap_or_default().to_string(),
            v["s"].as_u64().unwrap_or(0),
        ));
    }
    let (from_s, to_s) = (fmt_date(from), fmt_date(to));
    let mut items: Vec<Value> = Vec::new();
    let mut more = false;
    'outer: loop {
        let (page, page_more) = st
            .store
            .list_range(&account_id, field, &from_s, &to_s, after.clone(), limit)
            .await?;
        let n = page.len();
        for (i, t) in page.iter().enumerate() {
            let d = if field == DateField::Booking {
                t.booking_date.clone()
            } else {
                t.value_date.clone()
            };
            after = Some((d, t.ingest_seq));
            if cd.map(|x| x == t.credit_debit).unwrap_or(true) {
                items.push(t.to_resource(now));
            }
            if items.len() == limit {
                more = i + 1 < n || page_more;
                break 'outer;
            }
        }
        if !page_more || n == 0 {
            break;
        }
    }
    let next = if more {
        after.map(|(d, s)| enc_cursor(&json!({"k": "list", "a": account_id, "d": d, "s": s})))
    } else {
        None
    };
    let states = sync_states(&st, std::slice::from_ref(&account_id)).await?;
    Ok(Json(with_sync(
        json!({"items": items, "nextCursor": next}),
        &states,
        now,
    )))
}

async fn get_transaction(
    State(st): State<AppState>,
    Extension(c): Extension<Consumer>,
    Path(id): Path<String>,
) -> ApiResult {
    if !gateway_core::ids::is_transaction_id(&id) {
        return Err(ApiError::not_found());
    }
    match st.store.get_txn(&id).await? {
        Some(t) if c.may_see(&t.account_id) => Ok(Json(t.to_resource((st.clock)()))),
        _ => Err(ApiError::not_found()),
    }
}

fn order_key(t: &StoredTxn) -> (String, u64, String) {
    (t.booking_date.clone(), t.ingest_seq, t.id.clone())
}

async fn search_transactions(
    State(st): State<AppState>,
    Extension(c): Extension<Consumer>,
    Query(q): Q,
) -> ApiResult {
    let now = (st.clock)();
    let reference = q.get("reference").map(String::as_str).unwrap_or("");
    if reference.trim().is_empty() || reference.len() > 64 {
        return Err(ApiError::bad("reference is required (1..64 characters)"));
    }
    let mode = match q.get("match") {
        None => MatchMode::Exact,
        Some(m) => {
            MatchMode::parse(m).ok_or_else(|| ApiError::bad("match must be exact or contains"))?
        }
    };
    let normalise = match q.get("normalise").map(String::as_str) {
        None | Some("true") => true,
        Some("false") => false,
        Some(_) => return Err(ApiError::bad("normalise must be true or false")),
    };
    let amount = match q.get("amountCents") {
        None => None,
        Some(v) => Some(
            v.parse::<i64>()
                .ok()
                .filter(|x| *x >= 0)
                .ok_or_else(|| ApiError::bad("amountCents must be a non-negative integer"))?,
        ),
    };
    let cd = cd_param(&q)?;
    let today = jhb_today(now);
    let to = date_param(&q, "toDate")?.unwrap_or(today);
    let from = date_param(&q, "fromDate")?.unwrap_or(to - Duration::days(30));
    if from > to || (to - from).num_days() > 93 {
        return Err(ApiError::bad(
            "fromDate must be <= toDate and the range at most 93 days",
        ));
    }
    let limit = limit_param(&q)?;
    let accounts: Vec<String> = match q.get("accountId") {
        Some(a) if c.may_see(a) => vec![a.clone()],
        Some(_) => return Err(ApiError::not_found()),
        None => scoped_accounts(&st, &c)
            .await?
            .into_iter()
            .map(|a| a.account_id)
            .collect(),
    };
    let after: Option<(String, u64, String)> = match q.get("cursor") {
        None => None,
        Some(cur) => {
            let v = dec_cursor(cur)?;
            if v["k"] != "search" {
                return Err(ApiError::bad("cursor does not belong to this search"));
            }
            Some((
                v["d"].as_str().unwrap_or_default().into(),
                v["s"].as_u64().unwrap_or(0),
                v["i"].as_str().unwrap_or_default().into(),
            ))
        }
    };
    let mut hits: Vec<(StoredTxn, &'static str)> = Vec::new();
    for a in &accounts {
        for t in list_all(
            st.store.as_ref(),
            a,
            DateField::Booking,
            &fmt_date(from),
            &fmt_date(to),
        )
        .await?
        {
            if amount.map(|x| x != t.amount_cents).unwrap_or(false)
                || cd.map(|x| x != t.credit_debit).unwrap_or(false)
            {
                continue;
            }
            if let Some(on) = match_reference(&t, reference, mode, normalise) {
                hits.push((t, on));
            }
        }
    }
    hits.sort_by_key(|(t, _)| order_key(t));
    let hits: Vec<_> = hits
        .into_iter()
        .filter(|(t, _)| after.as_ref().map(|a| order_key(t) > *a).unwrap_or(true))
        .collect();
    let more = hits.len() > limit;
    let page: Vec<_> = hits.into_iter().take(limit).collect();
    let next = if more {
        page.last().map(|(t, _)| {
            enc_cursor(&json!({"k": "search", "d": t.booking_date, "s": t.ingest_seq, "i": t.id}))
        })
    } else {
        None
    };
    let items: Vec<Value> = page
        .iter()
        .map(|(t, on)| {
            let mut r = t.to_resource(now);
            r["matchedOn"] = json!(on);
            r
        })
        .collect();
    let states = sync_states(&st, &accounts).await?;
    Ok(Json(with_sync(
        json!({"items": items, "nextCursor": next, "query": {"reference": reference, "match": mode, "normalise": normalise, "amountCents": amount, "fromDate": fmt_date(from), "toDate": fmt_date(to)}}),
        &states,
        now,
    )))
}

async fn sync_status(State(st): State<AppState>, Extension(c): Extension<Consumer>) -> ApiResult {
    let now = (st.clock)();
    let ids: Vec<String> = scoped_accounts(&st, &c)
        .await?
        .into_iter()
        .map(|a| a.account_id)
        .collect();
    let states = sync_states(&st, &ids).await?;
    Ok(Json(summary(&states, now)))
}

async fn events(
    State(st): State<AppState>,
    Extension(c): Extension<Consumer>,
    Query(q): Q,
) -> ApiResult {
    let limit = limit_param(&q)?;
    let mut after: u64 = match q.get("after").map(String::as_str) {
        None | Some("") => 0,
        Some(cur) => {
            let v = dec_cursor(cur)?;
            if v["k"] != "events" {
                return Err(ApiError::bad("invalid events cursor"));
            }
            v["s"].as_u64().unwrap_or(0)
        }
    };
    let mut items = Vec::new();
    let mut has_more = false;
    // Scan forward until the page is full; out-of-scope events still advance the cursor.
    for _ in 0..20 {
        let batch = st.store.events_after(after, 500).await?;
        if batch.is_empty() {
            break;
        }
        for e in &batch {
            if items.len() == limit {
                has_more = true;
                break;
            }
            after = e.seq;
            if c.may_see(&e.account_id) {
                items.push(e.envelope());
            }
        }
        if has_more || batch.len() < 500 {
            break;
        }
    }
    Ok(Json(json!({
        "items": items,
        "nextCursor": enc_cursor(&json!({"k": "events", "s": after})),
        "hasMore": has_more,
    })))
}

async fn recon_daily(
    State(st): State<AppState>,
    Extension(c): Extension<Consumer>,
    Query(q): Q,
) -> ApiResult {
    let date =
        date_param(&q, "date")?.ok_or_else(|| ApiError::bad("date is required (YYYY-MM-DD)"))?;
    let ids: Vec<String> = match q.get("accountId") {
        Some(a) if c.may_see(a) => vec![a.clone()],
        Some(_) => return Err(ApiError::not_found()),
        None => scoped_accounts(&st, &c)
            .await?
            .into_iter()
            .map(|a| a.account_id)
            .collect(),
    };
    let ds = fmt_date(date);
    let mut reports = Vec::new();
    for a in ids {
        let mut day = list_all(st.store.as_ref(), &a, DateField::Booking, &ds, &ds).await?;
        day.sort_by_key(|t| t.ingest_seq);
        let prev_from = fmt_date(date - Duration::days(31));
        let prev_to = fmt_date(date - Duration::days(1));
        let prev = list_all(
            st.store.as_ref(),
            &a,
            DateField::Booking,
            &prev_from,
            &prev_to,
        )
        .await?;
        let prev_close = prev
            .iter()
            .max_by_key(|t| (t.booking_date.clone(), t.ingest_seq))
            .and_then(|t| t.availability.map(|x| x.signed()));
        let refs: Vec<&StoredTxn> = day.iter().collect();
        reports.push(daily_report(&a, &ds, &refs, prev_close));
    }
    Ok(Json(
        json!({"date": ds, "timezone": "Africa/Johannesburg", "accounts": reports}),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn assumed_role_matching() {
        let role = "arn:aws:iam::111122223333:role/c3-rest";
        assert!(principal_matches(
            role,
            "arn:aws:sts::111122223333:assumed-role/c3-rest/fn-session"
        ));
        assert!(principal_matches(
            "arn:aws:iam::111122223333:role/service/c3-rest",
            "arn:aws:sts::111122223333:assumed-role/c3-rest/x"
        ));
        assert!(!principal_matches(
            role,
            "arn:aws:sts::123456789012:assumed-role/c3-rest/x"
        ));
        assert!(!principal_matches(
            role,
            "arn:aws:sts::111122223333:assumed-role/c3-rest2/x"
        ));
        assert!(principal_matches(
            "arn:aws:iam::111122223333:user/u",
            "arn:aws:iam::111122223333:user/u"
        ));
        assert!(!principal_matches(
            "arn:aws:iam::111122223333:user/u",
            "arn:aws:iam::111122223333:user/u2"
        ));
    }
}
