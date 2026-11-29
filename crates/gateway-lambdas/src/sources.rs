//! History sources: the sandbox mock feed. The real FNB source is built in [`crate::aws`].

use std::sync::Arc;

use async_trait::async_trait;
use chrono::NaiveDate;
use fnb_client::{FnbError, HistorySource};
use gateway_core::fnb_wire::Entry;
use gateway_core::mock;
use gateway_core::time::parse_date;
use gateway_store::Store;

/// Serves the labelled synthetic scenario for one mock account, paged like FNB.
pub struct MockSource {
    pub store: Arc<dyn Store>,
    pub account_id: String,
}

#[async_trait]
impl HistorySource for MockSource {
    async fn fetch_window(&self, from: NaiveDate, to: NaiveDate) -> Result<Vec<Entry>, FnbError> {
        let st = self
            .store
            .get_mock_state(&self.account_id)
            .await
            .map_err(|_| FnbError::BadResponse("mock state".into()))?;
        let Some(st) = st else { return Ok(Vec::new()) };
        let sc = mock::scenario(&st.scenario)
            .ok_or_else(|| FnbError::NotConfigured("unknown scenario".into()))?;
        let anchor = parse_date(&st.anchor_date)
            .ok_or_else(|| FnbError::NotConfigured("bad anchor".into()))?;
        let mut out = Vec::new();
        let mut key: Option<String> = None;
        loop {
            let r = mock::page(
                &sc,
                anchor,
                st.step,
                from,
                to,
                key.as_deref(),
                st.page_size.max(1),
            );
            out.extend(r.entry);
            let p = r
                .group_header
                .and_then(|g| g.pagination)
                .unwrap_or_default();
            if p.last_page_indicator.unwrap_or(true) {
                return Ok(out);
            }
            key = p.last_item_key;
        }
    }
    fn simulated(&self) -> bool {
        true
    }
}

/// A source that refuses to run, used when an account cannot be polled (for example a mock
/// account outside the sandbox stage, or FNB credentials not yet configured).
pub struct RefusedSource(pub FnbError);

#[async_trait]
impl HistorySource for RefusedSource {
    async fn fetch_window(&self, _: NaiveDate, _: NaiveDate) -> Result<Vec<Entry>, FnbError> {
        Err(self.0.clone())
    }
    fn simulated(&self) -> bool {
        false
    }
}
