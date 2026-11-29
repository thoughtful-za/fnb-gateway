//! FNB Gateway Lambdas. The logic lives here so it can be tested against the in-memory store;
//! the `bin/` entry points only wire AWS clients and the Lambda runtime.

pub mod admin;
pub mod api;
pub mod aws;
pub mod config;
pub mod dispatcher;
pub mod sources;
pub mod syncer;

pub fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_current_span(false)
        .without_time()
        .try_init();
}
