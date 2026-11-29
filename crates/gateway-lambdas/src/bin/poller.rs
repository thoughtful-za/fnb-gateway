//! Poller Lambda: scheduled poll of every account, plus operator actions (see `admin`).

use std::sync::Arc;

use gateway_lambdas::admin::Poller;
use gateway_lambdas::aws::AwsFnbFactory;
use gateway_lambdas::config::Config;
use gateway_store::dynamo::{DynamoStore, Tables};
use lambda_runtime::{service_fn, Error, LambdaEvent};
use serde_json::Value;

#[tokio::main]
async fn main() -> Result<(), Error> {
    gateway_lambdas::init_tracing();
    let cfg = Config::from_env();
    let aws = aws_config::load_from_env().await;
    let store = Arc::new(DynamoStore::new(
        aws_sdk_dynamodb::Client::new(&aws),
        Tables::from_env()?,
    ));
    let fnb = Arc::new(AwsFnbFactory::new(
        cfg.clone(),
        aws_sdk_secretsmanager::Client::new(&aws),
    ));
    let poller = Arc::new(Poller { store, cfg, fnb });
    lambda_runtime::run(service_fn(move |ev: LambdaEvent<Value>| {
        let p = poller.clone();
        async move {
            let owner = ev.context.request_id.clone();
            let out = p.handle(ev.payload, chrono::Utc::now(), &owner).await?;
            tracing::info!(result = %out, "poller done");
            Ok::<Value, Error>(out)
        }
    }))
    .await
}
