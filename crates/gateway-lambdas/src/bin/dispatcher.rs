//! Webhook dispatcher Lambda (scheduled every minute).

use std::sync::Arc;

use gateway_lambdas::aws::{AwsSecrets, SnsAlerter};
use gateway_lambdas::config::Config;
use gateway_lambdas::dispatcher::{Dispatcher, HttpSender};
use gateway_store::dynamo::{DynamoStore, Tables};
use lambda_runtime::{service_fn, Error, LambdaEvent};
use serde_json::Value;

#[tokio::main]
async fn main() -> Result<(), Error> {
    gateway_lambdas::init_tracing();
    let cfg = Config::from_env();
    let aws = aws_config::load_from_env().await;
    let d = Arc::new(Dispatcher {
        store: Arc::new(DynamoStore::new(
            aws_sdk_dynamodb::Client::new(&aws),
            Tables::from_env()?,
        )),
        secrets: Arc::new(AwsSecrets::new(aws_sdk_secretsmanager::Client::new(&aws))),
        sender: Arc::new(HttpSender::new()),
        alerter: Arc::new(SnsAlerter {
            c: aws_sdk_sns::Client::new(&aws),
            topic: cfg.alert_topic_arn.clone(),
        }),
        global_mode: cfg.webhook_delivery,
    });
    lambda_runtime::run(service_fn(move |_ev: LambdaEvent<Value>| {
        let d = d.clone();
        async move {
            let rep = d.run_once(chrono::Utc::now()).await?;
            tracing::info!(report = %serde_json::to_string(&rep).unwrap_or_default(), "dispatch done");
            Ok::<Value, Error>(serde_json::to_value(rep)?)
        }
    }))
    .await
}
