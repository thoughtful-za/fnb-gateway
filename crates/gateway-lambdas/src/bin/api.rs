//! Consumer API Lambda (API Gateway REST, IAM auth, proxy integration).

use std::sync::Arc;

use gateway_lambdas::api::{router, AppState, CallerArn, RequestId};
use gateway_lambdas::config::Config;
use gateway_store::dynamo::{DynamoStore, Tables};
use lambda_http::request::RequestContext;
use lambda_http::{Error, RequestExt};
use tower::ServiceExt;

#[tokio::main]
async fn main() -> Result<(), Error> {
    gateway_lambdas::init_tracing();
    let cfg = Config::from_env();
    let aws = aws_config::load_from_env().await;
    let store = Arc::new(DynamoStore::new(
        aws_sdk_dynamodb::Client::new(&aws),
        Tables::from_env()?,
    ));
    let state = AppState::new(store, &cfg.stage, &cfg.version, Arc::new(chrono::Utc::now));
    let app = router(state);
    lambda_http::run(lambda_http::service_fn(
        move |mut req: lambda_http::Request| {
            let app = app.clone();
            async move {
                // Identity comes only from the API Gateway request context (SigV4-verified).
                if let Some(RequestContext::ApiGatewayV1(ctx)) = req.request_context_ref() {
                    let arn = ctx.identity.user_arn.clone();
                    let rid = ctx.request_id.clone();
                    if let Some(a) = arn {
                        req.extensions_mut().insert(CallerArn(a));
                    }
                    if let Some(r) = rid {
                        req.extensions_mut().insert(RequestId(r));
                    }
                }
                let resp = app
                    .oneshot(req.map(|b| axum::body::Body::from(b.as_ref().to_vec())))
                    .await?;
                let (parts, body) = resp.into_parts();
                let bytes = axum::body::to_bytes(body, 6 * 1024 * 1024).await?;
                Ok::<_, Error>(lambda_http::Response::from_parts(
                    parts,
                    lambda_http::Body::from(bytes.to_vec()),
                ))
            }
        },
    ))
    .await
}
