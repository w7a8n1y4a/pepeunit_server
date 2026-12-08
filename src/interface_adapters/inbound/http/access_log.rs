use std::borrow::Cow;

use axum::{
    Router,
    extract::Request,
    middleware::{self, Next},
    response::Response,
};
use tracing::Level;

use super::metrics;

pub(crate) const TARGET: &str = "pepeunit::http_access";

#[derive(Clone)]
pub(super) struct Failure {
    pub code: u32,
    pub message: Cow<'static, str>,
}

pub(crate) fn instrument(router: Router) -> Router {
    router.layer(middleware::from_fn(log_request))
}

async fn log_request(request: Request, next: Next) -> Response {
    let is_metrics = request.uri().path() == metrics::PATH;
    let enabled = if is_metrics {
        tracing::enabled!(target: TARGET, Level::DEBUG)
    } else {
        tracing::enabled!(target: TARGET, Level::INFO)
    };
    if !enabled {
        return next.run(request).await;
    }
    let method = request.method().clone();
    let uri = request.uri().clone();
    let response = next.run(request).await;
    let path = uri.path();
    let status = response.status().as_u16();
    if is_metrics {
        tracing::debug!(target: TARGET, "{method} {path} {status}");
    } else if let Some(failure) = response.extensions().get::<Failure>() {
        tracing::info!(target: TARGET, error_code = failure.code, "{method} {path} {status} {}", failure.message);
    } else {
        tracing::info!(target: TARGET, "{method} {path} {status}");
    }
    response
}
