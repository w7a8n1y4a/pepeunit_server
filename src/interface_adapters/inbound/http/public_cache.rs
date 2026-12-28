use axum::{
    Router,
    extract::{MatchedPath, Request},
    http::{HeaderValue, Method, header},
    middleware::{self, Next},
    response::Response,
};

use super::{API_V1_PATH, AUTH_TOKEN_HEADER, PRIVATE_NO_STORE};

pub fn layer(router: Router) -> Router {
    router.layer(middleware::from_fn(protect_reads))
}

async fn protect_reads(request: Request, next: Next) -> Response {
    let protect = request.method() == Method::GET
        && request
            .extensions()
            .get::<MatchedPath>()
            .and_then(|route| route.as_str().strip_prefix(API_V1_PATH))
            .is_some_and(|path| !matches!(path, "/openapi.json" | "/metrics"));
    let mut response = next.run(request).await;
    if protect {
        let headers = response.headers_mut();
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(PRIVATE_NO_STORE),
        );
        headers.append(header::VARY, HeaderValue::from_static(AUTH_TOKEN_HEADER));
        headers.append(
            header::VARY,
            HeaderValue::from_static("authorization, cookie"),
        );
    }
    response
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{Body, to_bytes},
        http::{HeaderMap, StatusCode},
        response::IntoResponse,
        routing::get,
    };
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn private_reads_always_reach_the_handler() -> anyhow::Result<()> {
        async fn read(headers: HeaderMap) -> Response {
            match headers.get(AUTH_TOKEN_HEADER) {
                Some(token) => token.as_bytes().to_vec().into_response(),
                None => StatusCode::FORBIDDEN.into_response(),
            }
        }

        let app = layer(
            Router::new()
                .route("/api/v1/instance", get(read))
                .route("/api/v1/error-codes", get(read))
                .route("/api/v1/icons/{uuid}", get(read))
                .route("/api/v1/units", get(read)),
        );
        for path in [
            "/api/v1/instance",
            "/api/v1/error-codes",
            "/api/v1/icons/example",
            "/api/v1/units",
        ] {
            for token in [Some("first"), None, Some("second")] {
                let mut request = axum::http::Request::get(path);
                if let Some(token) = token {
                    request = request.header(AUTH_TOKEN_HEADER, token);
                }
                let response = app.clone().oneshot(request.body(Body::empty())?).await?;
                assert_eq!(
                    response.headers()[header::CACHE_CONTROL],
                    "private, no-store"
                );
                assert!(
                    response
                        .headers()
                        .get_all(header::VARY)
                        .iter()
                        .any(|value| value == AUTH_TOKEN_HEADER)
                );
                if let Some(token) = token {
                    assert_eq!(to_bytes(response.into_body(), 100).await?, token);
                } else {
                    assert_eq!(response.status(), StatusCode::FORBIDDEN);
                }
            }
        }
        Ok(())
    }
}
