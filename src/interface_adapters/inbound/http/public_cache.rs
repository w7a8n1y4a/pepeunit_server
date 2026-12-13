use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use axum::{
    Router,
    body::{Bytes, to_bytes},
    extract::{MatchedPath, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use http_body::Body as _;
use moka::sync::Cache;

use super::{API_V1_PATH, AUTH_TOKEN_HEADER, request_token};

struct PublicReads {
    responses: Cache<(u64, String), CachedResponse>,
    generation: AtomicU64,
}

#[derive(Clone)]
struct CachedResponse {
    headers: HeaderMap,
    body: Bytes,
}

pub fn layer(router: Router) -> Router {
    router.layer(middleware::from_fn_with_state(
        Arc::new(PublicReads {
            responses: Cache::builder()
                .max_capacity(16 * 1024 * 1024)
                .weigher(|key: &(u64, String), response: &CachedResponse| {
                    (response.body.len() + key.1.len() + 512) as u32
                })
                .time_to_live(Duration::from_secs(5))
                .build(),
            generation: AtomicU64::new(0),
        }),
        PublicReads::run,
    ))
}

impl PublicReads {
    const MAX_RESPONSE: usize = 2 * 1024 * 1024;
    const MAX_KEY: usize = 2048;

    async fn run(State(cache): State<Arc<Self>>, request: Request, next: Next) -> Response {
        let route = request
            .extensions()
            .get::<MatchedPath>()
            .map(MatchedPath::as_str);
        let path = route.and_then(|path| path.strip_prefix(API_V1_PATH));
        let method = request.method();
        if matches!(
            *method,
            Method::POST | Method::PUT | Method::PATCH | Method::DELETE
        ) {
            let invalidate = matches!(
                path,
                Some(
                    "/peers"
                        | "/peers/{uuid}"
                        | "/repos"
                        | "/repos/{uuid}"
                        | "/units"
                        | "/units/{uuid}"
                        | "/unit-io/{uuid}"
                        | "/unit-io/{uuid}/state"
                        | "/data-pipes/{uuid}/config"
                        | "/instance/settings"
                        | "/maintenance/test-users/{uuid}"
                        | "/maintenance/test-data"
                )
            );
            let response = next.run(request).await;
            if invalidate && (response.status().is_success() || response.status().is_server_error())
            {
                cache.generation.fetch_add(1, Ordering::AcqRel);
                cache.responses.invalidate_all();
            }
            return response;
        }
        let public = matches!(path, Some("" | "/error-codes" | "/icons/{uuid}"));
        let optional = matches!(
            path,
            Some(
                "/instance"
                    | "/peers"
                    | "/peers/addresses"
                    | "/peers/repositories"
                    | "/repos"
                    | "/repos/{uuid}"
                    | "/units"
                    | "/units/{uuid}"
                    | "/unit-io"
                    | "/unit-io/{uuid}"
                    | "/unit-io/{uuid}/schema"
                    | "/unit-io/{uuid}/resources"
                    | "/data-pipes/{uuid}/options"
            )
        );
        if *method != Method::GET {
            return next.run(request).await;
        }
        let headers = request.headers();
        let guest = matches!(request_token(headers), Ok(None | Some("")))
            && !headers.contains_key(header::AUTHORIZATION)
            && !headers.contains_key(header::COOKIE);
        if !(public || optional) {
            let protect = path.is_some() && !guest;
            let mut response = next.run(request).await;
            if protect {
                response
                    .headers_mut()
                    .entry(header::CACHE_CONTROL)
                    .or_insert(HeaderValue::from_static("private, no-store"));
            }
            return response;
        }
        let uri = request.uri();
        let resource = if public {
            uri.path()
        } else {
            uri.path_and_query()
                .map_or(uri.path(), |value| value.as_str())
        };
        let key = ((public || guest)
            && resource.len() <= Self::MAX_KEY
            && !headers.contains_key(header::RANGE))
        .then(|| {
            (
                cache.generation.load(Ordering::Acquire),
                resource.to_owned(),
            )
        });
        if let Some(cached) = key.as_ref().and_then(|key| cache.responses.get(key)) {
            return cached.into_response();
        }
        let mut response = next.run(request).await;
        if optional {
            response
                .headers_mut()
                .append(header::VARY, HeaderValue::from_static(AUTH_TOKEN_HEADER));
            response.headers_mut().append(
                header::VARY,
                HeaderValue::from_static("authorization, cookie"),
            );
            response.headers_mut().insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static("private, no-store"),
            );
        }
        let Some(key) = key else {
            return response;
        };
        if response.status() != StatusCode::OK
            || response.headers().contains_key(header::SET_COOKIE)
            || !response
                .body()
                .size_hint()
                .exact()
                .is_some_and(|size| size <= Self::MAX_RESPONSE as u64)
        {
            return response;
        }
        let (parts, body) = response.into_parts();
        let Ok(body) = to_bytes(body, Self::MAX_RESPONSE).await else {
            return StatusCode::INTERNAL_SERVER_ERROR.into_response();
        };
        let mut headers = parts.headers;
        headers
            .entry(header::CACHE_CONTROL)
            .or_insert(HeaderValue::from_static("public, max-age=5"));
        let cached = CachedResponse { headers, body };
        if key.0 == cache.generation.load(Ordering::Acquire) {
            cache.responses.insert(key, cached.clone());
        }
        cached.into_response()
    }
}

impl IntoResponse for CachedResponse {
    fn into_response(self) -> Response {
        let mut response = self.body.into_response();
        *response.headers_mut() = self.headers;
        response
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use axum::{body::Body, http::Request, routing::get};
    use tower::ServiceExt;

    use super::*;

    #[tokio::test]
    async fn caches_guest_pages_separately_from_authenticated_responses() -> anyhow::Result<()> {
        let reads = Arc::new(AtomicUsize::new(0));
        let app = layer(
            Router::new().route(
                "/api/v1/units",
                get({
                    let reads = reads.clone();
                    move |headers: HeaderMap| async move {
                        let sequence = reads.fetch_add(1, Ordering::Relaxed);
                        let visibility = if request_token(&headers)
                            .ok()
                            .flatten()
                            .is_none_or(str::is_empty)
                        {
                            "public"
                        } else {
                            "authenticated"
                        };
                        format!("{visibility}:{sequence}")
                    }
                })
                .post(|| async { StatusCode::CREATED }),
            ),
        );
        let call = |method: Method, uri, token: Option<&str>| {
            let mut request = Request::builder().method(method).uri(uri);
            if let Some(token) = token {
                request = request.header(AUTH_TOKEN_HEADER, token);
            }
            app.clone().oneshot(request.body(Body::empty()).unwrap())
        };
        let page = "/api/v1/units?offset=3";
        let guest = call(Method::GET, page, None).await?;
        assert_eq!(guest.headers()[header::CACHE_CONTROL], "private, no-store");
        let original = to_bytes(guest.into_body(), 100).await?;
        let authenticated = call(Method::GET, page, Some("user-token")).await?;
        assert_eq!(
            authenticated.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
        assert_eq!(
            to_bytes(authenticated.into_body(), 100).await?,
            "authenticated:1"
        );
        let repeat = call(Method::GET, page, Some("")).await?;
        assert_eq!(to_bytes(repeat.into_body(), 100).await?, original);
        let different = call(Method::GET, "/api/v1/units?offset=4", None).await?;
        assert_eq!(to_bytes(different.into_body(), 100).await?, "public:2");
        assert_eq!(
            call(Method::POST, "/api/v1/units", Some("user-token"))
                .await?
                .status(),
            StatusCode::CREATED
        );
        let refreshed = call(Method::GET, page, None).await?;
        assert_eq!(to_bytes(refreshed.into_body(), 100).await?, "public:3");
        Ok(())
    }
}
