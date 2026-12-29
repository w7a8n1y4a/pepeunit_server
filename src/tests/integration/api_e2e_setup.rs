use std::{
    env,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Result;
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, Method, StatusCode, header},
    routing::{delete, get, post},
};
use tokio::{net::TcpListener, process::Command, time::timeout};

use crate::frameworks::settings::ApiE2eEnvironment;
use crate::interface_adapters::inbound::http::rate_limit::MODE_HEADER;
use crate::tests::api_e2e::client::Api;

async fn api_e2e_requires_pre_run_cleanup_when_post_run_cleanup_is_disabled() -> Result<()> {
    for (first_response, last_response) in [
        (StatusCode::NO_CONTENT, StatusCode::NO_CONTENT),
        (StatusCode::GATEWAY_TIMEOUT, StatusCode::NO_CONTENT),
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::INTERNAL_SERVER_ERROR,
        ),
    ] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let router = Router::new()
            .route(
                "/maintenance/test-data",
                delete(
                    move |State(seen): State<Arc<Mutex<Vec<Method>>>>, headers: HeaderMap| async move {
                        if headers.get("x-auth-token").is_none_or(|token| token != "test-owner") {
                            return StatusCode::FORBIDDEN;
                        }
                        let mut seen = seen.lock().unwrap();
                        seen.push(Method::DELETE);
                        if seen.len() == 1 { first_response } else { last_response }
                    },
                ),
            )
            .route(
                "/instance",
                get(|State(seen): State<Arc<Mutex<Vec<Method>>>>, headers: HeaderMap| async move {
                    if headers.get("x-auth-token").is_none_or(|token| token != "test-owner") {
                        return StatusCode::FORBIDDEN;
                    }
                    seen.lock().unwrap().push(Method::GET);
                    StatusCode::SERVICE_UNAVAILABLE
                }),
            )
            .with_state(seen.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, router).await });
        let result = timeout(
            Duration::from_secs(10),
            Command::new(env::current_exe()?)
                .args([
                    "test-api-e2e-run",
                    "--case",
                    "instance_portrait_openapi_and_error_catalog",
                ])
                .env(ApiE2eEnvironment::BASE_URL, format!("http://{address}"))
                .env(ApiE2eEnvironment::OWNER_TOKEN, "test-owner")
                .env(ApiE2eEnvironment::BACKEND_TOKEN, "test-backend")
                .env(ApiE2eEnvironment::CLEAR_DATA, "false")
                .kill_on_drop(true)
                .output(),
        )
        .await;
        server.abort();
        let output = result??;
        assert!(!output.status.success());
        let error = String::from_utf8(output.stderr)?;
        if last_response == StatusCode::NO_CONTENT {
            let mut expected = vec![Method::DELETE];
            if first_response == StatusCode::GATEWAY_TIMEOUT {
                expected.push(Method::DELETE);
            }
            expected.push(Method::GET);
            assert_eq!(*seen.lock().unwrap(), expected);
            assert!(error.contains("GET /instance returned 503"), "{error}");
        } else {
            assert_eq!(seen.lock().unwrap().as_slice(), [Method::DELETE]);
            assert!(
                error.contains("DELETE /maintenance/test-data returned 500"),
                "{error}"
            );
        }
    }
    Ok(())
}

async fn api_e2e_replays_multipart_after_a_rate_limit() -> Result<()> {
    type UploadAttempts = Arc<Mutex<Vec<(HeaderMap, Bytes)>>>;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let path = "/data-pipes/fixture/samples/csv";
    let router = Router::new()
        .route(
            path,
            post(
                |State(seen): State<UploadAttempts>, headers: HeaderMap, body: Bytes| async move {
                    use axum::response::IntoResponse;

                    let mut seen = seen.lock().unwrap();
                    seen.push((headers, body));
                    if seen.len() == 1 {
                        (
                            StatusCode::TOO_MANY_REQUESTS,
                            [
                                (MODE_HEADER, "enforce"),
                                (header::RETRY_AFTER.as_str(), "1"),
                            ],
                        )
                            .into_response()
                    } else {
                        StatusCode::NO_CONTENT.into_response()
                    }
                },
            ),
        )
        .with_state(seen.clone());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let api = Api::new(format!("http://{}", listener.local_addr()?))?;
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let upload = api
        .upload(
            Method::POST,
            path,
            Some("test-unit"),
            "data",
            "samples.csv",
            b"sample".to_vec(),
        )
        .await?;
    let result = Api::expect(upload, StatusCode::NO_CONTENT).await;
    server.abort();
    result?;
    let attempts = seen.lock().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0], attempts[1]);
    assert_eq!(attempts[0].0["x-auth-token"], "test-unit");
    assert!(
        attempts[0].0[header::CONTENT_TYPE]
            .as_bytes()
            .starts_with(b"multipart/form-data; boundary=")
    );
    assert!(
        attempts[0]
            .1
            .windows(b"\r\n\r\nsample\r\n".len())
            .any(|bytes| bytes == b"\r\n\r\nsample\r\n")
    );
    Ok(())
}

async fn api_e2e_handles_nginx_limits_without_hiding_http_errors() -> Result<()> {
    use axum::response::IntoResponse;

    let seen = Arc::new(Mutex::new(Vec::new()));
    let attempts = seen.clone();
    let router = Router::new().fallback(move |method: Method, body: Bytes| {
        let attempts = attempts.clone();
        async move {
            let mut attempts = attempts.lock().unwrap();
            attempts.push(body);
            if attempts.len() == 2 {
                match method {
                    Method::DELETE => return StatusCode::NO_CONTENT.into_response(),
                    Method::POST => return StatusCode::NOT_FOUND.into_response(),
                    _ => {}
                }
            }
            let content_type = if method == Method::PUT {
                "application/json"
            } else {
                "text/html"
            };
            (
                StatusCode::TOO_MANY_REQUESTS,
                [
                    (header::SERVER, "nginx"),
                    (header::CONTENT_TYPE, content_type),
                ],
            )
                .into_response()
        }
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let api = Api::new(format!("http://{}", listener.local_addr()?))?;
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    for (method, path, expected, attempts, success) in [
        (
            Method::DELETE,
            "/units/test",
            StatusCode::NO_CONTENT,
            2,
            true,
        ),
        (Method::POST, "/permissions", StatusCode::NOT_FOUND, 2, true),
        (
            Method::GET,
            "/expected",
            StatusCode::TOO_MANY_REQUESTS,
            1,
            true,
        ),
        (Method::PUT, "/json", StatusCode::OK, 1, false),
        (Method::GET, "/persistent", StatusCode::OK, 4, false),
    ] {
        seen.lock().unwrap().clear();
        let request = api.request(method, path, None).body("test");
        let result = Api::paced(Api::expect(request, expected)).await;
        if success {
            result?;
        } else {
            assert!(result.unwrap_err().to_string().contains("429"));
        }
        let bodies = seen.lock().unwrap();
        assert_eq!(bodies.len(), attempts, "{path}");
        assert!(bodies.iter().all(|body| body == "test"));
    }
    server.abort();
    Ok(())
}

cases! {
    async api_e2e_requires_pre_run_cleanup_when_post_run_cleanup_is_disabled,
    async api_e2e_replays_multipart_after_a_rate_limit,
    async api_e2e_handles_nginx_limits_without_hiding_http_errors,
}
