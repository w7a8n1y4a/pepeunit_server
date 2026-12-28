use anyhow::{Context, Result};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::header,
    response::{Html, IntoResponse},
    routing::get,
};
use serde_json::Value;

use super::API_V1_PATH;

pub struct ApiDocumentation;

impl ApiDocumentation {
    pub const SWAGGER_PATH: &str = "/docs";
    const SCHEMA: &str = include_str!("openapi-v1.json");
    const SWAGGER: &str = include_str!("docs/swagger.html");
    const CACHE: &str = "public, max-age=60";

    pub fn router() -> Result<Router> {
        let url = format!("{API_V1_PATH}/openapi.json");
        let mut schema: Value =
            serde_json::from_str(Self::SCHEMA).context("Read embedded OpenAPI schema")?;
        schema["info"]["version"] = env!("CARGO_PKG_VERSION").into();
        let data = Bytes::from(serde_json::to_vec(&schema)?);
        let html = Bytes::from(Self::SWAGGER.replace("__PEPEUNIT_OPENAPI__", &url));
        Ok(Router::new()
            .route(&url, get(Self::openapi).with_state(data))
            .route(Self::SWAGGER_PATH, get(Self::swagger).with_state(html)))
    }

    async fn openapi(State(schema): State<Bytes>) -> impl IntoResponse {
        (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, Self::CACHE),
            ],
            schema,
        )
    }

    async fn swagger(State(html): State<Bytes>) -> impl IntoResponse {
        ([(header::CACHE_CONTROL, Self::CACHE)], Html(html))
    }
}
