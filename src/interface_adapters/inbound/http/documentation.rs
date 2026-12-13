use std::sync::Arc;

use anyhow::{Context, Result};
use axum::{
    Router,
    body::Bytes,
    extract::State,
    http::header,
    response::{Html, IntoResponse, Response},
    routing::get,
};
use serde_json::{Map, Value};

use super::API_V1_PATH;

pub struct ApiDocumentation {
    schema: Bytes,
    swagger: Bytes,
    redoc: Bytes,
}

impl ApiDocumentation {
    pub const SWAGGER_PATH: &str = "/docs";
    const SCHEMA: &str = include_str!("openapi-v1.json");
    const BOT_SCHEMA: &str = include_str!("openapi-telegram.json");
    const SWAGGER: &str = include_str!("docs/swagger.html");
    const REDOC: &str = include_str!("docs/redoc.html");
    const OAUTH_REDIRECT: &str = include_str!("docs/oauth2-redirect.html");
    const OPENAPI_PLACEHOLDER: &str = "__PEPEUNIT_OPENAPI__";

    pub fn router() -> Result<Router> {
        let url = format!("{API_V1_PATH}/openapi.json");
        let docs = Arc::new(Self {
            schema: Self::schema()?,
            swagger: Self::SWAGGER
                .replace(Self::OPENAPI_PLACEHOLDER, &url)
                .into(),
            redoc: Self::REDOC.replace(Self::OPENAPI_PLACEHOLDER, &url).into(),
        });
        Ok(Router::new()
            .route(&url, get(Self::openapi))
            .route(Self::SWAGGER_PATH, get(Self::swagger))
            .route("/redoc", get(Self::redoc))
            .route("/docs/oauth2-redirect", get(Self::oauth_redirect))
            .with_state(docs))
    }

    fn schema() -> Result<Bytes> {
        let mut schema: Value =
            serde_json::from_str(Self::SCHEMA).context("Read embedded OpenAPI schema")?;
        let mut telegram: Map<String, Value> = serde_json::from_str(Self::BOT_SCHEMA)
            .context("Read embedded Telegram OpenAPI schema")?;
        Self::merge_schema(&mut schema["paths"], telegram.remove("paths"))?;
        Self::merge_schema(
            &mut schema["components"]["schemas"],
            telegram.remove("schemas"),
        )?;
        schema["tags"]
            .as_array_mut()
            .context("OpenAPI has no tags")?
            .push(serde_json::json!({"name": "Telegram"}));
        schema["info"]["version"] = env!("CARGO_PKG_VERSION").into();
        Ok(serde_json::to_vec(&schema)?.into())
    }

    fn merge_schema(target: &mut Value, entries: Option<Value>) -> Result<()> {
        let Some(Value::Object(entries)) = entries else {
            anyhow::bail!("Invalid embedded Telegram OpenAPI schema");
        };
        target
            .as_object_mut()
            .context("Invalid embedded OpenAPI schema")?
            .extend(entries);
        Ok(())
    }

    async fn openapi(State(docs): State<Arc<Self>>) -> Response {
        (
            [
                (header::CONTENT_TYPE, "application/json"),
                (header::CACHE_CONTROL, "public, max-age=60"),
            ],
            docs.schema.clone(),
        )
            .into_response()
    }

    async fn swagger(State(docs): State<Arc<Self>>) -> impl IntoResponse {
        (
            [(header::CACHE_CONTROL, "public, max-age=60")],
            Html(docs.swagger.clone()),
        )
    }

    async fn redoc(State(docs): State<Arc<Self>>) -> impl IntoResponse {
        (
            [(header::CACHE_CONTROL, "public, max-age=60")],
            Html(docs.redoc.clone()),
        )
    }

    async fn oauth_redirect() -> impl IntoResponse {
        (
            [(header::CACHE_CONTROL, "public, max-age=60")],
            Html(Self::OAUTH_REDIRECT),
        )
    }
}
