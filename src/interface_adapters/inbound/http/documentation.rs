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

pub struct ApiDocumentation {
    schema: Bytes,
    swagger: Bytes,
    redoc: Bytes,
}

impl ApiDocumentation {
    const BUILD_PREFIX: &str = "/pepeunit/api/v1";
    const OPERATION_PREFIX: &str = "_pepeunit_api_v1";
    const SCHEMA: &str = include_str!("openapi-v1.json");
    const BOT_SCHEMA: &str = include_str!("openapi-telegram.json");
    const SWAGGER: &str = include_str!("docs/swagger.html");
    const REDOC: &str = include_str!("docs/redoc.html");
    const OAUTH_REDIRECT: &str = include_str!("docs/oauth2-redirect.html");
    const OPENAPI_PLACEHOLDER: &str = "__PEPEUNIT_OPENAPI__";

    pub fn router(prefix: &str, app: &str, telegram: bool) -> Result<Router> {
        let url = format!("{prefix}/openapi.json");
        let docs = Arc::new(Self {
            schema: Self::schema(prefix, telegram)?,
            swagger: Self::SWAGGER
                .replace(Self::OPENAPI_PLACEHOLDER, &url)
                .into(),
            redoc: Self::REDOC.replace(Self::OPENAPI_PLACEHOLDER, &url).into(),
        });
        Ok(Router::new()
            .route(&url, get(Self::openapi))
            .route(&format!("{app}/docs"), get(Self::swagger))
            .route("/redoc", get(Self::redoc))
            .route("/docs/oauth2-redirect", get(Self::oauth_redirect))
            .with_state(docs))
    }

    fn schema(prefix: &str, telegram: bool) -> Result<Bytes> {
        let mut schema: Value =
            serde_json::from_str(Self::SCHEMA).context("Read embedded OpenAPI schema")?;
        if telegram {
            let mut telegram: Map<String, Value> = serde_json::from_str(Self::BOT_SCHEMA)
                .context("Read embedded Telegram OpenAPI schema")?;
            Self::merge_schema(&mut schema["paths"], telegram.remove("paths"))?;
            Self::merge_schema(
                &mut schema["components"]["schemas"],
                telegram.remove("schemas"),
            )?;
        }
        schema["info"]["version"] = env!("CARGO_PKG_VERSION").into();
        if prefix != Self::BUILD_PREFIX {
            let paths = schema["paths"]
                .as_object_mut()
                .context("OpenAPI has no paths")?;
            let operation_prefix: String = prefix
                .chars()
                .map(|character| {
                    if character.is_alphanumeric() {
                        character
                    } else {
                        '_'
                    }
                })
                .collect();
            let renamed = std::mem::take(paths)
                .into_iter()
                .map(|(path, mut entry)| {
                    let suffix = path
                        .strip_prefix(Self::BUILD_PREFIX)
                        .context("Invalid embedded OpenAPI path")?;
                    if let Some(operations) = entry.as_object_mut() {
                        for operation in operations.values_mut() {
                            if let Some(id) = operation["operationId"].as_str() {
                                operation["operationId"] = id
                                    .replacen(Self::OPERATION_PREFIX, &operation_prefix, 1)
                                    .into();
                            }
                        }
                    }
                    Ok((format!("{prefix}{suffix}"), entry))
                })
                .collect::<Result<Map<_, _>>>()?;
            *paths = renamed;
        }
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
            [(header::CONTENT_TYPE, "application/json")],
            docs.schema.clone(),
        )
            .into_response()
    }

    async fn swagger(State(docs): State<Arc<Self>>) -> Html<Bytes> {
        Html(docs.swagger.clone())
    }

    async fn redoc(State(docs): State<Arc<Self>>) -> Html<Bytes> {
        Html(docs.redoc.clone())
    }

    async fn oauth_redirect() -> Html<&'static str> {
        Html(Self::OAUTH_REDIRECT)
    }
}
