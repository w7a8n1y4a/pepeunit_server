use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    routing::{delete, get, post},
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::sync::{Arc, atomic::Ordering};
use uuid::Uuid;

use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, session,
};
use crate::entities::federation::links::{Endpoint, LinkStatus};
use crate::interface_adapters::{
    federation_links::ActiveLinks,
    outbound::{postgres::PostgresStore, security::jwt::JwtTokens},
};
use crate::use_cases::{
    federation::links::{Action, LinkFilter},
    identity::ResolveAgent,
};

pub struct FederatedLinksApi {
    pub identity: ResolveAgent<JwtTokens, PostgresStore>,
    pub service: Arc<ActiveLinks>,
    pub instance: Arc<PublishedView>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Prepare {
    Output { output_uuid: Uuid, input: Endpoint },
    Input { input_uuid: Uuid, output: Endpoint },
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Propose {
    payload: String,
    signature: String,
}

impl FederatedLinksApi {
    pub fn router(self, prefix: &str) -> Router {
        let path = format!("{prefix}/federation/links");
        Router::new()
            .route(&path, get(Self::list).post(Self::propose))
            .route(&format!("{path}/prepare"), post(Self::prepare))
            .route(&format!("{path}/{{uuid}}/accept"), post(Self::accept))
            .route(&format!("{path}/{{uuid}}/send"), post(Self::send))
            .route(&format!("{path}/{{uuid}}"), delete(Self::delete))
            .layer(DefaultBodyLimit::max(16 * 1024))
            .with_state(Arc::new(self))
    }

    fn body<T: DeserializeOwned>(headers: &SessionHeaders, raw: &Bytes) -> Result<T, ApiError> {
        let fields = ValidationIssue::body(headers, raw)?.ok_or(ApiError::MalformedBody)?;
        serde_json::from_value(fields).map_err(|_| ApiError::MalformedBody)
    }

    async fn operation(
        &self,
        headers: &SessionHeaders,
        action: Action,
    ) -> Result<Json<Value>, ApiError> {
        let identity = session(&self.identity, headers).await?;
        Ok(Json(
            self.service.links.execute(&identity.agent, action).await?,
        ))
    }

    async fn prepare(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<Json<Value>, ApiError> {
        let action = match Self::body(&headers, &body)? {
            Prepare::Output { output_uuid, input } => Action::Prepare { output_uuid, input },
            Prepare::Input { input_uuid, output } => Action::PrepareInput { input_uuid, output },
        };
        api.operation(&headers, action).await
    }

    async fn propose(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<Value>), ApiError> {
        let Propose { payload, signature } = Self::body(&headers, &body)?;
        Ok((
            StatusCode::CREATED,
            api.operation(&headers, Action::Propose { payload, signature })
                .await?,
        ))
    }

    async fn accept(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: Bytes,
    ) -> Result<Json<Value>, ApiError> {
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let [signature] = ValidationIssue::strings(
            ValidationIssue::body(&headers, &body)?,
            ["signature"],
            Vec::new(),
        )?;
        api.operation(&headers, Action::Accept { uuid, signature })
            .await
    }

    async fn send(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<Value>, ApiError> {
        api.operation(
            &headers,
            Action::Send(ValidationIssue::path_uuid("uuid", &uuid)?),
        )
        .await
    }

    async fn delete(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let id = ValidationIssue::path_uuid("uuid", &uuid)?;
        let _ = api.operation(&headers, Action::Delete(id)).await?;
        api.service.state.cancel(id);
        Ok(StatusCode::NO_CONTENT)
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<Value>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let mut detail = Vec::new();
        let query = Query::new(query.as_deref());
        let filter = LinkFilter {
            external: match query.one("type") {
                Some("External") => Some(true),
                Some("Internal") => Some(false),
                Some(s) => {
                    return Err(ValidationIssue::enum_value(
                        ["query", "type"],
                        s,
                        "'External' or 'Internal'".into(),
                    )
                    .into_request());
                }
                _ => None,
            },
            status: match query.one("status") {
                Some("Pending") => Some(LinkStatus::Pending),
                Some("Active") => Some(LinkStatus::Active),
                Some(s) => {
                    return Err(ValidationIssue::enum_value(
                        ["query", "status"],
                        s,
                        "'Pending' or 'Active'".into(),
                    )
                    .into_request());
                }
                _ => None,
            },
            unit_io_uuid: query.uuid("unit_io_uuid", &mut detail),
            search_string: query.one("search_string").map(str::to_owned),
        };
        let page = query.page(&mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let page = page
            .validate(api.instance.page_limit.load(Ordering::Relaxed))
            .map_err(ApiError::Fault)?;
        let result = api
            .service
            .links
            .list(&identity.agent, filter, page)
            .await?;
        Ok(Json(
            json!({"count":result.total_count,"links":result.items}),
        ))
    }
}
