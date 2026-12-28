use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    http::header,
    response::IntoResponse,
    routing::get,
};
use chrono::{DateTime, Utc};
use indexmap::IndexMap;
use serde::Serialize;
use uuid::Uuid;

use super::validation::utc_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    session,
};
use crate::entities::devices::topics::{Direction, UnitIo};
use crate::entities::identity::Agent;
use crate::use_cases::devices::manifest::TopicSchemaDocuments;
use crate::use_cases::devices::unit::UnitCatalog;
use crate::use_cases::devices::unit_io::{
    ListUnitIos, ReadUnitIoSchema, UnitIoFilter, UnitIoStore,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};
use crate::use_cases::repositories::RepositoryTags;
use crate::use_cases::telemetry::resources::{ReadUnitIoTraffic, TrafficHistory, UnitIoTraffic};

pub struct UnitIoApi<R, T, H, W, D> {
    pub identity: ResolveAgent<T, R>,
    pub traffic: ReadUnitIoTraffic<R, H>,
    pub schema: ReadUnitIoSchema<R, W, D>,
    pub list: ListUnitIos<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
struct UnitIoListResponse {
    count: i64,
    unit_ios: Vec<UnitIoResponse>,
}

#[derive(Serialize)]
pub(super) struct UnitIoResponse {
    uuid: Uuid,
    #[serde(rename = "type")]
    direction: Direction,
    topic_name: String,
    unit_uuid: Uuid,
    creator_uuid: Uuid,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    details: Option<UnitIoDetails>,
}

#[derive(Serialize)]
struct UnitIoDetails {
    is_rewritable_input: bool,
    last_update_datetime: String,
    is_data_pipe_active: bool,
    data_pipe_yml: Option<String>,
    data_pipe_status: Option<String>,
    data_pipe_error: Option<String>,
    create_datetime: String,
    state: Option<String>,
    last_message_error: Option<String>,
}

impl UnitIoResponse {
    pub(super) fn for_agent(unit_io: UnitIo, agent: &Agent) -> Self {
        let owner = matches!(agent,Agent::User(user) if user.uuid==unit_io.creator_uuid);
        Self {
            uuid: unit_io.uuid,
            direction: unit_io.direction,
            topic_name: unit_io.topic_name,
            unit_uuid: unit_io.unit_uuid,
            creator_uuid: unit_io.creator_uuid,
            details: owner.then(|| UnitIoDetails {
                is_rewritable_input: unit_io.is_rewritable_input,
                last_update_datetime: utc_timestamp(unit_io.last_update_datetime),
                is_data_pipe_active: unit_io.is_data_pipe_active,
                data_pipe_yml: unit_io.data_pipe_yml,
                data_pipe_status: unit_io.data_pipe_status,
                data_pipe_error: unit_io.data_pipe_error,
                create_datetime: utc_timestamp(unit_io.create_datetime),
                state: unit_io.state,
                last_message_error: unit_io.last_message_error,
            }),
        }
    }
}

#[derive(Serialize)]
struct TopicSchemaResponse {
    yaml: String,
    value_type_yaml: String,
    value_type: serde_json::Value,
    #[serde(skip_serializing_if = "IndexMap::is_empty")]
    example_payloads: IndexMap<String, String>,
}

#[derive(Serialize)]
struct TrafficResponse {
    start_window_datetime: DateTime<Utc>,
    end_window_datetime: DateTime<Utc>,
    requests_per_second: f64,
    bytes_per_second: f64,
    total_datapipe_bytes_increment: u64,
}

impl From<UnitIoTraffic> for TrafficResponse {
    fn from(window: UnitIoTraffic) -> Self {
        Self {
            start_window_datetime: window.start,
            end_window_datetime: window.end,
            requests_per_second: window.requests_per_second,
            bytes_per_second: window.bytes_per_second,
            total_datapipe_bytes_increment: window.data_pipe_bytes,
        }
    }
}

impl<R, T, H, W, D> UnitIoApi<R, T, H, W, D>
where
    R: UnitIoStore + UnitCatalog + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    H: TrafficHistory + 'static,
    W: RepositoryTags + 'static,
    D: TopicSchemaDocuments + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(&format!("{prefix}/unit-io"), get(Self::list).head(get_only))
            .route(
                &format!("{prefix}/unit-io/{{uuid}}"),
                get(Self::read).head(get_only),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/resources"),
                get(Self::resources).head(get_only),
            )
            .route(
                &format!("{prefix}/unit-io/{{uuid}}/schema"),
                get(Self::schema).head(get_only),
            )
            .method_not_allowed_fallback(get_only)
            .with_state(Arc::new(self))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<UnitIoListResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filters, page) = UnitIoQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let listing = api
            .list
            .execute(&identity.agent, filters, page, maximum)
            .await?;
        Ok(Json(UnitIoListResponse {
            count: listing.total_count,
            unit_ios: listing
                .items
                .into_iter()
                .map(|io| UnitIoResponse::for_agent(io, &identity.agent))
                .collect(),
        }))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<UnitIoResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let io = api.traffic.unit_io.summary(&identity.agent, uuid).await?;
        Ok(Json(UnitIoResponse::for_agent(io, &identity.agent)))
    }

    async fn schema(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let schema = api.schema.execute(&identity.agent, uuid).await?;
        Ok((
            [(header::CACHE_CONTROL, "private, no-store")],
            Json(TopicSchemaResponse {
                yaml: schema.yaml,
                value_type_yaml: schema.value_type_yaml,
                value_type: schema.value_type,
                example_payloads: schema.example_payloads,
            }),
        ))
    }

    async fn resources(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<Vec<TrafficResponse>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let windows = api.traffic.execute(&identity.agent, uuid).await?;
        Ok(Json(
            windows.into_iter().map(TrafficResponse::from).collect(),
        ))
    }
}

struct UnitIoQuery;

impl UnitIoQuery {
    fn parse(query: Option<&str>) -> Result<(UnitIoFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let page = query.page(&mut detail);
        let filter = UnitIoFilter {
            uuids: query.uuids("uuids", &mut detail),
            unit_uuid: query.uuid("unit_uuid", &mut detail),
            output_uuid: query.uuid("output_uuid", &mut detail),
            dashboard_source: query
                .boolean("dashboard_source", &mut detail)
                .unwrap_or_default(),
            search: query.one("search_string").unwrap_or_default().to_owned(),
            directions: query.values_or("type", Direction::ALL.map(Direction::as_wire)),
            order: query
                .order("order_by_create_date", &mut detail)
                .unwrap_or(SortOrder::Descending),
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok((filter, page))
    }
}
