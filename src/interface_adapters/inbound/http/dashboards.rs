use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use num_traits::ToPrimitive;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use uuid::Uuid;

use super::{
    ApiError, FaultResponse, PublishedView, Query, SessionHeaders, ValidationIssue,
    ValidationResponse, get_only, private_json, session, validation::utc_timestamp,
};
use crate::entities::{
    dashboards::{Dashboard, DashboardPreviewTile, DashboardSummary, DashboardTile},
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    dashboards::{
        DashboardFilter, DashboardImport, DashboardStore,
        bindings::{DashboardControlBindingCheck, ReadDashboardBinding},
        datasource::ReadDashboardData,
        management::{
            CreateDashboard, ImportDashboard, ListDashboards, ReadDashboard, RemoveDashboard,
            UpdateDashboard,
        },
        unit::CreateUnitDashboard,
    },
    devices::{messages::InputStateStore, unit_management::UnitManagementStore},
    errors::ApplicationError,
    identity::{AgentAccounts, AgentTokens, ResolveAgent},
    pagination::SortOrder,
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
    telemetry::{
        pipe_documents::DataPipeDocuments,
        samples::{SampleHistory, SampleUnits},
    },
};

pub struct DashboardsApi<R, T, H, D, W, M> {
    pub identity: ResolveAgent<T, R>,
    pub instance: Arc<PublishedView>,
    pub create: CreateDashboard<R>,
    pub import: ImportDashboard<R, W, M>,
    pub create_from_unit: CreateUnitDashboard<R, W, M>,
    pub read: ReadDashboard<R>,
    pub binding: ReadDashboardBinding<R, W, M>,
    pub list: ListDashboards<R>,
    pub delete: RemoveDashboard<R>,
    pub update: UpdateDashboard<R, W, M>,
    pub datasource: ReadDashboardData<R, H, D>,
}

#[derive(Serialize)]
struct DashboardResponse {
    uuid: Uuid,
    name: String,
    create_datetime: String,
    revision: i32,
    time_range_seconds: u32,
    refresh_seconds: u32,
    tiles: Vec<DashboardTile>,
}

impl From<Dashboard> for DashboardResponse {
    fn from(dashboard: Dashboard) -> Self {
        Self {
            uuid: dashboard.uuid,
            name: dashboard.name,
            create_datetime: utc_timestamp(dashboard.create_datetime),
            revision: dashboard.revision,
            time_range_seconds: dashboard.time_range_seconds,
            refresh_seconds: dashboard.refresh_seconds,
            tiles: dashboard.tiles,
        }
    }
}

#[derive(Serialize)]
struct DashboardListItemResponse {
    #[serde(flatten)]
    dashboard: DashboardResponse,
    preview: Vec<DashboardPreviewTile>,
}

impl From<DashboardSummary> for DashboardListItemResponse {
    fn from(entry: DashboardSummary) -> Self {
        Self {
            dashboard: entry.dashboard.into(),
            preview: entry.preview,
        }
    }
}

#[derive(Serialize)]
struct DashboardListResponse {
    count: i64,
    dashboards: Vec<DashboardListItemResponse>,
}

impl<R, T, H, D, W, M> DashboardsApi<R, T, H, D, W, M>
where
    R: DashboardStore
        + SampleUnits
        + InputStateStore
        + UnitManagementStore
        + AgentAccounts
        + 'static,
    T: AgentTokens + 'static,
    H: SampleHistory + 'static,
    D: DataPipeDocuments + 'static,
    W: RepositoryTags + 'static,
    M: TaggedManifestReader + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/dashboards"),
                get(Self::list).post(Self::create).head(get_only),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/dashboard"),
                post(Self::create_from_unit),
            )
            .route(
                &format!("{prefix}/dashboards/bindings/{{uuid}}"),
                get(Self::binding)
                    .post(Self::check_control_binding)
                    .head(get_only),
            )
            .route(
                &format!("{prefix}/dashboards/{{uuid}}"),
                get(Self::read).delete(Self::delete).head(get_only),
            )
            .route(
                &format!("{prefix}/dashboards/{{uuid}}/data"),
                get(Self::data).post(Self::preview).head(get_only),
            )
            .layer(DefaultBodyLimit::max(Dashboard::MAX_DOCUMENT_BYTES))
            .route(
                &format!("{prefix}/dashboards/import"),
                post(Self::import).layer(DefaultBodyLimit::max(Dashboard::MAX_CONFIGURATION_BYTES)),
            )
            .route(
                &format!("{prefix}/dashboards/{{uuid}}"),
                put(Self::update).layer(DefaultBodyLimit::max(Dashboard::MAX_CONFIGURATION_BYTES)),
            )
            .with_state(Arc::new(self))
    }

    async fn create(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<DashboardResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let name = ValidationIssue::text(&fields, "name").map_err(ValidationIssue::into_request)?;
        let dashboard = api.create.execute(&identity.agent, name).await?;
        Ok((StatusCode::CREATED, Json(dashboard.into())))
    }

    async fn import(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<DashboardResponse>), ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let import: DashboardImport = dashboard_body(&headers, &body)?;
        let dashboard = api.import.execute(&identity.agent, import).await?;
        Ok((StatusCode::CREATED, Json(dashboard.into())))
    }

    async fn create_from_unit(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<(StatusCode, Json<DashboardResponse>), ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let dashboard = api.create_from_unit.execute(&identity.agent, uuid).await?;
        Ok((StatusCode::CREATED, Json(dashboard.into())))
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(private_json(DashboardResponse::from(
            api.read.execute(&identity.agent, uuid).await?,
        )))
    }

    async fn binding(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(raw): RawQuery,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let mut detail = Vec::new();
        let control = Query::new(raw.as_deref())
            .boolean("control", &mut detail)
            .unwrap_or(false);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok(private_json(
            api.binding.execute(&identity.agent, uuid, control).await?,
        ))
    }

    async fn check_control_binding(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: Bytes,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let control: DashboardControlBindingCheck = dashboard_body(&headers, &body)?;
        Ok(private_json(
            api.binding
                .check_control(&identity.agent, uuid, control)
                .await?,
        ))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let mut detail = Vec::new();
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let page = query.bounded_page(maximum, &mut detail);
        let order = query
            .order("order_by_create_date", &mut detail)
            .unwrap_or(SortOrder::Descending);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let filter = DashboardFilter {
            search: query.one("search_string").unwrap_or_default().to_owned(),
            order,
        };
        let result = api
            .list
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(private_json(DashboardListResponse {
            count: result.total_count,
            dashboards: result
                .items
                .into_iter()
                .map(DashboardListItemResponse::from)
                .collect(),
        }))
    }

    async fn update(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: Bytes,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let update = dashboard_body(&headers, &body)?;
        match api.update.execute(&identity.agent, uuid, update).await {
            Ok(dashboard) => Ok(Json(DashboardResponse::from(dashboard)).into_response()),
            Err(ApplicationError::Fault(fault))
                if fault.code == ErrorCode::DashboardRevisionConflict =>
            {
                Ok(FaultResponse::respond(
                    StatusCode::CONFLICT,
                    "Dashboard revision conflict",
                    fault.code,
                    fault.message,
                ))
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn delete(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.delete.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn data(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(raw): RawQuery,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let (from, to) = time_range(raw.as_deref())?;
        Ok(private_json(
            api.datasource
                .execute(&identity.agent, uuid, from, to)
                .await?,
        ))
    }

    async fn preview(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(raw): RawQuery,
        body: Bytes,
    ) -> Result<impl IntoResponse, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let (from, to) = time_range(raw.as_deref())?;
        Ok(private_json(
            api.datasource
                .preview(
                    &identity.agent,
                    uuid,
                    dashboard_body(&headers, &body)?,
                    from,
                    to,
                )
                .await?,
        ))
    }
}

fn dashboard_body<T: DeserializeOwned>(
    headers: &SessionHeaders,
    bytes: &[u8],
) -> Result<T, ApiError> {
    let body = ValidationIssue::body(headers, bytes)?
        .ok_or_else(|| ValidationIssue::missing(["body"], Value::Null).into_request())?;
    serde_json::from_value(body).map_err(|error| {
        ValidationIssue::new(
            "invalid_dashboard",
            ["body"],
            error.to_string(),
            Value::Null,
        )
        .into_request()
    })
}

fn time_range(raw: Option<&str>) -> Result<(Option<i64>, Option<i64>), ApiError> {
    let query = Query::new(raw);
    let mut detail = Vec::new();
    let mut time = |name| {
        query.integer(name, &mut detail).and_then(|value| {
            value.to_i64().or_else(|| {
                detail.push(ValidationIssue::new(
                    "int_range",
                    ["query", name],
                    "Timestamp is outside the supported range",
                    Value::from(value.to_string()),
                ));
                None
            })
        })
    };
    let from = time("from");
    let to = time("to");
    if !detail.is_empty() {
        return Err(ApiError::Request(ValidationResponse { detail }));
    }
    Ok((from, to))
}
