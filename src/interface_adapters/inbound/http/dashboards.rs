use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    routing::{delete, get, post},
};
use serde::Serialize;
use serde_json::{Map, Value};
use uuid::Uuid;

use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    session, unit_io::UnitIoResponse, validation::legacy_timestamp,
};
use crate::entities::{
    dashboards::{
        Dashboard, DashboardPanelView, DashboardStatus, DatasourceFormat, PanelType, PanelUnitIo,
        PanelUnitIoOptions,
    },
    telemetry::samples::SampleTime,
};
use crate::use_cases::{
    dashboards::{
        AttachPanelUnitIo, DashboardFilter, DashboardPanelStore, DashboardStore,
        datasource::{DatasourceFilter, DatasourceSample, ReadDatasource},
        management::{
            CreateDashboard, CreateDashboardPanel, LinkPanelUnitIo, ListDashboards,
            NewDashboardPanel, ReadDashboard, ReadDashboardPanels, RemoveDashboard,
            RemoveDashboardPanel, UnlinkPanelUnitIo,
        },
        publication::{GrafanaDashboards, PublishDashboard},
    },
    devices::{unit::UnitCatalog, unit_io::UnitIoStore},
    errors::ApplicationError,
    identity::{
        AgentAccounts, AgentTokens, ResolveAgent, grafana::GrafanaTokens,
        registration::GrafanaAccounts,
    },
    pagination::SortOrder,
    telemetry::{pipe_documents::DataPipeDocuments, samples::SampleHistory},
};

pub struct DashboardsApi<R, T, G, H, D> {
    pub identity: ResolveAgent<T, R>,
    pub instance: Arc<PublishedView>,
    pub create: CreateDashboard<R>,
    pub read: ReadDashboard<R>,
    pub list: ListDashboards<R>,
    pub delete: RemoveDashboard<R>,
    pub create_panel: CreateDashboardPanel<R>,
    pub panels: ReadDashboardPanels<R>,
    pub delete_panel: RemoveDashboardPanel<R>,
    pub link: LinkPanelUnitIo<R>,
    pub unlink: UnlinkPanelUnitIo<R>,
    pub publish: PublishDashboard<R, G, H, D, T>,
    pub datasource: ReadDatasource<R, H, D>,
}

#[derive(Serialize)]
struct DashboardResponse {
    uuid: Uuid,
    grafana_uuid: Uuid,
    name: String,
    create_datetime: String,
    dashboard_url: Option<String>,
    inc_last_version: Option<i32>,
    sync_status: Option<DashboardStatus>,
    sync_error: Option<String>,
    sync_last_datetime: Option<String>,
    creator_uuid: Option<Uuid>,
}

impl From<Dashboard> for DashboardResponse {
    fn from(dashboard: Dashboard) -> Self {
        Self {
            uuid: dashboard.uuid,
            grafana_uuid: dashboard.grafana_uuid,
            name: dashboard.name,
            create_datetime: legacy_timestamp(dashboard.create_datetime),
            dashboard_url: dashboard.dashboard_url,
            inc_last_version: dashboard.inc_last_version,
            sync_status: dashboard.sync_status,
            sync_error: dashboard.sync_error,
            sync_last_datetime: dashboard.sync_last_datetime.map(legacy_timestamp),
            creator_uuid: dashboard.creator_uuid,
        }
    }
}

#[derive(Serialize)]
struct DashboardListResponse {
    count: i64,
    dashboards: Vec<DashboardResponse>,
}

#[derive(Serialize)]
struct PanelResponse {
    uuid: Uuid,
    #[serde(rename = "type")]
    kind: PanelType,
    title: String,
    create_datetime: String,
    creator_uuid: Option<Uuid>,
    dashboard_uuid: Uuid,
    unit_ios_for_panel: Vec<PanelUnitIoResponse>,
}

impl From<DashboardPanelView> for PanelResponse {
    fn from(view: DashboardPanelView) -> Self {
        let panel = view.panel;
        Self {
            uuid: panel.uuid,
            kind: panel.kind,
            title: panel.title,
            create_datetime: legacy_timestamp(panel.create_datetime),
            creator_uuid: panel.creator_uuid,
            dashboard_uuid: panel.dashboard_uuid,
            unit_ios_for_panel: view
                .unit_ios
                .into_iter()
                .map(PanelUnitIoResponse::from)
                .collect(),
        }
    }
}

#[derive(Serialize)]
struct PanelUnitIoResponse {
    unit_io: UnitIoResponse,
    is_last_data: bool,
    is_forced_to_json: bool,
    unit_with_unit_io_name: String,
}

impl From<PanelUnitIo> for PanelUnitIoResponse {
    fn from(link: PanelUnitIo) -> Self {
        Self {
            unit_io: link.unit_io.into(),
            is_last_data: link.options.is_last_data,
            is_forced_to_json: link.options.is_forced_to_json,
            unit_with_unit_io_name: link.unit_with_unit_io_name,
        }
    }
}

#[derive(Serialize)]
struct PanelsResponse {
    count: usize,
    panels: Vec<PanelResponse>,
}

#[derive(Serialize)]
struct DatasourceResponse {
    time: i64,
    value: Value,
}

impl TryFrom<DatasourceSample> for DatasourceResponse {
    type Error = ApplicationError;

    fn try_from(sample: DatasourceSample) -> Result<Self, ApplicationError> {
        let value = match sample.value {
            Value::Bool(value) => Value::from(f64::from(u8::from(value))),
            Value::Number(value) => Value::from(
                value
                    .as_f64()
                    .ok_or_else(|| anyhow::anyhow!("Invalid Grafana sample number"))?,
            ),
            value @ (Value::String(_) | Value::Object(_)) => value,
            _ => return Err(anyhow::anyhow!("Invalid Grafana sample value").into()),
        };
        Ok(Self {
            time: sample.at.and_utc().timestamp_micros() / 1_000,
            value,
        })
    }
}

impl<R, T, G, H, D> DashboardsApi<R, T, G, H, D>
where
    R: DashboardStore
        + DashboardPanelStore
        + GrafanaAccounts
        + UnitIoStore
        + UnitCatalog
        + AgentAccounts
        + 'static,
    T: AgentTokens + GrafanaTokens + 'static,
    G: GrafanaDashboards + 'static,
    H: SampleHistory + 'static,
    D: DataPipeDocuments + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/grafana");
        Router::new()
            .route(
                &format!("{prefix}/grafana/dashboards"),
                get(Self::list).post(Self::create).head(get_only),
            )
            .route(
                &format!("{prefix}/grafana/panels"),
                post(Self::create_panel),
            )
            .route(
                &format!("{prefix}/grafana/panel-links"),
                post(Self::link).delete(Self::unlink),
            )
            .route(
                &format!("{prefix}/grafana/dashboards/{{uuid}}"),
                get(Self::read).delete(Self::delete).head(get_only),
            )
            .route(
                &format!("{prefix}/grafana/dashboards/{{uuid}}/panels"),
                get(Self::panels).head(get_only),
            )
            .route(
                &format!("{prefix}/grafana/dashboards/sync"),
                post(Self::publish),
            )
            .route(
                &format!("{prefix}/grafana/panels/{{uuid}}"),
                delete(Self::delete_panel),
            )
            .route(
                &format!("{prefix}/grafana/datasource"),
                get(Self::datasource).head(get_only),
            )
            .route(&format!("{base}/create_dashboard"), post(Self::create))
            .route(
                &format!("{base}/create_dashboard_panel"),
                post(Self::create_panel),
            )
            .route(&format!("{base}/link_unit_io_to_panel"), post(Self::link))
            .route(
                &format!("{base}/get_dashboard/{{uuid}}"),
                get(Self::read).head(get_only),
            )
            .route(
                &format!("{base}/get_dashboards"),
                get(Self::list).head(get_only),
            )
            .route(
                &format!("{base}/get_dashboard_panels/{{uuid}}"),
                get(Self::panels).head(get_only),
            )
            .route(&format!("{base}/sync_dashboard"), post(Self::publish))
            .route(
                &format!("{base}/delete_dashboard/{{uuid}}"),
                delete(Self::delete),
            )
            .route(
                &format!("{base}/delete_panel/{{uuid}}"),
                delete(Self::delete_panel),
            )
            .route(
                &format!("{base}/delete_link/{{uuid}}"),
                delete(Self::unlink),
            )
            .route(
                &format!("{base}/datasource/"),
                get(Self::datasource).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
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

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<DashboardResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.read.execute(&identity.agent, uuid).await?.into()))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Json<DashboardListResponse>, ApiError> {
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
        Ok(Json(DashboardListResponse {
            count: result.total_count,
            dashboards: result
                .items
                .into_iter()
                .map(DashboardResponse::from)
                .collect(),
        }))
    }

    async fn delete(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.delete
            .execute(&identity.agent, ValidationIssue::path_uuid("uuid", &uuid)?)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn create_panel(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<PanelResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let (dashboard, title, kind) = (
            ValidationIssue::body_uuid(&fields, "dashboard_uuid"),
            ValidationIssue::text(&fields, "title"),
            panel_type(&fields),
        );
        let data = match (dashboard, title, kind) {
            (Ok(dashboard_uuid), Ok(title), Ok(kind)) => NewDashboardPanel {
                dashboard_uuid,
                title,
                kind,
            },
            (dashboard, title, kind) => {
                let detail = [dashboard.err(), title.err(), kind.err()]
                    .into_iter()
                    .flatten()
                    .collect();
                return Err(ApiError::Request(ValidationResponse { detail }));
            }
        };
        let panel = api.create_panel.execute(&identity.agent, data).await?;
        Ok((StatusCode::CREATED, Json(panel.into())))
    }

    async fn panels(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<PanelsResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let panels = api.panels.execute(&identity.agent, uuid).await?;
        Ok(Json(PanelsResponse {
            count: panels.len(),
            panels: panels.into_iter().map(PanelResponse::from).collect(),
        }))
    }

    async fn delete_panel(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.delete_panel
            .execute(&identity.agent, ValidationIssue::path_uuid("uuid", &uuid)?)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn link(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<PanelUnitIoResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(body).map_err(ValidationIssue::into_request)?;
        let parsed = (
            ValidationIssue::body_uuid(&fields, "unit_io_uuid"),
            ValidationIssue::body_uuid(&fields, "dashboard_panels_uuid"),
            boolean(&fields, "is_last_data"),
            boolean(&fields, "is_forced_to_json"),
        );
        let data = match parsed {
            (Ok(unit_io_uuid), Ok(panel_uuid), Ok(is_last_data), Ok(is_forced_to_json)) => {
                AttachPanelUnitIo {
                    unit_io_uuid,
                    panel_uuid,
                    options: PanelUnitIoOptions {
                        is_last_data,
                        is_forced_to_json,
                    },
                }
            }
            (io, panel, last, forced) => {
                let detail = [io.err(), panel.err(), last.err(), forced.err()]
                    .into_iter()
                    .flatten()
                    .collect();
                return Err(ApiError::Request(ValidationResponse { detail }));
            }
        };
        let link = api.link.execute(&identity.agent, data).await?;
        Ok((StatusCode::CREATED, Json(link.into())))
    }

    async fn unlink(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let io = query.required_uuid("unit_io_uuid");
        let panel = query.required_uuid("dashboard_panel_uuid");
        match (io, panel) {
            (Ok(io), Ok(panel)) => api.unlink.execute(&identity.agent, io, panel).await?,
            (io, panel) => {
                let detail = [io.err(), panel.err()].into_iter().flatten().collect();
                return Err(ApiError::Request(ValidationResponse { detail }));
            }
        }
        Ok(StatusCode::NO_CONTENT)
    }

    async fn publish(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Json<DashboardResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = Query::new(raw.as_deref())
            .required_uuid("uuid")
            .map_err(ValidationIssue::into_request)?;
        Ok(Json(
            api.publish.execute(&identity.agent, uuid).await?.into(),
        ))
    }

    async fn datasource(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(raw): RawQuery,
    ) -> Result<Json<Vec<DatasourceResponse>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(raw.as_deref());
        let mut detail = Vec::new();
        const FORMAT: &str = "format";
        match query.one(FORMAT) {
            None => detail.push(ValidationIssue::missing(["query", FORMAT], Value::Null)),
            Some(value) if value.parse::<DatasourceFormat>().is_err() => {
                let expected = format!("'{}'", DatasourceFormat::Timeseries.as_ref());
                detail.push(ValidationIssue::enum_value(
                    ["query", FORMAT],
                    value,
                    expected,
                ));
            }
            Some(_) => {}
        }
        let mut time = |name| {
            query
                .optional_datetime(name, &mut detail)
                .map(|(local, offset)| SampleTime { local, offset })
        };
        let start = time("start_agg_datetime");
        let end = time("end_agg_datetime");
        let _ = time("start_create_datetime");
        let _ = time("end_create_datetime");
        let order = query
            .order("order_by_create_date", &mut detail)
            .unwrap_or(SortOrder::Descending);
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let page = query.bounded_page(maximum, &mut detail);
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let filter = DatasourceFilter {
            start,
            end,
            order,
            page,
            relative_time: query.one("relative_time").map(str::to_owned),
        };
        let samples = api
            .datasource
            .execute(&identity.agent, filter, maximum)
            .await?;
        let points = samples
            .into_iter()
            .map(DatasourceResponse::try_from)
            .collect::<Result<_, _>>()?;
        Ok(Json(points))
    }
}

fn panel_type(fields: &Map<String, Value>) -> Result<PanelType, ValidationIssue> {
    const KIND: &str = "type";
    let value = ValidationIssue::required_field(fields, KIND)?;
    value
        .as_str()
        .and_then(PanelType::from_wire)
        .ok_or_else(|| {
            let mut names = PanelType::ALL
                .iter()
                .map(|kind| format!("'{}'", kind.as_wire()))
                .collect::<Vec<_>>();
            let last = names.pop().unwrap_or_default();
            ValidationIssue::enum_value(
                ["body", KIND],
                value.clone(),
                format!("{} or {last}", names.join(", ")),
            )
        })
}

fn boolean(fields: &Map<String, Value>, name: &'static str) -> Result<bool, ValidationIssue> {
    let value = ValidationIssue::required_field(fields, name)?;
    ValidationIssue::optional_boolean(fields, name)?.ok_or_else(|| {
        ValidationIssue::new(
            "bool_type",
            ["body", name],
            "Input should be a valid boolean",
            value.clone(),
        )
    })
}
