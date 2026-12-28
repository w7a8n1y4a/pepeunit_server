use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    response::Response,
    routing::get,
};
use serde::Serialize;
use uuid::Uuid;

use super::unit_io::UnitIoResponse;
use super::validation::utc_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    private_json, session,
};
use crate::entities::devices::{
    firmware::FirmwareTag,
    topics::{Direction, Visibility},
    unit::{FirmwareUpdateStatus, Unit, UnitStatusFilter, UnitTelemetry},
};
use crate::entities::telemetry::logs::{LogLevel, UnitLog};
use crate::use_cases::devices::firmware::ReadFirmwareTag;
use crate::use_cases::devices::unit::{
    ReadUnit, ReadUnitState, SetUnitState, UnitCatalog, UnitStateCipher, UnitStateStore,
};
use crate::use_cases::devices::unit_list::{
    IncludedIo, ListUnits, ReadUnitOverview, UnitListFilter, UnitListStore, UnitWithIo,
};
use crate::use_cases::devices::unit_logs::{
    ListUnitLogs, UnitLogFilter, UnitLogHistory, UnitLogTopics,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};
use crate::use_cases::repositories::RepositoryCatalog;

pub struct UnitsApi<R, T, C, H> {
    pub identity: ResolveAgent<T, R>,
    pub details: ReadUnit<R>,
    pub list: ListUnits<R>,
    pub read_state: ReadUnitState<R, C>,
    pub set_state: SetUnitState<R, C>,
    pub logs: ListUnitLogs<R, H>,
    pub firmware: ReadFirmwareTag<R>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
struct UnitLogResponse {
    uuid: Uuid,
    level: LogLevel,
    unit_uuid: Uuid,
    text: String,
    create_datetime: String,
    expiration_datetime: Option<String>,
}

#[derive(Serialize)]
struct UnitLogsResponse {
    count: i64,
    unit_logs: Vec<UnitLogResponse>,
}

#[derive(Serialize)]
pub(super) struct UnitListResponse {
    pub count: i64,
    pub units: Vec<serde_json::Value>,
}

impl From<UnitLog> for UnitLogResponse {
    fn from(log: UnitLog) -> Self {
        Self {
            uuid: log.uuid,
            level: log.level,
            unit_uuid: log.unit_uuid,
            text: log.text,
            create_datetime: utc_timestamp(log.at.naive_utc()),
            expiration_datetime: log.expires_at.map(|at| utc_timestamp(at.naive_utc())),
        }
    }
}

#[derive(Serialize)]
pub(super) struct UnitResponse {
    uuid: Uuid,
    icon_uuid: Uuid,
    name: String,
    create_datetime: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    has_env_override: Option<bool>,
    is_auto_update_unit: bool,
    target_firmware_asset: Option<String>,
    target_branch: String,
    target_repository_tag_uuid: Option<Uuid>,
    selected_repository_tag_uuid: Option<Uuid>,
    selected_tag_name: Option<String>,
    selected_asset_available: bool,
    is_offline: bool,
    unit_state: Option<UnitTelemetry>,
    current_repository_tag_uuid: Option<Uuid>,
    current_tag_name: Option<String>,
    last_update_datetime: String,
    creator_uuid: Uuid,
    repo_uuid: Uuid,
    firmware_update_status: Option<FirmwareUpdateStatus>,
    firmware_update_error: Option<String>,
    last_firmware_update_datetime: Option<String>,
    unit_ios: Vec<UnitIoResponse>,
}

impl From<Unit> for UnitResponse {
    fn from(unit: Unit) -> Self {
        Self {
            uuid: unit.uuid,
            icon_uuid: unit.icon_uuid,
            name: unit.name,
            create_datetime: utc_timestamp(unit.create_datetime),
            has_env_override: None,
            is_auto_update_unit: unit.is_auto_update_unit,
            target_firmware_asset: unit.target_firmware_asset,
            target_branch: unit.target_branch,
            target_repository_tag_uuid: unit.target_repository_tag_uuid,
            selected_repository_tag_uuid: unit.selected_repository_tag_uuid,
            selected_tag_name: unit.selected_tag_name,
            selected_asset_available: unit.selected_asset_available,
            is_offline: unit.is_offline,
            unit_state: unit.unit_state,
            current_repository_tag_uuid: unit.current_repository_tag_uuid,
            current_tag_name: unit.current_tag_name,
            last_update_datetime: utc_timestamp(unit.last_update_datetime),
            creator_uuid: unit.creator_uuid,
            repo_uuid: unit.repo_uuid,
            firmware_update_status: unit.firmware_update_status,
            firmware_update_error: unit.firmware_update_error,
            last_firmware_update_datetime: unit.last_firmware_update_datetime.map(utc_timestamp),
            unit_ios: Vec::new(),
        }
    }
}

impl UnitResponse {
    fn for_agent(row: UnitWithIo, agent: &crate::entities::identity::Agent) -> serde_json::Value {
        let units = row
            .unit_ios
            .into_iter()
            .map(|io| UnitIoResponse::for_agent(io, agent))
            .collect::<Vec<_>>();
        let unit = row.unit;
        if matches!(agent,crate::entities::identity::Agent::User(u) if u.uuid==unit.creator_uuid)
            || matches!(agent,crate::entities::identity::Agent::Unit(id) if *id==unit.uuid)
        {
            let has_env_override = matches!(agent, crate::entities::identity::Agent::User(_))
                .then_some(unit.has_env_override);
            serde_json::json!(Self {
                has_env_override,
                unit_ios: units,
                ..unit.into()
            })
        } else {
            serde_json::json!({"uuid":unit.uuid,"icon_uuid":unit.icon_uuid,"name":unit.name,"creator_uuid":unit.creator_uuid,
                "create_datetime":utc_timestamp(unit.create_datetime),"last_update_datetime":utc_timestamp(unit.last_update_datetime),
                "is_offline":unit.is_offline,"unit_ios":units})
        }
    }
}

impl<R, T, C, H> UnitsApi<R, T, C, H>
where
    R: AgentAccounts
        + UnitCatalog
        + UnitStateStore
        + RepositoryCatalog
        + UnitListStore
        + UnitLogTopics
        + 'static,
    T: AgentTokens + 'static,
    C: UnitStateCipher + 'static,
    H: UnitLogHistory + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/units/{{uuid}}/storage"),
                get(Self::get_state).put(Self::update_state).head(get_only),
            )
            .route(
                &format!("{prefix}/unit-logs"),
                get(Self::list_logs).head(get_only),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}/firmware"),
                get(Self::selected_version).head(get_only),
            )
            .route(&format!("{prefix}/units"), get(Self::list).head(get_only))
            .route(
                &format!("{prefix}/units/overview"),
                get(Self::overview).head(get_only),
            )
            .route(
                &format!("{prefix}/units/{{uuid}}"),
                get(Self::details).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Json<UnitListResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filters, page) = UnitListQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let listing = api
            .list
            .execute(&identity.agent, filters, page, maximum)
            .await?;
        Ok(Json(UnitListResponse {
            count: listing.total_count,
            units: listing
                .items
                .into_iter()
                .map(|row| UnitResponse::for_agent(row, &identity.agent))
                .collect(),
        }))
    }

    async fn overview(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(private_json(
            ReadUnitOverview(&api.list.units)
                .execute(&identity.agent)
                .await?,
        ))
    }

    async fn details(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<serde_json::Value>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let unit = api.details.execute(&identity.agent, uuid).await?;
        Ok(Json(UnitResponse::for_agent(
            UnitWithIo {
                unit,
                unit_ios: Vec::new(),
            },
            &identity.agent,
        )))
    }

    async fn selected_version(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<FirmwareTag>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(Json(api.firmware.execute(&identity.agent, uuid).await?))
    }

    async fn get_state(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        Ok(private_json(
            api.read_state.execute(&identity.agent, uuid).await?,
        ))
    }

    async fn update_state(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        bytes: Bytes,
    ) -> Result<StatusCode, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let [state] = ValidationIssue::strings(body, ["state"], Vec::new())?;
        api.set_state.execute(&identity.agent, uuid, &state).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn list_logs(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<Response, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = UnitLogQuery::parse(query.as_deref())?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let logs = api
            .logs
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(private_json(UnitLogsResponse {
            count: logs.total_count,
            unit_logs: logs.items.into_iter().map(UnitLogResponse::from).collect(),
        }))
    }
}

struct UnitLogQuery;

impl UnitLogQuery {
    const UUID: &str = "uuid";
    const LEVEL: &str = "level";
    const ORDER: &str = "order_by_create_date";

    fn parse(query: Option<&str>) -> Result<(UnitLogFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let page = query.page(&mut detail);
        let uuid = query.uuid(Self::UUID, &mut detail);
        if query.one(Self::UUID).is_none() {
            detail.push(ValidationIssue::missing(
                ["query", Self::UUID],
                serde_json::Value::Null,
            ));
        }
        let order = query
            .order(Self::ORDER, &mut detail)
            .unwrap_or(SortOrder::Descending);
        let Some(uuid) = uuid.filter(|_| detail.is_empty()) else {
            return Err(ApiError::Request(ValidationResponse { detail }));
        };
        let levels = query.values_or(Self::LEVEL, LogLevel::ALL.map(LogLevel::as_wire));
        Ok((
            UnitLogFilter {
                uuid,
                levels,
                order,
            },
            page,
        ))
    }
}

struct UnitListQuery;

impl UnitListQuery {
    const INCLUDE_IO: &str = "is_include_output_unit_ios";
    const IO_INPUT: &str = "unit_io_input_uuid";
    const IO_UUIDS: &str = "unit_io_uuids";
    const IO_TYPE: &str = "unit_io_type";
    const STATUS: &str = "status";

    fn parse(query: Option<&str>) -> Result<(UnitListFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let page = query.page(&mut detail);
        let include_io = query
            .boolean(Self::INCLUDE_IO, &mut detail)
            .unwrap_or(false);
        let input = query.uuid(Self::IO_INPUT, &mut detail);
        let io_uuids = query.uuids(Self::IO_UUIDS, &mut detail);
        let included_io = match (include_io, input) {
            (false, _) => IncludedIo::Omit,
            (true, Some(input)) => IncludedIo::OutputsTo(input),
            (true, None) => IncludedIo::Matching {
                uuids: io_uuids,
                directions: query.values_or(Self::IO_TYPE, Direction::ALL.map(Direction::as_wire)),
            },
        };
        let status = query.one(Self::STATUS).and_then(|value| {
            UnitStatusFilter::from_wire(value).or_else(|| {
                detail.push(ValidationIssue::enum_value(
                    ["query", Self::STATUS],
                    value,
                    UnitStatusFilter::ALL
                        .map(UnitStatusFilter::as_wire)
                        .join(", "),
                ));
                None
            })
        });
        let filter = UnitListFilter {
            uuids: query.uuids("uuids", &mut detail),
            creator: query.uuid("creator_uuid", &mut detail),
            dashboard_shared: query
                .boolean("dashboard_shared", &mut detail)
                .unwrap_or_default(),
            repo: query.uuid("repo_uuid", &mut detail),
            auto_update: query.boolean("is_auto_update_unit", &mut detail),
            status,
            visibility: Visibility::ALL.map(|v| v.as_wire().to_owned()).to_vec(),
            search: query.one("search_string").unwrap_or_default().to_owned(),
            create_order: query
                .order("order_by_create_date", &mut detail)
                .unwrap_or(SortOrder::Descending),
            update_order: query
                .order("order_by_last_update", &mut detail)
                .unwrap_or(SortOrder::Descending),
            name_order: query
                .order("order_by_unit_name", &mut detail)
                .unwrap_or(SortOrder::Ascending),
            included_io,
        };
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        Ok((filter, page))
    }
}
