use std::sync::{Arc, atomic::Ordering};

use axum::{
    Json, Router,
    extract::{Path, RawQuery, State},
    http::StatusCode,
    routing::{delete, get},
};
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::validation::legacy_timestamp;
use super::{
    ApiError, PublishedView, Query, SessionHeaders, ValidationIssue, ValidationResponse, get_only,
    session,
};
use crate::entities::telemetry::data_pipe::{Aggregation, Policy, ValueType};
use crate::entities::telemetry::samples::{SampleTime, StoredSample, StoredState};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::pagination::{PageRequest, SortOrder};
use crate::use_cases::telemetry::samples::{
    ClearDataPipeSamples, ReadDataPipeSamples, SampleFilter, SampleHistory, SampleUnits,
};

pub struct DataPipeSamplesApi<U, T, H> {
    pub identity: ResolveAgent<T, U>,
    pub read: ReadDataPipeSamples<U, H>,
    pub clear: ClearDataPipeSamples<U, H>,
    pub instance: Arc<PublishedView>,
}

#[derive(Serialize)]
struct DataPipeResponse {
    count: i64,
    pipe_data: Vec<SampleResponse>,
}

#[derive(Serialize)]
struct StateResponse {
    unit_io_uuid: Uuid,
    state: String,
    state_type: ValueType,
    create_datetime: String,
    size: u32,
}

#[derive(Serialize)]
#[serde(untagged)]
enum SampleResponse {
    LastValue {
        unit_io_uuid: Uuid,
        state: String,
        last_update_datetime: String,
    },
    NRecords {
        #[serde(flatten)]
        record: StateResponse,
        max_count: u32,
    },
    TimeWindow {
        #[serde(flatten)]
        record: StateResponse,
        expiration_datetime: String,
    },
    Aggregation {
        unit_io_uuid: Uuid,
        state: f64,
        aggregation_type: Aggregation,
        time_window_size: u32,
        create_datetime: String,
        start_window_datetime: String,
        end_window_datetime: String,
    },
}

impl From<StoredState> for StateResponse {
    fn from(record: StoredState) -> Self {
        Self {
            unit_io_uuid: record.unit_io_uuid,
            state: record.state,
            state_type: record.kind,
            create_datetime: legacy_timestamp(record.created),
            size: record.size,
        }
    }
}

impl From<StoredSample> for SampleResponse {
    fn from(sample: StoredSample) -> Self {
        match sample {
            StoredSample::LastValue {
                unit_io_uuid,
                state,
                updated,
            } => Self::LastValue {
                unit_io_uuid,
                state,
                last_update_datetime: legacy_timestamp(updated),
            },
            StoredSample::NRecords { record, max_count } => Self::NRecords {
                record: record.into(),
                max_count,
            },
            StoredSample::TimeWindow { record, expiration } => Self::TimeWindow {
                record: record.into(),
                expiration_datetime: legacy_timestamp(expiration),
            },
            StoredSample::Aggregation {
                unit_io_uuid,
                state,
                kind,
                time_window_size,
                created,
                start,
                end,
            } => Self::Aggregation {
                unit_io_uuid,
                state,
                aggregation_type: kind,
                time_window_size,
                create_datetime: legacy_timestamp(created),
                start_window_datetime: legacy_timestamp(start),
                end_window_datetime: legacy_timestamp(end),
            },
        }
    }
}

impl<U, T, H> DataPipeSamplesApi<U, T, H>
where
    U: SampleUnits + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    H: SampleHistory + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/data-pipes/{{uuid}}/samples"),
                get(Self::list).delete(Self::clear).head(get_only),
            )
            .route(
                &format!("{prefix}/unit_ios/get_data_pipe_data/"),
                get(Self::list).head(get_only),
            )
            .route(
                &format!("{prefix}/unit_ios/delete_data_pipe_data/{{uuid}}"),
                delete(Self::clear),
            )
            .with_state(Arc::new(self))
    }

    async fn list(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        path: Option<Path<String>>,
        RawQuery(raw_query): RawQuery,
    ) -> Result<Json<DataPipeResponse>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let (filter, page) = SampleQuery::parse(
            raw_query.as_deref(),
            path.as_ref().map(|path| path.as_str()),
        )?;
        let maximum = api.instance.page_limit.load(Ordering::Relaxed);
        let samples = api
            .read
            .execute(&identity.agent, filter, page, maximum)
            .await?;
        Ok(Json(DataPipeResponse {
            count: samples.total_count,
            pipe_data: samples
                .items
                .into_iter()
                .map(SampleResponse::from)
                .collect(),
        }))
    }

    async fn clear(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.clear.execute(&identity.agent, uuid).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}

struct SampleQuery;

impl SampleQuery {
    const UUID: &str = "uuid";
    const TYPE: &str = "type";
    const SEARCH: &str = "search_string";
    const AGGREGATION_TYPES: &str = "aggregation_type";
    const TIME_WINDOW_SIZE: &str = "time_window_size";
    const AGGREGATION_START: &str = "start_agg_window_datetime";
    const AGGREGATION_END: &str = "end_agg_window_datetime";
    const CREATED_FROM: &str = "start_create_datetime";
    const CREATED_UNTIL: &str = "end_create_datetime";
    const RELATIVE_TIME: &str = "relative_time";
    const ORDER: &str = "order_by_create_date";

    fn parse(
        query: Option<&str>,
        path: Option<&str>,
    ) -> Result<(SampleFilter, PageRequest), ApiError> {
        let query = Query::new(query);
        let mut detail = Vec::new();
        let uuid = query
            .resource_uuid(Self::UUID, path)
            .map_err(|issue| detail.push(issue));
        let policy = Self::policy(&query).map_err(|issue| detail.push(issue));
        let time_window_size = query.integer(Self::TIME_WINDOW_SIZE, &mut detail);
        let mut time = |name| {
            query
                .optional_datetime(name, &mut detail)
                .map(|(local, offset)| SampleTime { local, offset })
        };
        let start_aggregation = time(Self::AGGREGATION_START);
        let end_aggregation = time(Self::AGGREGATION_END);
        let created_from = time(Self::CREATED_FROM);
        let created_until = time(Self::CREATED_UNTIL);
        let order = query
            .order(Self::ORDER, &mut detail)
            .unwrap_or(SortOrder::Descending);
        let page = query.page(&mut detail);
        match (uuid, policy) {
            (Ok(uuid), Ok(policy)) if detail.is_empty() => Ok((
                SampleFilter {
                    uuid,
                    policy,
                    search: query.one(Self::SEARCH).map(str::to_owned),
                    aggregation_types: query.values_or(
                        Self::AGGREGATION_TYPES,
                        Aggregation::ALL.map(Aggregation::as_wire),
                    ),
                    time_window_size,
                    start_aggregation,
                    end_aggregation,
                    created_from,
                    created_until,
                    relative_time: query.one(Self::RELATIVE_TIME).map(str::to_owned),
                    order,
                },
                page,
            )),
            _ => Err(ApiError::Request(ValidationResponse { detail })),
        }
    }

    fn policy(query: &Query<'_>) -> Result<Policy, ValidationIssue> {
        let location = ["query", Self::TYPE];
        let value = query
            .one(Self::TYPE)
            .ok_or_else(|| ValidationIssue::missing(location, Value::Null))?;
        Policy::from_wire(value).ok_or_else(|| {
            let [last, records, window, aggregation] = Policy::ALL.map(Policy::as_wire);
            ValidationIssue::enum_value(
                location,
                value,
                format!("'{last}', '{records}', '{window}' or '{aggregation}'"),
            )
        })
    }
}
