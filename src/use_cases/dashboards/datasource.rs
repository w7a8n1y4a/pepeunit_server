use anyhow::Result;
use chrono::NaiveDateTime;
use serde_json::{Number, Value};

use super::DashboardPanelStore;
use crate::entities::{
    identity::{Agent, AgentType},
    shared::error_code::ErrorCode,
    telemetry::{
        data_pipe::ValueType,
        samples::{SampleTime, StoredSample},
    },
};
use crate::use_cases::{
    devices::unit_io::{UnitIoStore, unit_io_not_found},
    errors::{ApplicationError, Fault},
    identity::{
        authorization::Authorization, grafana::ensure_grafana_enabled,
        registration::GrafanaAccounts,
    },
    pagination::{PageRequest, SortOrder},
    telemetry::{
        pipe_documents::{DataPipeDocuments, require_active, require_config},
        samples::{SampleFilter, SampleHistory, read_sample_rows},
    },
};

pub struct DatasourceFilter {
    pub start: Option<SampleTime>,
    pub end: Option<SampleTime>,
    pub relative_time: Option<String>,
    pub order: SortOrder,
    pub page: PageRequest,
}

pub struct DatasourceSample {
    pub at: NaiveDateTime,
    pub value: Value,
}

impl DatasourceSample {
    pub(super) fn from_record(
        record: StoredSample,
        kind: ValueType,
        forced_json: bool,
    ) -> Result<Self, Fault> {
        let (at, state) = match record {
            StoredSample::LastValue { state, updated, .. } => (updated, state),
            StoredSample::NRecords { record, .. } | StoredSample::TimeWindow { record, .. } => {
                (record.created, record.state)
            }
            StoredSample::Aggregation { state, end, .. } => {
                let value = Number::from_f64(state).map_or(Value::Null, Value::Number);
                return Ok(Self { at: end, value });
            }
        };
        let value = if forced_json {
            serde_json::from_str(&state).map_err(|_| Self::invalid_value())?
        } else {
            match kind {
                ValueType::Text => Value::String(state),
                ValueType::Number => {
                    let value = state
                        .trim()
                        .parse::<f64>()
                        .map_err(|_| Self::invalid_value())?;
                    Number::from_f64(value).map_or(Value::Null, Value::Number)
                }
            }
        };
        Ok(Self { at, value })
    }

    fn invalid_value() -> Fault {
        Fault::grafana_invalid(
            ErrorCode::GrafanaValueNotSupported,
            "Invalid DataPipe sample value",
        )
    }
}

pub struct ReadDatasource<R, H, D> {
    pub store: R,
    pub history: H,
    pub documents: D,
    pub maximum_days: u32,
}

impl<R: DashboardPanelStore + UnitIoStore + GrafanaAccounts, H: SampleHistory, D: DataPipeDocuments>
    ReadDatasource<R, H, D>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: DatasourceFilter,
        maximum: i32,
    ) -> Result<Vec<DatasourceSample>, ApplicationError> {
        let page = filter.page.validate(maximum)?;
        ensure_grafana_enabled(&self.store).await?;
        Authorization(agent).require(&[AgentType::GrafanaUnitIo])?;
        let Agent::GrafanaUnitIo { uuid, panel_uuid } = *agent else {
            unreachable!("Grafana datasource agent passed authorization");
        };
        let io = self
            .store
            .unit_io(uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        let assignment = self
            .store
            .panel_unit_io(uuid, panel_uuid)
            .await?
            .ok_or_else(|| {
                Fault::invalid(
                    ErrorCode::PanelsUnitIosNotFound,
                    "PanelsUnitIOs does not exist",
                )
            })?;
        require_active(&io)?;
        let config = self.documents.load(require_config(&io)?)?;
        let sample_filter = SampleFilter {
            start_aggregation: filter.start,
            end_aggregation: filter.end,
            relative_time: filter.relative_time,
            order: filter.order,
            ..SampleFilter::latest(uuid, config.policy())
        };
        let records =
            read_sample_rows(&self.history, &io, sample_filter, page, self.maximum_days).await?;
        records
            .into_iter()
            .map(|record| {
                DatasourceSample::from_record(
                    record,
                    config.input_type(),
                    assignment.is_forced_to_json,
                )
                .map_err(ApplicationError::from)
            })
            .collect()
    }
}
