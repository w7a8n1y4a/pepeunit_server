use std::future::Future;

use anyhow::{Context, Result};
use chrono::{Months, NaiveDateTime, TimeDelta, Utc};
use num_bigint::BigInt;
use num_traits::ToPrimitive;
use uuid::Uuid;

use super::pipe_documents::require_data_pipe;
use crate::entities::devices::topics::UnitIo;
use crate::entities::identity::permissions::{DeviceResource, ResourceOwners};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::{
    data_pipe::Policy,
    samples::{SampleTime, StoredSample},
};
use crate::use_cases::devices::{
    unit::{UnitOwners, check_device_ownership},
    unit_io::{UnitIoStore, unit_io_not_found},
};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged, SortOrder};

pub(crate) const CHART_POINT_BYTES: usize = 4096;

pub struct SampleFilter {
    pub uuid: Uuid,
    pub policy: Policy,
    pub search: Option<String>,
    pub aggregation_types: Vec<String>,
    pub time_window_size: Option<BigInt>,
    pub start_aggregation: Option<SampleTime>,
    pub end_aggregation: Option<SampleTime>,
    pub created_from: Option<SampleTime>,
    pub created_until: Option<SampleTime>,
    pub relative_time: Option<String>,
    pub order: SortOrder,
}

impl SampleFilter {
    pub fn latest(uuid: Uuid, policy: Policy) -> Self {
        use crate::entities::telemetry::data_pipe::Aggregation;
        Self {
            uuid,
            policy,
            search: None,
            aggregation_types: Aggregation::ALL
                .map(Aggregation::as_wire)
                .map(str::to_owned)
                .into(),
            time_window_size: None,
            start_aggregation: None,
            end_aggregation: None,
            created_from: None,
            created_until: None,
            relative_time: None,
            order: SortOrder::Descending,
        }
    }

    fn cutoff(&self, maximum_days: u32) -> Result<NaiveDateTime, ApplicationError> {
        let now = Utc::now().naive_utc();
        let end = self
            .created_until
            .as_ref()
            .or(self.end_aggregation.as_ref())
            .map(|time| {
                time.utc()
                    .context("History end is outside the supported range")
            })
            .transpose()?
            .unwrap_or(now)
            .min(now);
        let floor = end
            .checked_sub_signed(TimeDelta::days(i64::from(maximum_days)))
            .context("History window is outside the supported range")?;
        let cutoff = self
            .relative_time
            .as_deref()
            .filter(|time| !time.is_empty())
            .map(|time| RelativeTime::cutoff(time, now))
            .transpose()?;
        Ok(cutoff.map_or(floor, |cutoff| cutoff.max(floor)))
    }
}

pub trait SampleUnits: UnitIoStore + UnitOwners {
    fn data_pipe_enabled(&self) -> impl Future<Output = Result<bool>> + Send;
}

pub trait SampleHistory: Send + Sync {
    fn list_samples(
        &self,
        filter: SampleFilter,
        cutoff: Option<NaiveDateTime>,
        page: Page,
    ) -> impl Future<Output = Result<Paged<StoredSample>>> + Send;
    fn list_sample_rows(
        &self,
        filter: SampleFilter,
        cutoff: Option<NaiveDateTime>,
        page: Page,
    ) -> impl Future<Output = Result<Vec<StoredSample>>> + Send;
    fn list_chart_sample_rows(
        &self,
        filter: SampleFilter,
        cutoff: NaiveDateTime,
        maximum: i32,
    ) -> impl Future<Output = Result<(Vec<StoredSample>, bool)>> + Send;
    fn clear_samples(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
}

pub struct ReadDataPipeSamples<U, H> {
    pub units: U,
    pub history: H,
    pub maximum_days: u32,
}

pub struct ClearDataPipeSamples<U, H> {
    pub units: U,
    pub history: H,
}

impl<U: SampleUnits, H: SampleHistory> ReadDataPipeSamples<U, H> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: SampleFilter,
        pagination: PageRequest,
        maximum: i32,
    ) -> Result<Paged<StoredSample>, ApplicationError> {
        let page = pagination.validate(maximum)?;
        let unit_io = sample_owner(
            &self.units,
            agent,
            filter.uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        if filter.policy == Policy::LastValue {
            let items = last_value(&unit_io);
            return Ok(Paged {
                total_count: items.len() as i64,
                items,
            });
        }
        let cutoff = filter.cutoff(self.maximum_days)?;
        Ok(self
            .history
            .list_samples(filter, Some(cutoff), page)
            .await?)
    }
}

pub(crate) async fn read_sample_rows(
    history: &impl SampleHistory,
    unit_io: &UnitIo,
    filter: SampleFilter,
    page: Page,
    maximum_days: u32,
) -> Result<Vec<StoredSample>, ApplicationError> {
    if filter.policy == Policy::LastValue {
        return Ok(last_value(unit_io));
    }
    let cutoff = filter.cutoff(maximum_days)?;
    Ok(history.list_sample_rows(filter, Some(cutoff), page).await?)
}

pub(crate) async fn read_chart_sample_rows(
    history: &impl SampleHistory,
    unit_io: &UnitIo,
    filter: SampleFilter,
    maximum_days: u32,
    maximum: i32,
) -> Result<(Vec<StoredSample>, bool), ApplicationError> {
    if filter.policy == Policy::LastValue {
        return Ok((last_value(unit_io), false));
    }
    let cutoff = filter.cutoff(maximum_days)?;
    Ok(history
        .list_chart_sample_rows(filter, cutoff, maximum)
        .await?)
}

fn last_value(unit_io: &UnitIo) -> Vec<StoredSample> {
    unit_io
        .state
        .as_ref()
        .map(|state| StoredSample::LastValue {
            unit_io_uuid: unit_io.uuid,
            state: state.clone(),
            updated: unit_io.last_update_datetime,
        })
        .into_iter()
        .collect()
}

impl<U: SampleUnits, H: SampleHistory> ClearDataPipeSamples<U, H> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        sample_owner(&self.units, agent, uuid, &[AgentType::User]).await?;
        self.history.clear_samples(uuid).await?;
        Ok(())
    }
}

pub(super) async fn sample_owner(
    units: &impl SampleUnits,
    agent: &Agent,
    uuid: Uuid,
    allowed: &[AgentType],
) -> Result<UnitIo, ApplicationError> {
    require_data_pipe(units).await?;
    Authorization(agent).require(allowed)?;
    let unit_io = units.unit_io(uuid).await?.ok_or_else(unit_io_not_found)?;
    check_device_ownership(
        units,
        agent,
        DeviceResource::UnitIo(uuid),
        ResourceOwners {
            creator: unit_io.creator_uuid,
            unit: unit_io.unit_uuid,
        },
    )
    .await?;
    Ok(unit_io)
}

enum RelativeTime {
    Seconds,
    Minutes,
    Hours,
    Days,
    Months,
    Years,
}

impl RelativeTime {
    fn cutoff(value: &str, now: NaiveDateTime) -> Result<NaiveDateTime, ApplicationError> {
        let (unit, count) = Self::parse(value).ok_or_else(|| {
            Fault::data_pipe_invalid(
                ErrorCode::DatapipeRelativeTimeInvalid,
                format!("Unknown interval: {value}"),
            )
        })?;
        let count = count
            .to_i64()
            .context("DataPipe relative time exceeds the supported range")?;
        let cutoff = match unit {
            Self::Seconds => {
                TimeDelta::try_seconds(count).and_then(|delta| now.checked_sub_signed(delta))
            }
            Self::Minutes => {
                TimeDelta::try_minutes(count).and_then(|delta| now.checked_sub_signed(delta))
            }
            Self::Hours => {
                TimeDelta::try_hours(count).and_then(|delta| now.checked_sub_signed(delta))
            }
            Self::Days => {
                TimeDelta::try_days(count).and_then(|delta| now.checked_sub_signed(delta))
            }
            Self::Months => Self::subtract_months(now, count),
            Self::Years => count
                .checked_mul(12)
                .and_then(|months| Self::subtract_months(now, months)),
        };
        Ok(cutoff.context("DataPipe relative time exceeds the supported range")?)
    }

    fn parse(value: &str) -> Option<(Self, BigInt)> {
        let (index, unit) = value.char_indices().next_back()?;
        let unit = match unit {
            's' => Self::Seconds,
            'm' => Self::Minutes,
            'h' => Self::Hours,
            'd' => Self::Days,
            'M' => Self::Months,
            'y' => Self::Years,
            _ => return None,
        };
        let count = value[..index].trim();
        let digits = count.strip_prefix(['+', '-']).unwrap_or(count);
        if digits
            .split('_')
            .any(|part| part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()))
        {
            return None;
        }
        Some((unit, count.parse().ok()?))
    }

    fn subtract_months(now: NaiveDateTime, count: i64) -> Option<NaiveDateTime> {
        let months = Months::new(count.unsigned_abs().try_into().ok()?);
        if count >= 0 {
            now.checked_sub_months(months)
        } else {
            now.checked_add_months(months)
        }
    }
}
