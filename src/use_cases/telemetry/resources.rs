use std::collections::HashMap;
use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::identity::Agent;
use crate::use_cases::devices::unit_io::{ReadUnitIo, UnitIoStore};
use crate::use_cases::errors::ApplicationError;

pub struct ResourceHistory {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

pub struct UnitIoTraffic {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub requests_per_second: f64,
    pub bytes_per_second: f64,
    pub data_pipe_bytes: u64,
}

pub trait TrafficHistory: Send + Sync {
    fn list(
        &self,
        uuid: Uuid,
        at: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<ResourceHistory>>> + Send;
}

pub struct ReadUnitIoTraffic<P, H> {
    pub unit_io: ReadUnitIo<P>,
    pub history: H,
}

impl<P: UnitIoStore, H: TrafficHistory> ReadUnitIoTraffic<P, H> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<Vec<UnitIoTraffic>, ApplicationError> {
        let unit_io = self.unit_io.execute(agent, uuid).await?;
        let now = Utc::now();
        let samples = self.history.list(unit_io.uuid, now).await?;
        Ok(samples
            .into_iter()
            .map(|row| UnitIoTraffic::from_window(row, now))
            .collect())
    }
}

impl UnitIoTraffic {
    fn from_window(row: ResourceHistory, now: DateTime<Utc>) -> Self {
        let elapsed = (now.min(row.end) - row.start).as_seconds_f64();
        let per_second = |total: u64| {
            if elapsed > 0.0 {
                total as f64 / elapsed
            } else {
                0.0
            }
        };
        Self {
            start: row.start,
            end: row.end,
            requests_per_second: per_second(row.requests),
            bytes_per_second: per_second(row.bytes),
            data_pipe_bytes: row.data_pipe_bytes,
        }
    }
}

#[derive(Debug)]
pub struct ResourceIncrement {
    pub unit_io_uuid: Uuid,
    pub at: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

impl ResourceIncrement {
    pub(crate) const DATA_PIPE_SAMPLE_BYTES: u64 = 34;
}

#[derive(Debug, Clone, Copy)]
pub struct ResourceWindow {
    pub unit_io_uuid: Uuid,
    pub start: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

pub trait RecordTraffic: Send + Sync {
    fn record(&self, increment: ResourceIncrement);
}

pub struct ResourceBatch {
    pub token: Uuid,
    pub windows: Vec<ResourceWindow>,
}

#[derive(Default)]
pub struct ResourceWindows {
    windows: HashMap<(Uuid, DateTime<Utc>), ResourceWindow>,
    increments: usize,
}

impl ResourceWindows {
    const SECONDS_PER_HOUR: i64 = 3600;

    pub fn add(&mut self, increment: ResourceIncrement) {
        let at = increment.at.timestamp();
        let start = DateTime::from_timestamp(at - at.rem_euclid(Self::SECONDS_PER_HOUR), 0)
            .unwrap_or(increment.at);
        let key = (increment.unit_io_uuid, start);
        let window = self.windows.entry(key).or_insert(ResourceWindow {
            unit_io_uuid: increment.unit_io_uuid,
            start,
            requests: 0,
            bytes: 0,
            data_pipe_bytes: 0,
        });
        window.requests += increment.requests;
        window.bytes += increment.bytes;
        window.data_pipe_bytes += increment.data_pipe_bytes;
        self.increments += 1;
    }

    pub fn ready(&self, limit: usize) -> bool {
        self.increments >= limit
    }

    pub fn take(&mut self) -> Option<ResourceBatch> {
        if self.windows.is_empty() {
            return None;
        }
        self.increments = 0;
        let windows = self.windows.drain().map(|(_, window)| window).collect();
        Some(ResourceBatch {
            token: Uuid::new_v4(),
            windows,
        })
    }
}
