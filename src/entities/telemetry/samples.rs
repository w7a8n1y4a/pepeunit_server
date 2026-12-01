use chrono::{FixedOffset, NaiveDateTime};
use uuid::Uuid;

use super::data_pipe::{Aggregation, ValueType};

pub struct SampleTime {
    pub local: NaiveDateTime,
    pub offset: Option<FixedOffset>,
}

pub struct StoredState {
    pub unit_io_uuid: Uuid,
    pub state: String,
    pub kind: ValueType,
    pub created: NaiveDateTime,
    pub size: u32,
}

pub enum StoredSample {
    LastValue {
        unit_io_uuid: Uuid,
        state: String,
        updated: NaiveDateTime,
    },
    NRecords {
        record: StoredState,
        max_count: u32,
    },
    TimeWindow {
        record: StoredState,
        expiration: NaiveDateTime,
    },
    Aggregation {
        unit_io_uuid: Uuid,
        state: f64,
        kind: Aggregation,
        time_window_size: u32,
        created: NaiveDateTime,
        start: NaiveDateTime,
        end: NaiveDateTime,
    },
}
