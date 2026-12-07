use chrono::{DateTime, NaiveDateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::entities::devices::{payload::Rejection, topics::Direction};

pub struct LogOutput;

impl LogOutput {
    pub const TOPIC: &str = "log";
    const CREATED: &str = "create_datetime";

    pub fn matches(direction: Direction, topic: &str) -> bool {
        direction == Direction::Output && topic == Self::TOPIC
    }

    pub fn validate_times(batch: &[Value]) -> Result<(), Rejection> {
        for (index, entry) in batch.iter().enumerate() {
            if let Some(time) = entry.get(Self::CREATED).and_then(Value::as_str)
                && !time.is_empty()
                && Self::parse_time(time).is_none()
            {
                return Err(Rejection(format!(
                    "log item {index}: invalid create_datetime"
                )));
            }
        }
        Ok(())
    }

    fn parse_time(text: &str) -> Option<DateTime<Utc>> {
        let text = text.replacen(' ', "T", 1);
        DateTime::parse_from_rfc3339(&text)
            .map(|at| at.to_utc())
            .ok()
            .or_else(|| {
                NaiveDateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f")
                    .ok()
                    .map(|at| at.and_utc())
            })
    }
}

#[derive(Deserialize)]
struct LogEntry {
    level: LogLevel,
    text: String,
    create_datetime: Option<String>,
}

#[derive(Debug)]
pub struct UnitLog {
    pub uuid: Uuid,
    pub unit_uuid: Uuid,
    pub level: LogLevel,
    pub text: String,
    pub at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
}

pub struct LogTopic {
    pub unit_uuid: Uuid,
    pub unit_io_uuid: Uuid,
    pub samples: LogSamples,
}

pub enum LogSamples {
    TimeWindow,
    NRecords,
    LastValue { state: String, at: DateTime<Utc> },
}

impl LogTopic {
    pub fn last_logs(&self) -> Vec<UnitLog> {
        let LogSamples::LastValue { state, at } = &self.samples else {
            return Vec::new();
        };
        let batch = serde_json::from_str::<Vec<Value>>(state).unwrap_or_default();
        let seed = Uuid::new_v5(&self.unit_io_uuid, state.as_bytes());
        let unit_uuid = self.unit_uuid;
        let received_at = *at;
        batch
            .into_iter()
            .enumerate()
            .filter_map(|(index, entry)| {
                let entry = LogEntry::deserialize(entry).ok()?;
                let key = format!("{}:{index}", received_at.timestamp_millis());
                Some(UnitLog {
                    uuid: Uuid::new_v5(&seed, key.as_bytes()),
                    unit_uuid,
                    level: entry.level,
                    text: entry.text,
                    at: entry
                        .create_datetime
                        .as_deref()
                        .and_then(LogOutput::parse_time)
                        .unwrap_or(received_at),
                    expires_at: None,
                })
            })
            .collect()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum LogLevel {
    Debug,
    Info,
    Warning,
    Error,
    Critical,
}

impl LogLevel {
    pub const ALL: [Self; 5] = [
        Self::Debug,
        Self::Info,
        Self::Warning,
        Self::Error,
        Self::Critical,
    ];
    pub const ERRORS: [Self; 2] = [Self::Error, Self::Critical];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Debug => "Debug",
            Self::Info => "Info",
            Self::Warning => "Warning",
            Self::Error => "Error",
            Self::Critical => "Critical",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|level| level.as_wire() == value)
    }
}
