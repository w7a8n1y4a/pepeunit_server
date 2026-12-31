use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::OperationStatus;
use crate::entities::instances::RuntimePublicSettings;

#[derive(Clone, Copy)]
pub(crate) struct CalibrationLimits {
    pub queue: usize,
    pub window: usize,
    pub routes: usize,
    pub rate: u64,
}

impl CalibrationLimits {
    const SERVER_CLIENTS: usize = 3;
    pub const MAX_RATE: u64 = 1_000_000;

    fn per_second(value: &str) -> Option<u64> {
        let (count, period) = value.split_once('/').unwrap_or((value, "s"));
        let seconds = match period {
            "s" => 1,
            "m" => 60,
            "h" => 3600,
            _ => return None,
        };
        let rate = count.parse::<u64>().ok()? / seconds;
        (rate > 0).then_some(rate)
    }

    pub fn from_settings(settings: &RuntimePublicSettings) -> Option<Self> {
        if settings.pu_mqtt_max_qos < 1 {
            return None;
        }
        Self::new(
            settings.pu_mqtt_max_len_message_queue.try_into().ok()?,
            settings.pu_mqtt_max_clients.try_into().ok()?,
            &settings.pu_mqtt_max_client_connection_rate,
            &settings.pu_mqtt_client_max_messages_rate,
        )
    }

    pub(crate) fn new(
        queue: usize,
        clients: usize,
        connections: &str,
        messages: &str,
    ) -> Option<Self> {
        let inflight = usize::from(RuntimePublicSettings::MQTT_MAX_INFLIGHT);
        let window = (queue + inflight) / 2;
        let routes = clients
            .saturating_sub(Self::SERVER_CLIENTS)
            .min(Self::per_second(connections)? as usize)
            .min(inflight / 2);
        let rate = Self::per_second(messages)?.min(Self::MAX_RATE);
        (routes > 0 && queue > 0).then_some(Self {
            queue,
            window,
            routes,
            rate,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum StopReason {
    #[error("CPU usage exceeded the target")]
    Cpu,
    #[error("RAM usage exceeded the target")]
    Ram,
    #[error("Network usage exceeded the target")]
    Network,
    #[error("The message loop fell behind the target rate")]
    MqttDelivery,
    #[error("UnitIO did not confirm all messages in time")]
    ProcessingTimeout,
    #[error("DataPipe did not confirm all calibration writes in time")]
    DatapipeTimeout,
    #[error("All test rates passed")]
    MaxRate,
    #[error("Calibration interrupted")]
    Interrupted,
    #[error("Could not read instance resource limits")]
    Limits,
    #[error("Could not measure CPU, memory or network usage")]
    Measurement,
    #[error("Could not start the calibration worker")]
    Launch,
    #[error("The calibration worker could not complete the MQTT test")]
    Mqtt,
    #[error("The MQTT test timed out")]
    MqttTimeout,
    #[error("DataPipe could not save calibration messages")]
    Datapipe,
    #[error("Could not save the calibration result")]
    Save,
    #[error("Calibration failed")]
    Unknown,
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub struct CalibrationStep {
    pub messages_per_second: u64,
    pub expected_messages: u64,
    pub processed_messages: u64,
    pub delivered_messages: u64,
    pub stored_messages: u64,
    pub mqtt_window: Option<usize>,
    pub mqtt_elapsed_ms: Option<u64>,
    pub mqtt_broker_sent_per_second: Option<f64>,
    pub mqtt_sent_messages: Option<u64>,
    pub mqtt_received_messages: Option<u64>,
    pub mqtt_queue_full_drops: Option<u64>,
    pub mqtt_quota_drops: Option<u64>,
    pub routing_samples: Option<u64>,
    pub queue_p95_upper_micros: Option<u64>,
    pub publish_p95_upper_micros: Option<u64>,
    pub mqtt_max_lag_ms: Option<u64>,
    pub datapipe_wait_ms: Option<u64>,
    pub duration_ms: u64,
    pub cpu_percent: Option<f64>,
    pub ram_percent: Option<f64>,
    pub network_percent: Option<f64>,
    pub network_bytes_per_second: Option<f64>,
    pub stop_reason: Option<StopReason>,
}

impl CalibrationStep {
    pub fn resource_limit(&self, target: f64) -> Option<StopReason> {
        [
            (self.cpu_percent, StopReason::Cpu),
            (self.ram_percent, StopReason::Ram),
            (self.network_percent, StopReason::Network),
        ]
        .into_iter()
        .filter_map(|(usage, reason)| usage.filter(|v| *v > target).map(|v| (v, reason)))
        .max_by(|a, b| a.0.total_cmp(&b.0))
        .map(|(_, reason)| reason)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CalibrationReport {
    pub ops_per_second: Option<i64>,
    pub stop_reason: Option<StopReason>,
    pub resource_limit_percent: f64,
    pub network_limit_bytes_per_second: Option<u64>,
    #[serde(default = "CalibrationReport::single_route")]
    pub route_count: usize,
    pub mqtt_queue_limit: Option<usize>,
    pub mqtt_window: Option<usize>,
    pub mqtt_rate_limit: Option<u64>,
    pub step_seconds: u64,
    pub steps: Vec<CalibrationStep>,
}

impl Default for CalibrationReport {
    fn default() -> Self {
        Self {
            ops_per_second: None,
            stop_reason: None,
            resource_limit_percent: Self::TARGET,
            network_limit_bytes_per_second: None,
            route_count: Self::single_route(),
            mqtt_queue_limit: None,
            mqtt_window: None,
            mqtt_rate_limit: None,
            step_seconds: Self::SECONDS,
            steps: Vec::new(),
        }
    }
}

impl CalibrationReport {
    const START_RATE: u64 = 1000;
    const RESOLUTION: u64 = 40;
    pub const TARGET: f64 = 70.;
    pub const SECONDS: u64 = 5;

    fn single_route() -> usize {
        1
    }

    fn best_rate(&self) -> Option<u64> {
        self.steps
            .iter()
            .filter(|step| step.stop_reason.is_none())
            .map(|step| step.messages_per_second)
            .max()
    }

    pub(crate) fn next_attempt(
        &self,
        limits: CalibrationLimits,
    ) -> Result<(u64, usize), StopReason> {
        let last = self.steps.last();
        let window = last
            .and_then(|step| step.mqtt_window)
            .unwrap_or(limits.window);
        if let Some(last) = last
            && window == limits.window
            && matches!(
                last.stop_reason,
                Some(StopReason::MqttDelivery | StopReason::ProcessingTimeout)
            )
            && last.mqtt_queue_full_drops.is_some_and(|drops| drops > 0)
        {
            let reduced = (window / 2).min(usize::from(RuntimePublicSettings::MQTT_MAX_INFLIGHT));
            return Ok((last.messages_per_second, reduced));
        }
        self.next_rate(limits.rate).map(|rate| (rate, window))
    }

    fn next_rate(&self, ceiling: u64) -> Result<u64, StopReason> {
        let stable = self.best_rate().unwrap_or(0);
        if stable >= ceiling {
            return Err(StopReason::MaxRate);
        }
        let upper = self
            .steps
            .iter()
            .rev()
            .filter(|step| step.messages_per_second > stable)
            .filter_map(|step| Some((step.messages_per_second, step.stop_reason?)))
            .min_by_key(|(rate, _)| *rate);
        match upper {
            None if stable == 0 => Ok(Self::START_RATE.min(ceiling)),
            None => Ok((stable * 2).min(ceiling)),
            Some((limit, reason)) if limit <= stable + (stable / Self::RESOLUTION).max(1) => {
                Err(reason)
            }
            Some((limit, _)) if stable == 0 => Ok((limit / 4).max(1)),
            Some((limit, _)) => Ok(stable.midpoint(limit)),
        }
    }

    pub fn finish(&mut self, reason: StopReason) {
        self.stop_reason = Some(reason);
        self.ops_per_second = match reason {
            StopReason::Cpu
            | StopReason::Ram
            | StopReason::Network
            | StopReason::MqttDelivery
            | StopReason::ProcessingTimeout
            | StopReason::DatapipeTimeout
            | StopReason::MaxRate => self.best_rate().map(|rate| (rate * 2) as i64),
            _ => None,
        };
    }

    pub fn notification(&self) -> Result<String, String> {
        let reason = self.stop_reason.unwrap_or(StopReason::Unknown);
        match self.ops_per_second {
            Some(q) => Ok(format!("Q = {q} UnitIO/s. {reason}.")),
            None => Err(format!("{reason}. Calibration value unchanged.")),
        }
    }
}

#[derive(Clone, Serialize)]
pub struct CalibrationRun {
    pub operation_uuid: Uuid,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
    pub status: OperationStatus,
    #[serde(flatten)]
    pub report: CalibrationReport,
}

#[derive(Serialize)]
pub struct CalibrationHistory {
    pub is_calibrating: bool,
    pub calibrated_ops_per_second: Option<i64>,
    pub calibrated_at: Option<DateTime<Utc>>,
    pub runs: Vec<CalibrationRun>,
}

impl CalibrationHistory {
    pub const LIMIT: usize = 10;

    pub fn include_active(&mut self, active: &CalibrationRun) {
        if !self
            .runs
            .iter()
            .any(|run| run.operation_uuid == active.operation_uuid)
        {
            self.runs.insert(0, active.clone());
            self.runs.truncate(Self::LIMIT);
            self.is_calibrating = true;
        }
    }
}
