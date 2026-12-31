use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Datelike, Months, NaiveDate, Utc};
use num_bigint::BigInt;
use serde::{Deserialize, Serialize};

#[derive(Default, Serialize)]
pub struct InstanceResourceSample {
    pub create_datetime: DateTime<Utc>,
    pub cpu_percent: f64,
    pub ram_percent: f64,
    pub network_width_percent: f64,
    pub pu_instance_network_speed_limit: u64,
    pub pg_disk_percent: f64,
    pub cc_disk_percent: f64,
    pub network_rx_bytes_per_second: f64,
    pub network_tx_bytes_per_second: f64,
    pub pu_instance_network_monthly_traffic_limit: u64,
    pub pu_instance_network_traffic_reset_day: u8,
    pub pg_used_bytes: u64,
    pub cc_used_bytes: u64,
    pub pu_instance_pg_size_limit: u64,
    pub pu_instance_cc_size_limit: u64,
    pub is_calibration: bool,
}

#[derive(Serialize)]
pub struct InstanceStorageUsage {
    pub postgres: DatabaseStorageUsage,
    pub clickhouse: DatabaseStorageUsage,
}

#[derive(Serialize)]
pub struct DatabaseStorageUsage {
    pub used_bytes: u64,
    pub limit_bytes: u64,
}

#[derive(Clone, Copy, Deserialize, Eq, Hash, PartialEq, Serialize, strum::AsRefStr)]
pub enum ResourceMetric {
    #[serde(rename = "CPU")]
    #[strum(serialize = "CPU")]
    Cpu,
    #[serde(rename = "RAM")]
    #[strum(serialize = "RAM")]
    Ram,
    #[serde(rename = "Network speed")]
    #[strum(serialize = "Network speed")]
    Network,
    #[serde(rename = "PostgreSQL")]
    #[strum(serialize = "PostgreSQL")]
    Postgres,
    #[serde(rename = "ClickHouse")]
    ClickHouse,
    #[serde(rename = "Monthly traffic")]
    #[strum(serialize = "Monthly traffic")]
    MonthlyTraffic,
}

impl InstanceResourceSample {
    pub const INTERVAL_SECONDS: i64 = 60;
}

pub struct TrafficLimits {
    pub reset_day: u32,
    pub monthly_bytes: i64,
}

pub struct TrafficPeriod {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

pub struct InstanceNetworkTraffic {
    pub period: TrafficPeriod,
    pub sampled_minutes: u64,
    pub elapsed_minutes: i64,
    pub estimated_bytes: BigInt,
    pub limit_bytes: i64,
    pub limit_percent: f64,
}

impl TrafficPeriod {
    pub fn at(now: DateTime<Utc>, reset_day: u32) -> Result<Self> {
        ensure!(
            (1..=31).contains(&reset_day),
            "Invalid monthly traffic reset day"
        );
        let month = now
            .date_naive()
            .with_day(1)
            .context("Invalid traffic period month")?;
        let start = Self::boundary(month, reset_day)?;
        let (start, end) = if now < start {
            let previous = month
                .checked_sub_months(Months::new(1))
                .context("Invalid previous month")?;
            (Self::boundary(previous, reset_day)?, start)
        } else {
            let next = month
                .checked_add_months(Months::new(1))
                .context("Invalid next month")?;
            (start, Self::boundary(next, reset_day)?)
        };
        Ok(Self { start, end })
    }

    fn boundary(month: NaiveDate, reset_day: u32) -> Result<DateTime<Utc>> {
        let last = month
            .checked_add_months(Months::new(1))
            .and_then(|next| next.pred_opt())
            .context("Invalid month boundary")?;
        let date = month
            .with_day(reset_day.min(last.day()))
            .context("Invalid reset day")?;
        Ok(date
            .and_hms_opt(0, 0, 0)
            .context("Invalid traffic reset time")?
            .and_utc())
    }
}
