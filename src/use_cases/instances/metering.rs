use std::collections::{BTreeMap, HashMap};
use std::future::Future;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, DurationRound, Timelike, Utc};
use serde::Serialize;
use uuid::Uuid;

use super::monitoring::InstanceResourceHistory;
use crate::entities::instances::monitoring::{InstanceResourceSample, TrafficPeriod};
use crate::use_cases::telemetry::resources::{ResourceMeter, WriteTraffic};

#[derive(Clone, Copy, Serialize)]
pub struct LoadSample {
    pub cpu_percent: f64,
    pub ram_percent: f64,
    pub network_rx_bytes_per_second: f64,
    pub network_tx_bytes_per_second: f64,
    pub forecast_bytes: f64,
    pub pg_used_bytes: u64,
    pub cc_used_bytes: u64,
}

#[derive(Clone, Copy, Default, Serialize)]
pub struct BillingLoad {
    pub cpu_percent: f64,
    pub ram_percent: f64,
    pub network_percent: f64,
    pub disk_percent: f64,
}

impl BillingLoad {
    const START: f64 = 70.0;
    const CEILING: f64 = 90.0;
    const MAX_MULTIPLIER: f64 = 32.0;

    pub fn multiplier(&self) -> f64 {
        let u = self
            .cpu_percent
            .max(self.ram_percent)
            .max(self.network_percent)
            .max(self.disk_percent);
        let x = ((u - Self::START) / (Self::CEILING - Self::START)).clamp(0.0, 1.0);
        Self::MAX_MULTIPLIER.powf(x * x)
    }

    fn average(samples: &[Minute]) -> Option<Self> {
        if samples.is_empty() {
            return None;
        }
        let mut total = Self::default();
        for row in samples {
            total.cpu_percent += row.load.cpu_percent;
            total.ram_percent += row.load.ram_percent;
            total.network_percent += row.load.network_percent;
            total.disk_percent += row.load.disk_percent;
        }
        let count = samples.len() as f64;
        Some(Self {
            cpu_percent: total.cpu_percent / count,
            ram_percent: total.ram_percent / count,
            network_percent: total.network_percent / count,
            disk_percent: total.disk_percent / count,
        })
    }
}

struct Minute {
    at: DateTime<Utc>,
    sample: LoadSample,
    load: BillingLoad,
}

impl Minute {
    const WINDOW: Duration = Duration::minutes(10);

    fn valid(sample: &InstanceResourceSample) -> bool {
        !sample.is_calibration
            && sample.pu_instance_network_speed_limit > 0
            && sample.pu_instance_network_monthly_traffic_limit > 0
            && (1..=31).contains(&sample.pu_instance_network_traffic_reset_day)
            && sample.pu_instance_pg_size_limit > 0
            && sample.pu_instance_cc_size_limit > 0
            && [
                sample.cpu_percent,
                sample.ram_percent,
                sample.network_rx_bytes_per_second,
                sample.network_tx_bytes_per_second,
            ]
            .iter()
            .all(|value| value.is_finite() && *value >= 0.0)
    }

    async fn read<H: InstanceResourceHistory>(
        history: &H,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<Self>> {
        let samples = history.samples(start, end).await?;
        let mut traffic = None;
        let mut minutes = Vec::with_capacity(samples.len());
        for sample in samples.iter().filter(|sample| Self::valid(sample)) {
            let at = sample.create_datetime;
            let period =
                TrafficPeriod::at(at, sample.pu_instance_network_traffic_reset_day.into())?;
            let speed = sample.network_rx_bytes_per_second + sample.network_tx_bytes_per_second;
            let (count, bytes) = match traffic {
                Some((since, count, bytes)) if since == period.start => (count, bytes),
                _ => {
                    history
                        .network_traffic(
                            period.start - Duration::minutes(1),
                            at - Duration::minutes(1),
                        )
                        .await?
                }
            };
            let count = count + 1;
            let bytes = bytes + speed * InstanceResourceSample::INTERVAL_SECONDS as f64;
            traffic = Some((period.start, count, bytes));
            let forecast_bytes = bytes
                / (count as f64 * InstanceResourceSample::INTERVAL_SECONDS as f64)
                * (period.end - period.start).as_seconds_f64();
            let load = BillingLoad {
                cpu_percent: sample.cpu_percent,
                ram_percent: sample.ram_percent,
                network_percent: 100.0
                    * (speed / sample.pu_instance_network_speed_limit as f64).max(
                        forecast_bytes / sample.pu_instance_network_monthly_traffic_limit as f64,
                    ),
                disk_percent: 100.0 * (sample.pg_used_bytes as f64 + sample.cc_used_bytes as f64)
                    / (sample.pu_instance_pg_size_limit as f64
                        + sample.pu_instance_cc_size_limit as f64),
            };
            if !load.network_percent.is_finite() {
                continue;
            }
            minutes.push(Minute {
                at,
                load,
                sample: LoadSample {
                    cpu_percent: sample.cpu_percent,
                    ram_percent: sample.ram_percent,
                    network_rx_bytes_per_second: sample.network_rx_bytes_per_second,
                    network_tx_bytes_per_second: sample.network_tx_bytes_per_second,
                    forecast_bytes,
                    pg_used_bytes: sample.pg_used_bytes,
                    cc_used_bytes: sample.cc_used_bytes,
                },
            });
        }
        Ok(minutes)
    }

    fn multipliers(minutes: &[Self], hour: DateTime<Utc>) -> [Option<f64>; 60] {
        let start = minutes.partition_point(|minute| minute.at < hour);
        let end = minutes.partition_point(|minute| minute.at < hour + Duration::hours(1));
        let mut multipliers = [None; 60];
        for index in start..end {
            let minute = &minutes[index];
            let earliest =
                minutes[..index].partition_point(|row| row.at <= minute.at - Minute::WINDOW);
            multipliers[minute.at.minute() as usize] =
                BillingLoad::average(&minutes[earliest..=index]).map(|load| load.multiplier());
        }
        multipliers
    }
}

#[derive(Serialize)]
pub struct PreviewHour {
    pub hour_utc: DateTime<Utc>,
    pub user_uuid: Uuid,
    pub weighted_messages: u64,
    pub stored_bytes: u64,
    pub multiplier: f64,
}

pub struct ReadLoad<H> {
    pub history: H,
}

impl<H: InstanceResourceHistory> ReadLoad<H> {
    async fn recent(&self, now: DateTime<Utc>) -> Result<Vec<Minute>> {
        let end = now.duration_trunc(Duration::minutes(1))? + Duration::minutes(1);
        Minute::read(&self.history, end - Minute::WINDOW, end).await
    }

    pub async fn execute(&self, now: DateTime<Utc>) -> Result<Option<BillingLoad>> {
        Ok(BillingLoad::average(&self.recent(now).await?))
    }

    pub async fn current_multiplier(&self, now: DateTime<Utc>) -> Result<Option<f64>> {
        let samples = self.recent(now).await?;
        if samples
            .last()
            .is_none_or(|s| s.at != now.duration_trunc(Duration::minutes(1)).unwrap_or(now))
        {
            return Ok(None);
        }
        Ok(BillingLoad::average(&samples).map(|load| load.multiplier()))
    }

    pub async fn samples(&self, now: DateTime<Utc>) -> Result<Vec<LoadSample>> {
        Ok(self
            .recent(now)
            .await?
            .into_iter()
            .map(|minute| minute.sample)
            .collect())
    }
}

impl<H: MeteredHistory> ReadLoad<H> {
    pub async fn preview(&self, now: DateTime<Utc>) -> Result<Vec<PreviewHour>> {
        let end = now.duration_trunc(Duration::days(1))?;
        let start = end - Duration::days(1);
        let usage = self.history.day_usage(start, end).await?;
        if usage.is_empty() {
            return Ok(Vec::new());
        }
        let minutes = Minute::read(
            &self.history,
            start - Minute::WINDOW + Duration::minutes(1),
            end,
        )
        .await?;
        let mut by_hour = HashMap::new();
        Ok(usage
            .into_iter()
            .map(|(hour_utc, user)| {
                let multiplier = *by_hour.entry(hour_utc).or_insert_with(|| {
                    let minutes = Minute::multipliers(&minutes, hour_utc);
                    let count = minutes.iter().flatten().count();
                    minutes.iter().flatten().sum::<f64>() / count.max(1) as f64
                });
                PreviewHour {
                    hour_utc,
                    user_uuid: user.user_uuid,
                    weighted_messages: user.weighted_messages,
                    stored_bytes: user.stored_bytes,
                    multiplier,
                }
            })
            .collect())
    }
}

pub struct IoStorage {
    pub unit_io_uuid: Uuid,
    pub user_uuid: Uuid,
    pub stored_bytes: u64,
}

pub trait MeteredUnits: Send + Sync {
    fn resource_meter(&self) -> &ResourceMeter;
    fn io_storage(&self, end: DateTime<Utc>)
    -> impl Future<Output = Result<Vec<IoStorage>>> + Send;
}

pub trait MeteredHistory: InstanceResourceHistory + WriteTraffic {
    fn storage_snapshot(
        &self,
        start: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<IoStorage>>> + Send;
    fn day_usage(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<(DateTime<Utc>, UserUsage)>>> + Send;
    fn stored_samples(
        &self,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<HashMap<Uuid, u64>>> + Send;
    fn save_storage_snapshot(
        &self,
        start: DateTime<Utc>,
        rows: &[IoStorage],
    ) -> impl Future<Output = Result<()>> + Send;
    fn messages(
        &self,
        start: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<(Uuid, u64)>>> + Send;
}

pub struct UserUsage {
    pub user_uuid: Uuid,
    pub weighted_messages: u64,
    pub stored_bytes: u64,
}

pub struct HourUsage {
    pub minute_multipliers: [Option<f64>; 60],
    pub users: Vec<UserUsage>,
}

pub struct MeterHour<S, H> {
    pub store: S,
    pub history: H,
}

impl<S: MeteredUnits, H: MeteredHistory> MeterHour<S, H> {
    async fn snapshot(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<Vec<IoStorage>> {
        let snapshot = self.history.storage_snapshot(start).await?;
        if !snapshot.is_empty() {
            return Ok(snapshot);
        }
        let (mut units, stored) =
            tokio::try_join!(self.store.io_storage(end), self.history.stored_samples(end))?;
        for unit in &mut units {
            if let Some(size) = stored.get(&unit.unit_io_uuid) {
                unit.stored_bytes = unit
                    .stored_bytes
                    .checked_add(*size)
                    .context("UnitIO storage overflow")?;
            }
        }
        if !units.is_empty() {
            self.history.save_storage_snapshot(start, &units).await?;
        }
        Ok(units)
    }

    pub async fn execute(&self, hour_utc: DateTime<Utc>) -> Result<HourUsage> {
        ensure!(
            hour_utc.duration_trunc(Duration::hours(1))? == hour_utc,
            "Expected UTC hour boundary"
        );
        let end = hour_utc + Duration::hours(1);
        let meter = self.store.resource_meter();
        meter.flush_data_pipe().await?;
        meter.flush(&self.history).await?;
        let snapshots = self.snapshot(hour_utc, end).await?;
        let messages = self.history.messages(hour_utc).await?;
        let mut users = BTreeMap::new();
        for (user_uuid, weighted_messages) in messages {
            users.insert(
                user_uuid,
                UserUsage {
                    user_uuid,
                    weighted_messages,
                    stored_bytes: 0,
                },
            );
        }
        for snapshot in snapshots {
            let user = users.entry(snapshot.user_uuid).or_insert(UserUsage {
                user_uuid: snapshot.user_uuid,
                stored_bytes: 0,
                weighted_messages: 0,
            });
            user.stored_bytes = user
                .stored_bytes
                .checked_add(snapshot.stored_bytes)
                .context("User storage overflow")?;
        }
        let start = hour_utc - Minute::WINDOW + Duration::minutes(1);
        let minutes = Minute::read(&self.history, start, end).await?;
        let minute_multipliers = Minute::multipliers(&minutes, hour_utc);
        Ok(HourUsage {
            minute_multipliers,
            users: users.into_values().collect(),
        })
    }
}
