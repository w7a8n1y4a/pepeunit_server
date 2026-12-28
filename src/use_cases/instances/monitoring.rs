use std::{
    future::Future,
    sync::Mutex,
    time::{Duration as ClockDuration, Instant},
};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, Timelike, Utc};
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{FromPrimitive, ToPrimitive};

use super::manage::settings_not_found;
use crate::entities::identity::{Agent, UserRole};
use crate::entities::instances::PublicMetrics;
use crate::entities::instances::monitoring::{
    DatabaseStorageUsage, InstanceNetworkTraffic, InstanceResourceSample, InstanceStorageUsage,
    TrafficLimits, TrafficPeriod,
};
use crate::entities::instances::settings::InstanceSettings;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::instances::PublicationStore;

use self::collection::{DatabaseSize, ResourceQuotasStore};

pub trait InstanceSettingsStore: Send + Sync {
    fn settings(&self) -> impl Future<Output = Result<Option<InstanceSettings>>> + Send;
    fn traffic_limits(&self) -> impl Future<Output = Result<TrafficLimits>> + Send;
}

pub trait InstanceResourceHistory: Send + Sync {
    fn samples(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<InstanceResourceSample>>> + Send;
    fn network_traffic(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<(u64, f64)>> + Send;
}

pub struct ReadInstanceSettings<R>(pub R);

pub trait InstanceMetricCounts: PublicationStore {
    fn total_metrics(&self) -> impl Future<Output = Result<PublicMetrics>> + Send;
}

pub struct ReadInstanceMetrics<R> {
    store: R,
    cache: Mutex<[Option<(Instant, PublicMetrics)>; 2]>,
}

impl<R: InstanceMetricCounts> ReadInstanceMetrics<R> {
    const CACHE_TTL: ClockDuration = ClockDuration::from_secs(600);

    pub fn new(store: R) -> Self {
        Self {
            store,
            cache: Mutex::new([None; 2]),
        }
    }

    pub async fn execute(&self, public_only: bool) -> Result<PublicMetrics> {
        let key = usize::from(public_only);
        if let Some((created, metrics)) =
            self.cache.lock().unwrap_or_else(|error| error.into_inner())[key]
            && created.elapsed() < Self::CACHE_TTL
        {
            return Ok(metrics);
        }
        let metrics = if public_only {
            self.store.public_metrics().await?
        } else {
            self.store.total_metrics().await?
        };
        self.cache.lock().unwrap_or_else(|error| error.into_inner())[key] =
            Some((Instant::now(), metrics));
        Ok(metrics)
    }
}
pub struct ReadInstanceResources<R>(pub R);
pub struct ReadInstanceStorage<P, C> {
    pub postgres: P,
    pub clickhouse: C,
}

pub struct ReadInstanceTraffic<S, R> {
    pub settings: S,
    pub resources: R,
}

impl<R: InstanceSettingsStore> ReadInstanceSettings<R> {
    pub async fn execute(&self, agent: &Agent) -> Result<InstanceSettings, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        self.0
            .settings()
            .await?
            .ok_or_else(|| settings_not_found().into())
    }
}

impl<R: InstanceResourceHistory> ReadInstanceResources<R> {
    const RETENTION: Duration = Duration::days(90);

    pub async fn execute(
        &self,
        agent: &Agent,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<Vec<InstanceResourceSample>, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        if start >= end {
            return Err(Fault::instance_invalid(
                ErrorCode::InstanceResourcePeriodInvalid,
                "Start of the resource history period must precede its end",
            )
            .into());
        }
        let start = start.max(now - Self::RETENTION);
        let end = end.min(now);
        if start >= end {
            return Ok(Vec::new());
        }
        Ok(self.0.samples(start, end).await?)
    }
}

impl<P: DatabaseSize + ResourceQuotasStore, C: DatabaseSize> ReadInstanceStorage<P, C> {
    pub async fn execute(&self, agent: &Agent) -> Result<InstanceStorageUsage, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let (limits, postgres_bytes, clickhouse_bytes) = tokio::try_join!(
            self.postgres.resource_quotas(),
            self.postgres.database_size(),
            self.clickhouse.database_size(),
        )?;
        Ok(InstanceStorageUsage {
            postgres: DatabaseStorageUsage {
                used_bytes: postgres_bytes,
                limit_bytes: limits.postgres_bytes,
            },
            clickhouse: DatabaseStorageUsage {
                used_bytes: clickhouse_bytes,
                limit_bytes: limits.clickhouse_bytes,
            },
        })
    }
}

impl<S: InstanceSettingsStore, R: InstanceResourceHistory> ReadInstanceTraffic<S, R> {
    const PERCENT_FACTOR: i32 = 100;

    pub async fn execute(
        &self,
        agent: &Agent,
        now: DateTime<Utc>,
    ) -> Result<InstanceNetworkTraffic, ApplicationError> {
        Authorization(agent).user(UserRole::Owner)?;
        let limits = self.settings.traffic_limits().await?;
        let now = now
            .with_second(0)
            .and_then(|time| time.with_nanosecond(0))
            .context("Invalid traffic sampling time")?;
        let period = TrafficPeriod::at(now, limits.reset_day)?;
        let (sampled_minutes, bytes) = self.resources.network_traffic(period.start, now).await?;
        let estimated_bytes =
            BigInt::from_f64(bytes.round_ties_even()).context("Invalid traffic byte total")?;
        let limit_percent = Self::limit_percent(&estimated_bytes, limits.monthly_bytes)?;
        Ok(InstanceNetworkTraffic {
            sampled_minutes,
            elapsed_minutes: (now - period.start).num_minutes(),
            period,
            estimated_bytes,
            limit_bytes: limits.monthly_bytes,
            limit_percent,
        })
    }

    fn limit_percent(estimated: &BigInt, limit: i64) -> Result<f64> {
        ensure!(limit > 0, "Invalid monthly traffic limit");
        BigRational::new(estimated * Self::PERCENT_FACTOR, limit.into())
            .to_f64()
            .context("Invalid traffic limit percentage")
    }
}
pub mod collection;
pub mod dashboard;
