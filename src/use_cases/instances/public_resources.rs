use std::{future::Future, sync::Arc, time::Duration};

use anyhow::Result;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use serde::Serialize;

use super::PublicReadCache;

#[derive(Serialize)]
pub struct PublicInstanceResources {
    pub range_start: DateTime<Utc>,
    pub range_end: DateTime<Utc>,
    pub instance_load: Vec<InstanceLoadPoint>,
    pub device_activity: Vec<DeviceActivityPoint>,
}

#[derive(Serialize)]
pub struct InstanceLoadPoint {
    pub timestamp: DateTime<Utc>,
    pub cpu_percent: Option<f64>,
    pub ram_percent: Option<f64>,
    pub network_width_percent: Option<f64>,
    pub pg_disk_percent: Option<f64>,
    pub cc_disk_percent: Option<f64>,
}

#[derive(Serialize)]
pub struct DeviceActivityPoint {
    pub timestamp: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
    pub data_pipe_bytes: u64,
}

pub trait PublicResourceHistory: Send + Sync {
    fn instance_load(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<InstanceLoadPoint>>> + Send;

    fn device_activity(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<DeviceActivityPoint>>> + Send;
}

pub struct ReadPublicInstanceResources<H> {
    history: H,
    cache: PublicReadCache<PublicInstanceResources>,
}

impl<H: PublicResourceHistory> ReadPublicInstanceResources<H> {
    const CACHE_TTL: Duration = Duration::from_secs(60);
    const BUCKET: TimeDelta = TimeDelta::hours(1);
    const PERIOD: TimeDelta = TimeDelta::days(7);

    pub fn new(history: H) -> Self {
        Self {
            history,
            cache: PublicReadCache::new(),
        }
    }

    pub async fn execute(&self, now: DateTime<Utc>) -> Result<Arc<PublicInstanceResources>> {
        let cached = self.cache.entry(Self::CACHE_TTL);
        let resources = cached
            .get_or_try_init(|| async {
                let range_end = now.duration_trunc(Self::BUCKET)? + Self::BUCKET;
                let range_start = range_end - Self::PERIOD;
                let (instance_load, device_activity) = tokio::try_join!(
                    self.history.instance_load(range_start, now),
                    self.history.device_activity(range_start, now),
                )?;
                Ok::<_, anyhow::Error>(Arc::new(PublicInstanceResources {
                    range_start,
                    range_end,
                    instance_load,
                    device_activity,
                }))
            })
            .await?;
        Ok(resources.clone())
    }
}
