use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use anyhow::Result;
use chrono::{DateTime, DurationRound, TimeDelta, Utc};
use serde::Serialize;
use serde_json::Value;
use tokio::sync::OnceCell;

use super::PublishedSnapshot;
use crate::entities::{federation::Peer, instances::PublicMetrics};
use crate::use_cases::federation::collection::PeerCollections;

#[derive(Serialize)]
pub struct PublicDashboard {
    pub generated_at: DateTime<Utc>,
    pub totals: DashboardTotals,
    pub instance_load: Vec<InstanceLoadPoint>,
    pub device_activity: Vec<DeviceActivityPoint>,
    pub instances: Vec<DashboardInstance>,
    pub versions: Vec<VersionCount>,
}

#[derive(Serialize)]
pub struct DashboardTotals {
    pub user_count: i64,
    pub repo_count: i64,
    pub unit_count: i64,
}

impl From<PublicMetrics> for DashboardTotals {
    fn from(metrics: PublicMetrics) -> Self {
        Self {
            user_count: metrics.user_count,
            repo_count: metrics.repo_count,
            unit_count: metrics.unit_count,
        }
    }
}

#[derive(Serialize)]
pub struct InstanceLoadPoint {
    pub timestamp: DateTime<Utc>,
    pub cpu_percent: f64,
    pub ram_percent: f64,
    pub network_width_percent: f64,
}

#[derive(Serialize)]
pub struct DeviceActivityPoint {
    pub timestamp: DateTime<Utc>,
    pub requests: u64,
    pub bytes: u64,
}

#[derive(Serialize)]
pub struct DashboardInstance {
    pub url: String,
    pub version: Option<String>,
    pub last_scraped_at: Option<DateTime<Utc>>,
    pub user_count: Option<i64>,
    pub unit_count: Option<i64>,
}

impl From<Peer> for DashboardInstance {
    fn from(peer: Peer) -> Self {
        let version = peer.state.as_ref().and_then(|state| {
            state
                .get("version")
                .and_then(Value::as_str)
                .filter(|version| !version.is_empty())
                .map(str::to_owned)
        });
        let metrics = peer.state.as_ref().and_then(|state| state.get("metrics"));
        let count = |key| {
            metrics
                .and_then(|metrics| metrics.get(key))
                .and_then(Value::as_i64)
                .filter(|count| *count >= 0)
        };
        Self {
            url: peer.url,
            version,
            last_scraped_at: peer.last_success_datetime,
            user_count: count("user_count"),
            unit_count: count("unit_count"),
        }
    }
}

#[derive(Serialize)]
pub struct VersionCount {
    pub version: String,
    pub count: usize,
}

pub trait PublicDashboardHistory: Send + Sync {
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

struct CacheEntry {
    expires_at: Instant,
    dashboard: Arc<OnceCell<Arc<PublicDashboard>>>,
}

pub struct ReadPublicDashboard<H, P> {
    history: H,
    peers: P,
    local_address: String,
    cache: Mutex<Option<CacheEntry>>,
}

impl<H: PublicDashboardHistory, P: PeerCollections> ReadPublicDashboard<H, P> {
    pub const CACHE_TTL: Duration = Duration::from_secs(300);
    const HISTORY: TimeDelta = TimeDelta::days(7);
    const BUCKET: TimeDelta = TimeDelta::hours(1);
    const MIN_PUBLIC_UNITS: i64 = 3;

    pub fn new(history: H, peers: P, local_address: String) -> Self {
        Self {
            history,
            peers,
            local_address,
            cache: Mutex::new(None),
        }
    }

    pub async fn execute(&self, snapshot: &PublishedSnapshot) -> Result<Arc<PublicDashboard>> {
        let cached = self.cache_entry();
        let dashboard = cached
            .get_or_try_init(|| async { self.read(snapshot, Utc::now()).await.map(Arc::new) })
            .await?;
        Ok(dashboard.clone())
    }

    fn cache_entry(&self) -> Arc<OnceCell<Arc<PublicDashboard>>> {
        let mut cache = self.cache.lock().unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        if let Some(entry) = cache.as_ref()
            && now < entry.expires_at
        {
            return entry.dashboard.clone();
        }
        let dashboard = Arc::new(OnceCell::new());
        *cache = Some(CacheEntry {
            expires_at: now + Self::CACHE_TTL,
            dashboard: dashboard.clone(),
        });
        dashboard
    }

    async fn read(
        &self,
        snapshot: &PublishedSnapshot,
        now: DateTime<Utc>,
    ) -> Result<PublicDashboard> {
        let instance = &snapshot.instance;
        let totals = DashboardTotals::from(instance.metrics);
        let start = now.duration_trunc(Self::BUCKET)? - Self::HISTORY + Self::BUCKET;
        let (instance_load, device_activity, peers) = tokio::try_join!(
            self.history.instance_load(start, now),
            async {
                if totals.unit_count < Self::MIN_PUBLIC_UNITS {
                    return Ok(Vec::new());
                }
                self.history.device_activity(start, now).await
            },
            async {
                if !instance.feature_flags.flags.pu_ff_federation_enable {
                    return Ok(Vec::new());
                }
                self.peers.trusted_peers().await
            },
        )?;
        let local = DashboardInstance {
            url: self.local_address.clone(),
            version: Some(instance.version.clone()),
            last_scraped_at: Some(instance.state.instance_datetime),
            user_count: Some(totals.user_count),
            unit_count: Some(totals.unit_count),
        };
        let instances: Vec<_> = std::iter::once(local)
            .chain(
                peers
                    .into_iter()
                    .filter(|peer| peer.url != self.local_address)
                    .map(DashboardInstance::from),
            )
            .collect();
        let mut counts = BTreeMap::new();
        for instance in &instances {
            if let Some(version) = &instance.version {
                *counts.entry(version).or_insert(0) += 1;
            }
        }
        let mut versions: Vec<_> = counts
            .into_iter()
            .map(|(version, count)| VersionCount {
                version: version.clone(),
                count,
            })
            .collect();
        versions.sort_by(|left, right| {
            right
                .count
                .cmp(&left.count)
                .then(left.version.cmp(&right.version))
        });
        Ok(PublicDashboard {
            generated_at: now,
            totals,
            instance_load,
            device_activity,
            instances,
            versions,
        })
    }
}
