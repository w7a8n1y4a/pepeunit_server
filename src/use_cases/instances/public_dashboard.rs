use std::{collections::BTreeMap, future::Future, sync::Arc, time::Duration};

use anyhow::Result;
use chrono::{DateTime, DurationRound, NaiveDate, TimeDelta, Utc};
use serde::Serialize;
use serde_json::Value;

use super::{PublicReadCache, PublishedSnapshot};
use crate::entities::federation::{CollectionStatus, Peer};
use crate::use_cases::federation::collection::PeerCollections;

#[derive(Serialize)]
pub struct PublicDashboard {
    pub generated_at: DateTime<Utc>,
    pub statistics: DashboardStatistics,
    pub instances: Vec<DashboardInstance>,
}

#[derive(Serialize)]
pub struct DashboardStatistics {
    pub active_instances: i64,
    pub repositories: i64,
    pub devices: i64,
    pub connections_percent: Option<f64>,
    pub users: i64,
}

pub struct ActivePeerMetrics {
    pub instances: i64,
    pub devices: i64,
    pub users: i64,
    pub links: i64,
}

impl DashboardStatistics {
    fn from_metrics(metrics: ActivePeerMetrics, repositories: i64) -> Self {
        Self {
            active_instances: metrics.instances,
            repositories,
            devices: metrics.devices,
            connections_percent: (metrics.devices > 0)
                .then(|| metrics.links as f64 / metrics.devices as f64 * 100.0),
            users: metrics.users,
        }
    }
}

#[derive(Serialize)]
pub struct DashboardInstance {
    pub billing_message_price_wei: Option<String>,
    pub billing_storage_price_wei: Option<String>,
    pub billing_daily_bonus_wei: Option<String>,
    pub url: String,
    pub is_up: Option<bool>,
    pub version: Option<String>,
    pub last_scraped_at: Option<DateTime<Utc>>,
    pub first_seen_at: Option<DateTime<Utc>>,
    pub user_count: Option<i64>,
    pub unit_count: Option<i64>,
    pub repo_count: Option<i64>,
    pub flags: BTreeMap<&'static str, bool>,
}

impl DashboardInstance {
    const FLAG_KEYS: [&str; 5] = [
        "pu_ff_billing_enable",
        "pu_ff_registration_enable",
        "pu_ff_datapipe_enable",
        "pu_ff_federation_enable",
        "pu_ff_telegram_bot_enable",
    ];

    fn flags(value: Option<&Value>) -> BTreeMap<&'static str, bool> {
        Self::FLAG_KEYS
            .into_iter()
            .filter_map(|key| Some((key, value?.get(key)?.as_bool()?)))
            .collect()
    }
}

impl From<Peer> for DashboardInstance {
    fn from(peer: Peer) -> Self {
        let version = peer.state.as_ref().and_then(|state| {
            state
                .get("instance")
                .and_then(|v| v.get("version"))
                .or_else(|| state.get("version"))
                .and_then(Value::as_str)
                .filter(|version| !version.is_empty())
                .map(str::to_owned)
        });
        let metrics = peer
            .state
            .as_ref()
            .and_then(|state| state.get("state").or_else(|| state.get("metrics")));
        let count = |key| {
            metrics
                .and_then(|metrics| metrics.get(key))
                .and_then(Value::as_i64)
                .filter(|count| *count >= 0)
        };
        let flags = Self::flags(peer.state.as_ref().and_then(|state| {
            state
                .get("instance")
                .and_then(|v| v.get("feature_flags"))
                .or_else(|| state.get("feature_flags"))
        }));
        let settings = peer.state.as_ref().and_then(|state| {
            state
                .get("instance")
                .and_then(Value::as_object)
                .unwrap_or(state)
                .get("settings")
                .filter(|_| flags.get("pu_ff_billing_enable") == Some(&true))
        });
        let price = |key: &str| {
            let value = settings?.get(key)?.as_str()?;
            (value.len() <= 128
                && value.bytes().all(|b| b.is_ascii_digit() || b == b'.')
                && value.parse::<f64>().is_ok_and(|n| n.is_finite() && n >= 0.))
            .then(|| value.to_owned())
        };
        Self {
            billing_message_price_wei: price("billing_message_price_wei"),
            billing_storage_price_wei: price("billing_storage_price_wei"),
            billing_daily_bonus_wei: settings
                .and_then(|v| v.get("billing_daily_bonus_wei")?.as_str())
                .filter(|v| crate::entities::billing::valid_wei(v))
                .map(str::to_owned),
            url: peer.url,
            is_up: peer
                .last_collection_status
                .map(|status| status == CollectionStatus::Success),
            version,
            last_scraped_at: peer.last_success_datetime,
            first_seen_at: Some(peer.create_datetime),
            user_count: count("user_count"),
            unit_count: count("unit_count"),
            repo_count: count("repo_count"),
            flags,
        }
    }
}

#[derive(Serialize)]
pub struct DashboardVersions {
    pub version_history: Option<Vec<VersionDay>>,
}

#[derive(Serialize)]
pub struct VersionDay {
    pub date: NaiveDate,
    pub counts: BTreeMap<String, i64>,
}

#[derive(Serialize)]
pub struct DashboardDevices {
    pub device_history: Option<Vec<DeviceHour>>,
}

#[derive(Serialize)]
pub struct DeviceHour {
    pub timestamp: DateTime<Utc>,
    pub count: i64,
}

pub trait DashboardFederationStore: Send + Sync {
    fn active_peer_metrics(
        &self,
        since: DateTime<Utc>,
        through: DateTime<Utc>,
        exclude_url: Option<&str>,
    ) -> impl Future<Output = Result<ActivePeerMetrics>> + Send;

    fn device_history(
        &self,
        first: DateTime<Utc>,
        last: DateTime<Utc>,
    ) -> impl Future<Output = Result<Vec<DeviceHour>>> + Send;

    fn record_device_hour(
        &self,
        hour: DateTime<Utc>,
        count: i64,
        first: DateTime<Utc>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait DashboardVersionHistory: Send + Sync {
    fn version_days(
        &self,
        first: NaiveDate,
        last: NaiveDate,
    ) -> impl Future<Output = Result<Vec<VersionDay>>> + Send;

    fn record_version_day(
        &self,
        at: DateTime<Utc>,
        counts: &BTreeMap<String, i64>,
        first: NaiveDate,
    ) -> impl Future<Output = Result<()>> + Send;
}

const VERSION_HISTORY_DAYS: i64 = 90;
const DEVICE_HISTORY_HOURS: i64 = 90 * 24;
const ACTIVE_PEER_WINDOW: TimeDelta = TimeDelta::hours(24);
const HISTORY_CACHE_TTL: Duration = Duration::from_secs(60);

fn first_version_day(today: NaiveDate) -> NaiveDate {
    today - TimeDelta::days(VERSION_HISTORY_DAYS - 1)
}

fn device_history_window(at: DateTime<Utc>) -> Result<(DateTime<Utc>, DateTime<Utc>)> {
    let hour = at.duration_trunc(TimeDelta::hours(1))?;
    Ok((hour - TimeDelta::hours(DEVICE_HISTORY_HOURS - 1), hour))
}

pub struct ReadPublicDashboard<P> {
    peers: P,
    local_address: String,
    cache: PublicReadCache<PublicDashboard>,
}

impl<P: PeerCollections + DashboardFederationStore> ReadPublicDashboard<P> {
    const CACHE_TTL: Duration = Duration::from_secs(5);

    pub fn new(peers: P, local_address: String) -> Self {
        Self {
            peers,
            local_address,
            cache: PublicReadCache::new(),
        }
    }

    pub async fn execute(&self, snapshot: &PublishedSnapshot) -> Result<Arc<PublicDashboard>> {
        let cached = self.cache.entry(Self::CACHE_TTL);
        let dashboard = cached
            .get_or_try_init(|| async { self.read(snapshot, Utc::now()).await.map(Arc::new) })
            .await?;
        Ok(dashboard.clone())
    }

    async fn read(
        &self,
        snapshot: &PublishedSnapshot,
        now: DateTime<Utc>,
    ) -> Result<PublicDashboard> {
        let instance = &snapshot.instance;
        let federation = instance.feature_flags.pu_ff_federation_enable;
        let (peers, mut metrics) = tokio::try_join!(self.peers.trusted_peers(), async {
            if federation {
                self.peers
                    .active_peer_metrics(now - ACTIVE_PEER_WINDOW, now, Some(&self.local_address))
                    .await
            } else {
                Ok(ActivePeerMetrics {
                    instances: 0,
                    devices: 0,
                    users: 0,
                    links: 0,
                })
            }
        })?;
        metrics.instances = metrics.instances.saturating_add(1);
        metrics.devices = metrics.devices.saturating_add(instance.metrics.unit_count);
        metrics.users = metrics.users.saturating_add(instance.metrics.user_count);
        metrics.links = metrics.links.saturating_add(instance.metrics.link_count);
        let local_peer = peers.iter().find(|peer| peer.url == self.local_address);
        let flags = serde_json::to_value(&instance.feature_flags)?;
        let local = DashboardInstance {
            billing_message_price_wei: instance.settings.billing_message_price_wei.clone(),
            billing_storage_price_wei: instance.settings.billing_storage_price_wei.clone(),
            billing_daily_bonus_wei: instance.settings.billing_daily_bonus_wei.clone(),
            url: self.local_address.clone(),
            is_up: Some(true),
            version: Some(instance.version.clone()),
            last_scraped_at: local_peer.and_then(|peer| peer.last_success_datetime),
            first_seen_at: local_peer
                .map(|peer| peer.create_datetime)
                .or(instance.state.last_successful_start_datetime)
                .or(Some(instance.state.instance_datetime)),
            user_count: Some(instance.metrics.user_count),
            unit_count: Some(instance.metrics.unit_count),
            repo_count: Some(instance.metrics.repo_count),
            flags: DashboardInstance::flags(Some(&flags)),
        };
        let instances: Vec<_> = std::iter::once(local)
            .chain(
                peers
                    .into_iter()
                    .filter(|peer| federation && peer.url != self.local_address)
                    .map(DashboardInstance::from),
            )
            .collect();
        Ok(PublicDashboard {
            generated_at: now,
            statistics: DashboardStatistics::from_metrics(metrics, instance.metrics.repo_count),
            instances,
        })
    }
}

pub struct ReadDashboardVersions<V> {
    version_history: V,
    cache: PublicReadCache<DashboardVersions>,
}

impl<V: DashboardVersionHistory> ReadDashboardVersions<V> {
    pub fn new(version_history: V) -> Self {
        Self {
            version_history,
            cache: PublicReadCache::new(),
        }
    }

    pub async fn execute(&self) -> Arc<DashboardVersions> {
        let cached = self.cache.entry(HISTORY_CACHE_TTL);
        cached
            .get_or_init(|| async {
                Arc::new(DashboardVersions {
                    version_history: self.read_versions(Utc::now().date_naive()).await,
                })
            })
            .await
            .clone()
    }

    async fn read_versions(&self, today: NaiveDate) -> Option<Vec<VersionDay>> {
        match self
            .version_history
            .version_days(first_version_day(today), today)
            .await
        {
            Ok(days) => Some(days),
            Err(error) => {
                tracing::warn!(%error, "Cannot read federation version history");
                None
            }
        }
    }
}

pub struct ReadDashboardDevices<P> {
    store: P,
    cache: PublicReadCache<DashboardDevices>,
}

impl<P: DashboardFederationStore> ReadDashboardDevices<P> {
    pub fn new(store: P) -> Self {
        Self {
            store,
            cache: PublicReadCache::new(),
        }
    }

    pub async fn execute(&self) -> Arc<DashboardDevices> {
        let cached = self.cache.entry(HISTORY_CACHE_TTL);
        cached
            .get_or_init(|| async {
                let result = async {
                    let (first, hour) = device_history_window(Utc::now())?;
                    self.store.device_history(first, hour).await
                }
                .await;
                let device_history = match result {
                    Ok(hours) => Some(hours),
                    Err(error) => {
                        tracing::warn!(%error, "Cannot read federation device history");
                        None
                    }
                };
                Arc::new(DashboardDevices { device_history })
            })
            .await
            .clone()
    }
}

#[derive(Clone)]
pub struct RecordDashboardDevices<P>(pub P);

impl<P: DashboardFederationStore> RecordDashboardDevices<P> {
    pub async fn execute(&self, at: DateTime<Utc>) -> Result<()> {
        let (first, hour) = device_history_window(at)?;
        let metrics = self
            .0
            .active_peer_metrics(at - ACTIVE_PEER_WINDOW, at, None)
            .await?;
        self.0
            .record_device_hour(hour, metrics.devices, first)
            .await
    }
}

#[derive(Clone)]
pub struct RecordDashboardVersions<V>(pub V);

impl<V: DashboardVersionHistory> RecordDashboardVersions<V> {
    pub async fn execute(&self, snapshot: &PublishedSnapshot, at: DateTime<Utc>) -> Result<()> {
        self.0
            .record_version_day(
                at,
                &snapshot.network_version_counts,
                first_version_day(at.date_naive()),
            )
            .await
    }
}
