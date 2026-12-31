pub mod metering;
pub mod monitoring;
pub mod public_dashboard;
pub mod public_resources;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::Utc;
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::entities::instances::{
    CurrentInstance, FeatureFlags, InstanceState, IntegrationTestsStatus, OperationStatus,
    PublicContacts, PublicMetrics, PublicRepository, PublicSettings, PublishedOperation,
    RuntimePublicSettings, SchemaVersion,
};
use crate::entities::operations::integration_tests::IntegrationTestsStats;

struct CacheEntry<T> {
    expires_at: Instant,
    value: Arc<OnceCell<Arc<T>>>,
}

struct PublicReadCache<T>(Mutex<Option<CacheEntry<T>>>);

impl<T> PublicReadCache<T> {
    const fn new() -> Self {
        Self(Mutex::new(None))
    }

    fn entry(&self, ttl: Duration) -> Arc<OnceCell<Arc<T>>> {
        let mut cache = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let now = Instant::now();
        if let Some(entry) = cache.as_ref()
            && now < entry.expires_at
        {
            return entry.value.clone();
        }
        let value = Arc::new(OnceCell::new());
        *cache = Some(CacheEntry {
            expires_at: now + ttl,
            value: value.clone(),
        });
        value
    }
}

pub struct PublicationSettings {
    pub is_billing_initialized: bool,
    pub billing_message_price_wei: Option<String>,
    pub billing_storage_price_wei: Option<String>,
    pub billing_daily_bonus_wei: Option<String>,
    pub telegram_bot: String,
    pub flags: FeatureFlags,
    pub settings: RuntimePublicSettings,
    pub contacts: PublicContacts,
    pub icon_uuid: Uuid,
    pub image: Vec<u8>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
}

#[derive(Clone)]
pub struct InstanceDescriptor {
    pub version: &'static str,
    pub license: &'static str,
    pub swagger: String,
    pub mqtt_host: String,
    pub mqtt_port: u16,
    pub mqtt_secure: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct HttpTimeouts {
    pub connect: Duration,
    pub request: Duration,
}

pub trait InstanceHttpRuntime: Send + Sync {
    fn http_timeouts(&self) -> impl Future<Output = Result<HttpTimeouts>> + Send;
}

#[derive(Default)]
pub struct PublishedOperations {
    pub tests: Option<PublishedOperation>,
    pub reboot: Option<PublishedOperation>,
}

pub trait PublicationStore: Send + Sync {
    fn instance_settings(&self) -> impl Future<Output = Result<PublicationSettings>> + Send;
    fn public_repositories(&self) -> impl Future<Output = Result<Vec<PublicRepository>>> + Send;
    fn public_metrics(&self) -> impl Future<Output = Result<PublicMetrics>> + Send;
    fn active_peer_version_counts(
        &self,
        local_address: &str,
    ) -> impl Future<Output = Result<BTreeMap<String, i64>>> + Send;
    fn latest_operations(&self) -> impl Future<Output = Result<PublishedOperations>> + Send;
}

pub struct PublishedSnapshot {
    pub instance: CurrentInstance,
    pub repositories: Vec<PublicRepository>,
    pub network_version_counts: BTreeMap<String, i64>,
}

pub struct PublishInstance<R> {
    repository: R,
    descriptor: InstanceDescriptor,
    local_address: String,
    metrics: Option<(Instant, PublicMetrics)>,
}

impl<R: PublicationStore> PublishInstance<R> {
    const METRICS_CACHE_TTL: Duration = Duration::from_secs(600);

    pub fn new(repository: R, descriptor: InstanceDescriptor, local_address: String) -> Self {
        Self {
            repository,
            descriptor,
            local_address,
            metrics: None,
        }
    }

    pub async fn execute(&mut self) -> Result<PublishedSnapshot> {
        let metrics = self.metrics().await?;
        let (repositories, state, data) = tokio::try_join!(
            self.repository.public_repositories(),
            self.state(),
            self.repository.instance_settings(),
        )?;
        let descriptor = &self.descriptor;
        let instance = CurrentInstance {
            schema_version: SchemaVersion::V1,
            version: descriptor.version.to_owned(),
            license: descriptor.license.to_owned(),
            swagger: descriptor.swagger.clone(),
            telegram_bot: data.telegram_bot,
            feature_flags: data.flags,
            settings: PublicSettings {
                is_billing_initialized: data.is_billing_initialized,
                billing_message_price_wei: data.billing_message_price_wei,
                billing_storage_price_wei: data.billing_storage_price_wei,
                billing_daily_bonus_wei: data.billing_daily_bonus_wei,
                instance: data.settings,
                pu_mqtt_host: descriptor.mqtt_host.clone(),
                pu_mqtt_port: descriptor.mqtt_port.into(),
                pu_mqtt_secure: descriptor.mqtt_secure,
                pu_time_window_sizes: PublicSettings::TIME_WINDOW_SIZES
                    .iter()
                    .copied()
                    .map(i64::from)
                    .collect(),
            },
            state,
            metrics,
            contacts: data.contacts,
            icon_uuid: data.icon_uuid,
            image_bin: STANDARD.encode(data.image),
            latitude: data.latitude,
            longitude: data.longitude,
        };
        let mut network_version_counts = if instance.feature_flags.pu_ff_federation_enable {
            self.repository
                .active_peer_version_counts(&self.local_address)
                .await?
        } else {
            BTreeMap::new()
        };
        *network_version_counts
            .entry(instance.version.clone())
            .or_default() += 1;
        Ok(PublishedSnapshot {
            instance,
            repositories,
            network_version_counts,
        })
    }

    async fn metrics(&mut self) -> Result<PublicMetrics> {
        if let Some((at, metrics)) = self.metrics
            && at.elapsed() < Self::METRICS_CACHE_TTL
        {
            return Ok(metrics);
        }
        let metrics = self.repository.public_metrics().await?;
        self.metrics = Some((Instant::now(), metrics));
        Ok(metrics)
    }

    async fn state(&self) -> Result<InstanceState> {
        let instance_datetime = Utc::now();
        let PublishedOperations { tests, reboot } = self.repository.latest_operations().await?;
        let percentage = tests
            .as_ref()
            .and_then(|operation| IntegrationTestsStats::parse(operation.result.as_deref()?))
            .and_then(|summary| summary.success_percentage());
        let status = tests.as_ref().map(|operation| match operation.status {
            OperationStatus::Running => IntegrationTestsStatus::Running,
            OperationStatus::Success => IntegrationTestsStatus::Success,
            OperationStatus::Error if percentage.is_some_and(|percentage| percentage > 0.0) => {
                IntegrationTestsStatus::Warning
            }
            OperationStatus::Error => IntegrationTestsStatus::Error,
        });
        Ok(InstanceState {
            instance_datetime,
            last_successful_start_datetime: reboot
                .filter(|reboot| reboot.status == OperationStatus::Success)
                .and_then(|reboot| reboot.finished_at),
            integration_tests_datetime: tests
                .map(|operation| operation.started_at.unwrap_or(operation.created_at)),
            integration_tests_status: status,
            integration_tests_success_percentage: percentage,
        })
    }
}

pub mod manage;
