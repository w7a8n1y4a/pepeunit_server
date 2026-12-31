use chrono::Utc;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use super::{lifecycle, settings::MonitoringEnvironment};
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    monitoring::{linux::LinuxResources, loki::Loki},
    postgres::PostgresStore,
};
use crate::use_cases::{
    instances::monitoring::collection::CollectInstanceResources,
    notifications::reports::{GenerateScheduledNotifications, NotifyResourceLimits},
};

pub(super) struct MonitoringJobs(TaskTracker);

impl MonitoringJobs {
    pub fn start(
        environment: MonitoringEnvironment,
        store: PostgresStore,
        clickhouse: ClickHouseStore,
        shutdown: CancellationToken,
    ) -> Self {
        let tasks = TaskTracker::new();
        let closing = crate::use_cases::billing::CloseHour {
            ledger: store.clone(),
            meter: crate::use_cases::instances::metering::MeterHour {
                store: store.clone(),
                history: clickhouse.clone(),
            },
        };
        let hourly_stop = shutdown.clone();
        drop(tasks.spawn(async move {
            let mut last_hour = None;
            loop {
                let now = Utc::now();
                let hour = now.timestamp().div_euclid(3600);
                if last_hour != Some(hour) {
                    match closing.execute(now, last_hour.is_some()).await {
                        Ok(()) => last_hour = Some(hour),
                        Err(error) => tracing::error!(error = %format_args!("{error:#}"), "Cannot close billing hour"),
                    }
                }
                tokio::select! {
                    () = hourly_stop.cancelled() => return,
                    () = tokio::time::sleep(lifecycle::until_next_minute()) => {}
                }
            }
        }));
        let minute = crate::use_cases::billing::RecordMinute {
            ledger: store.clone(),
            load: crate::use_cases::instances::metering::ReadLoad {
                history: clickhouse.clone(),
            },
        };
        let mut collect = CollectInstanceResources {
            store: store.clone(),
            history: clickhouse.clone(),
            monitor: LinuxResources::new(environment.host_proc_root),
            alerts: NotifyResourceLimits(store.clone()),
        };
        let collect_stop = shutdown.clone();
        drop(tasks.spawn(async move {
            loop {
                tokio::select! {
                    () = collect_stop.cancelled() => return,
                    () = tokio::time::sleep(lifecycle::until_next_minute()) => {}
                }
                let now = Utc::now();
                minute.ledger.retry_billing_access().await;
                if let Err(error) = collect.execute(now).await {
                    tracing::warn!(error = %format_args!("{error:#}"), "Cannot collect instance resources");
                }
                if minute.ledger.billing.allowed.load().is_some()
                    && let Err(error) = minute.execute(now).await
                {
                    tracing::warn!(%error,"Cannot record minute rate, will reconstruct when closing hour");
                }
            }
        }));
        let generate = GenerateScheduledNotifications {
            backend_logs: Loki {
                base_url: environment.loki_url,
                runtime: store.clone(),
            },
            unit_logs: clickhouse,
            store,
        };
        drop(tasks.spawn(async move {
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => return,
                    () = tokio::time::sleep(lifecycle::until_next_minute()) => {}
                }
                if let Err(error) = generate.execute(Utc::now()).await {
                    tracing::warn!(%error, "Scheduled notifications failed");
                }
            }
        }));
        Self(tasks)
    }

    pub async fn drain(&self) {
        self.0.close();
        self.0.wait().await;
    }
}
