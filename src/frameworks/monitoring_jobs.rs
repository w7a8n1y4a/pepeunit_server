use chrono::Utc;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use super::{lifecycle, settings::MonitoringEnvironment};
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    monitoring::{logporter::Logporter, loki::Loki},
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
        let mut collect = CollectInstanceResources {
            store: store.clone(),
            history: clickhouse.clone(),
            monitor: Logporter::new(environment.logporter_url, store.clone()),
            alerts: NotifyResourceLimits(store.clone()),
        };
        let collect_stop = shutdown.clone();
        drop(tasks.spawn(async move {
            loop {
                tokio::select! {
                    () = collect_stop.cancelled() => return,
                    () = tokio::time::sleep(lifecycle::until_next_minute()) => {}
                }
                if let Err(error) = collect.execute(Utc::now()).await {
                    tracing::warn!(error = %format_args!("{error:#}"), "Cannot collect instance resources");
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
