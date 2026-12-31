mod telegram_alerts;

use std::time::Duration;

use tokio_util::{sync::CancellationToken, task::TaskTracker};

use self::telegram_alerts::{AlertDelivery, TelegramAlertQueue};
use super::lifecycle;
use crate::interface_adapters::{
    inbound::presentation::notifications::InstanceNotifications,
    outbound::{
        postgres::PostgresStore, redis::notifications::RedisNotifications, telegram::TelegramApi,
    },
};
use crate::use_cases::notifications::delivery::{
    DeleteExpiredDataPipeAlerts, DeliverPendingNotifications,
};

pub(super) struct NotificationJobs(TaskTracker);

impl NotificationJobs {
    const POLL_INTERVAL: Duration = Duration::from_secs(5);
    const RETENTION_MINUTE: u32 = 15;

    pub fn start(
        store: PostgresStore,
        publisher: RedisNotifications,
        bot: TelegramApi<PostgresStore>,
        domain: String,
        shutdown: CancellationToken,
    ) -> Self {
        let tasks = TaskTracker::new();
        let (telegram, alerts) = TelegramAlertQueue::new(shutdown.clone());
        let deliver = DeliverPendingNotifications {
            store: store.clone(),
            renderer: InstanceNotifications { domain },
            publisher,
            telegram,
        };
        let worker = AlertDelivery {
            store: store.clone(),
            api: bot,
        };
        let telegram_shutdown = shutdown.clone();
        drop(tasks.spawn(async move {
            tokio::select! {
                () = telegram_shutdown.cancelled() => {}
                () = worker.run(alerts) => {}
            }
        }));
        let deliver_shutdown = shutdown.clone();
        drop(tasks.spawn(async move {
            while !deliver_shutdown.is_cancelled() {
                match deliver.execute().await {
                    Ok(true) => continue,
                    Ok(false) => {}
                    Err(error) => tracing::error!(%error, "Notification processing failed"),
                }
                tokio::select! {
                    () = deliver_shutdown.cancelled() => return,
                    () = tokio::time::sleep(Self::POLL_INTERVAL) => {}
                }
            }
        }));
        drop(tasks.spawn(lifecycle::hourly(
            Self::RETENTION_MINUTE,
            shutdown,
            move || {
                let retention = DeleteExpiredDataPipeAlerts(store.clone());
                async move {
                    match retention.execute().await {
                        Ok(0) => {}
                        Ok(deleted) => tracing::info!(deleted, "Deleted expired DataPipe alerts"),
                        Err(error) => {
                            tracing::warn!(%error, "Cannot clean expired DataPipe alerts")
                        }
                    }
                }
            },
        )));
        Self(tasks)
    }

    pub async fn drain(&self) {
        self.0.close();
        self.0.wait().await;
    }
}
