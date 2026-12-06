use std::sync::Arc;

use anyhow::Result;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::lifecycle;
use crate::entities::operations::OperationKind;
use crate::interface_adapters::outbound::{
    documents::unit_manifest::UnitManifestRepository, git::hosting::HostingApi,
    postgres::PostgresStore, redis::ProcessorReload,
    security::repository_vault::EncryptedRepositoryVault,
};
use crate::use_cases::operations::{CreateOperation, FinishOperation};
use crate::use_cases::repositories::mutation::{
    RefreshRepository, RepositoryJob, RepositoryScheduler,
};

pub(super) type RepositoryRefresh = RefreshRepository<
    PostgresStore,
    HostingApi<PostgresStore>,
    EncryptedRepositoryVault,
    Arc<UnitManifestRepository>,
    ProcessorReload,
>;

#[derive(Clone)]
pub(super) struct RepositoryJobs {
    storage: PostgresStore,
    refresh: Arc<RepositoryRefresh>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
}

impl RepositoryJobs {
    const SYNC_MINUTE: u32 = 30;

    pub fn new(refresh: Arc<RepositoryRefresh>, shutdown: CancellationToken) -> Self {
        Self {
            storage: refresh.store.clone(),
            refresh,
            tasks: TaskTracker::new(),
            shutdown,
        }
    }

    pub fn start_periodic(&self) {
        let refresh = self.refresh.clone();
        drop(self.tasks.spawn(lifecycle::hourly(
            Self::SYNC_MINUTE,
            self.shutdown.clone(),
            move || {
                let refresh = refresh.clone();
                async move {
                    match refresh.sync_fleet().await {
                        Ok(summary) => tracing::info!("{summary}"),
                        Err(error) => {
                            tracing::warn!(error_code = error.error_code(), %error, "Scheduled repository synchronization failed")
                        }
                    }
                }
            },
        )));
    }

    pub async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}

impl RepositoryScheduler for RepositoryJobs {
    async fn schedule(&self, creator: Uuid, job: RepositoryJob) -> Result<Uuid> {
        let kind = match job {
            RepositoryJob::One { .. } => OperationKind::UpdateRepo,
            RepositoryJob::Fleet => OperationKind::UpdateAllRepos,
        };
        let uuid = CreateOperation(self.storage.clone())
            .execute(creator, kind)
            .await?;
        let worker = self.refresh.clone();
        let finish = FinishOperation(self.storage.clone());
        let shutdown = self.shutdown.clone();
        drop(self.tasks.spawn(async move {
            let outcome = tokio::select! {
                () = shutdown.cancelled() => return,
                outcome = worker.run_job(job) => outcome,
            };
            if let Err(error) = &outcome {
                tracing::warn!(error_code = error.error_code(), %uuid, %error, "Repository operation failed");
            }
            if let Err(error) = finish.execute(uuid, outcome).await {
                tracing::error!(%uuid, %error, "Cannot record repository operation result");
            }
        }));
        Ok(uuid)
    }
}
