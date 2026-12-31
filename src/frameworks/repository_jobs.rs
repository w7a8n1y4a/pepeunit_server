use std::sync::Arc;

use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{
    job_limits::{Job, JobLimits},
    lifecycle,
};
use crate::entities::{
    operations::{OperationKind, OperationTargets},
    shared::error_code::ErrorCode,
};
use crate::interface_adapters::outbound::{
    documents::unit_manifest::UnitManifestRepository, git::hosting::HostingApi,
    postgres::PostgresStore, redis::ProcessorReload,
    security::repository_vault::EncryptedRepositoryVault,
};
use crate::use_cases::errors::{ApplicationError, Fault};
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
    limits: JobLimits,
}

impl RepositoryJobs {
    const SYNC_MINUTE: u32 = 30;

    pub fn new(
        refresh: Arc<RepositoryRefresh>,
        shutdown: CancellationToken,
        limits: JobLimits,
    ) -> Self {
        Self {
            storage: refresh.store.clone(),
            refresh,
            tasks: TaskTracker::new(),
            shutdown,
            limits,
        }
    }

    pub fn start_periodic(&self) {
        let refresh = self.refresh.clone();
        let limits = self.limits.clone();
        drop(self.tasks.spawn(lifecycle::hourly(
            Self::SYNC_MINUTE,
            self.shutdown.clone(),
            move || {
                let refresh = refresh.clone();
                let limits = limits.clone();
                async move {
                    let Ok(permit) = limits.enter(Job::Repository(None)) else { return };
                    match permit.execute(refresh.sync_fleet(&mut OperationTargets::default())).await {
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
    async fn schedule(&self, creator: Uuid, job: RepositoryJob) -> Result<Uuid, ApplicationError> {
        let (kind, target) = match job {
            RepositoryJob::One { uuid, .. } => (OperationKind::UpdateRepo, Some(uuid)),
            RepositoryJob::Fleet => (OperationKind::UpdateAllRepos, None),
        };
        let permit = self.limits.enter(Job::Repository(target))?;
        let uuid = CreateOperation(self.storage.clone())
            .execute(creator, kind)
            .await?;
        let worker = self.refresh.clone();
        let finish = FinishOperation(self.storage.clone());
        let shutdown = self.shutdown.clone();
        drop(self.tasks.spawn(async move {
            let mut targets = OperationTargets::default();
            let outcome = tokio::select! {
                () = shutdown.cancelled() => return,
                outcome = permit.execute(worker.run_job(job, &mut targets)) => outcome,
            };
            if let Err(error) = &outcome {
                tracing::warn!(error_code = error.error_code(), %uuid, %error, "Repository operation failed");
            }
            let outcome = outcome.map_err(|error| match error {
                ApplicationError::Internal(_) => Fault::repo_invalid(ErrorCode::RepoSyncFailed, "Repo sync failed").into(),
                fault => fault,
            });
            if let Err(error) = finish.execute_with_targets(uuid, outcome, targets).await {
                tracing::error!(%uuid, %error, "Cannot record repository operation result");
            }
        }));
        Ok(uuid)
    }
}
