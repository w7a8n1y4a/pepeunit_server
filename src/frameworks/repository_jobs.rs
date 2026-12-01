use std::{
    future::ready,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::Result;
use futures_util::{StreamExt, pin_mut, stream};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::lifecycle;
use crate::entities::operations::OperationKind;
use crate::entities::shared::error_code::ErrorCode;
use crate::interface_adapters::outbound::{
    documents::unit_manifest::UnitManifestRepository,
    git::{GitWorktrees, hosting::HostingApi},
    postgres::PostgresStore,
    security::repository_vault::EncryptedRepositoryVault,
};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::operations::{CreateOperation, FinishOperation};
use crate::use_cases::repositories::mutation::{
    RefreshRepository, RepositoryJob, RepositoryScheduler,
};

pub(super) type RepositoryRefresh = RefreshRepository<
    PostgresStore,
    HostingApi<PostgresStore>,
    GitWorktrees<PostgresStore>,
    EncryptedRepositoryVault,
    Arc<UnitManifestRepository>,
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
    const CACHE_RESTORE_CONCURRENCY: usize = 4;
    const BUSY_RETRY_INTERVAL: Duration = Duration::from_secs(1);

    pub fn new(refresh: Arc<RepositoryRefresh>, shutdown: CancellationToken) -> Self {
        Self {
            storage: refresh.store.clone(),
            refresh,
            tasks: TaskTracker::new(),
            shutdown,
        }
    }

    pub async fn hydrate(&self) -> Result<()> {
        let repositories = self.refresh.missing_worktrees().await?;
        let total = repositories.len();
        let started = Instant::now();
        tracing::info!(
            total,
            "Starting repository synchronization for missing worktrees"
        );
        let work = stream::iter(repositories)
            .take_while(|_| ready(!self.shutdown.is_cancelled()))
            .map(|uuid| async move { (uuid, self.restore_worktree(uuid).await) })
            .buffer_unordered(Self::CACHE_RESTORE_CONCURRENCY);
        pin_mut!(work);
        let mut updated = 0;
        let mut failed = 0;
        let mut cached = 0;
        let mut cancelled = 0;
        while let Some((uuid, result)) = work.next().await {
            let status = match &result {
                Some(Ok(true)) => {
                    updated += 1;
                    "Updated"
                }
                Some(Ok(false)) => {
                    cached += 1;
                    "Cached"
                }
                Some(Err(_)) => {
                    failed += 1;
                    "Error"
                }
                None => {
                    cancelled += 1;
                    "Cancelled"
                }
            };
            let error = result.as_ref().and_then(|result| result.as_ref().err());
            tracing::info!(
                completed = updated + failed + cached + cancelled,
                total,
                repo_uuid = %uuid,
                status,
                error_code = error.and_then(ApplicationError::error_code),
                error = error.map(ToString::to_string).as_deref(),
                "Startup repository synchronization result"
            );
        }
        tracing::info!(
            total,
            updated,
            cached,
            failed,
            cancelled = total - updated - cached - failed,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "Finished startup repository synchronization"
        );
        Ok(())
    }

    async fn restore_worktree(&self, uuid: Uuid) -> Option<Result<bool, ApplicationError>> {
        while !self.shutdown.is_cancelled() {
            let result = self.refresh.restore_missing_worktree(uuid).await;
            if !matches!(
                &result,
                Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::RepoSyncTooSoon
            ) {
                return Some(result);
            }
            tokio::select! {
                () = self.shutdown.cancelled() => return None,
                () = tokio::time::sleep(Self::BUSY_RETRY_INTERVAL) => {}
            }
        }
        None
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
