use std::sync::Arc;

use anyhow::Result;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{
    job_limits::{Job, JobLimits},
    lifecycle,
};
use crate::entities::operations::OperationKind;
use crate::interface_adapters::inbound::mqtt::MqttPublisher;
use crate::interface_adapters::outbound::{
    documents::unit_manifest::UnitManifestRepository,
    postgres::PostgresStore,
    redis::ProcessorReload,
    security::{jwt::JwtTokens, text_cipher::AesGcmTextCipher},
};
use crate::use_cases::devices::firmware::revisions::{
    FirmwareRevisions, FirmwareScheduler, UpdateUnitFleet,
};
use crate::use_cases::devices::firmware::update::FirmwareRequestOrigin;
use crate::use_cases::operations::{CreateOperation, FinishOperation};

pub(super) type RevisionWorkflow = FirmwareRevisions<
    PostgresStore,
    PostgresStore,
    Arc<UnitManifestRepository>,
    Option<AesGcmTextCipher>,
    JwtTokens,
    MqttPublisher,
    ProcessorReload,
>;

#[derive(Clone)]
pub(super) struct FirmwareJobs {
    store: PostgresStore,
    workflow: Arc<RevisionWorkflow>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
    limits: JobLimits,
}

impl FirmwareJobs {
    const UPDATE_MINUTE: u32 = 0;

    pub fn new(
        workflow: Arc<RevisionWorkflow>,
        shutdown: CancellationToken,
        limits: JobLimits,
    ) -> Self {
        Self {
            store: workflow.environments.store.clone(),
            workflow,
            tasks: TaskTracker::new(),
            shutdown,
            limits,
        }
    }

    pub fn start_periodic(&self) {
        let workflow = self.workflow.clone();
        let limits = self.limits.clone();
        drop(self.tasks.spawn(lifecycle::hourly(
            Self::UPDATE_MINUTE,
            self.shutdown.clone(),
            move || {
                let update = UpdateUnitFleet(workflow.clone());
                let limits = limits.clone();
                async move {
                    let Ok(permit) = limits.enter(Job::Firmware) else { return };
                    match permit.execute(update.execute(FirmwareRequestOrigin::Automatic)).await {
                        Ok(summary) => tracing::info!("{summary}"),
                        Err(error) => tracing::warn!(error_code = error.error_code(), %error, "Scheduled firmware update failed"),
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

impl FirmwareScheduler for FirmwareJobs {
    async fn schedule_firmware_fleet(
        &self,
        creator: Uuid,
    ) -> Result<Uuid, crate::use_cases::errors::ApplicationError> {
        let permit = self.limits.enter(Job::Firmware)?;
        let operation = CreateOperation(self.store.clone())
            .execute(creator, OperationKind::UpdateAllUnitsFirmware)
            .await?;
        let update = UpdateUnitFleet(self.workflow.clone());
        let finish = FinishOperation(self.store.clone());
        let shutdown = self.shutdown.clone();
        drop(self.tasks.spawn(async move {
            let outcome = tokio::select! {
                result = permit.execute(update.execute(FirmwareRequestOrigin::Manual)) => result,
                () = shutdown.cancelled() => return,
            };
            if let Err(error) = finish.execute(operation, outcome).await {
                tracing::error!(%operation, %error, "Cannot record firmware operation result");
            }
        }));
        Ok(operation)
    }
}
