use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use super::{CreateOperation, FinishOperation, OperationJournal};
use crate::entities::identity::{Agent, UserRole};
use crate::entities::operations::OperationKind;
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::authorization::Authorization;

pub trait InstanceRestart: Send + Sync {
    fn request_after_response(&self);
}

pub trait RestartJournal: OperationJournal {
    fn latest_pending_restart(&self) -> impl Future<Output = Result<Option<Uuid>>> + Send;
}

pub struct RequestInstanceRestart<R, S> {
    pub operations: CreateOperation<R>,
    pub restart: S,
}

pub struct RecordInstanceStarted<R>(pub R);

impl<R: OperationJournal, S: InstanceRestart> RequestInstanceRestart<R, S> {
    pub async fn execute(&self, agent: &Agent) -> Result<(), ApplicationError> {
        let user = Authorization(agent).user(UserRole::Owner)?;
        self.operations
            .execute(user.uuid, OperationKind::RebootInstance)
            .await?;
        self.restart.request_after_response();
        Ok(())
    }
}

impl<R: RestartJournal + Clone> RecordInstanceStarted<R> {
    pub async fn execute(&self) -> Result<()> {
        if let Some(task) = self.0.latest_pending_restart().await? {
            FinishOperation(self.0.clone())
                .execute(task, Ok("Instance started".into()))
                .await?;
        }
        Ok(())
    }
}
