use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::identity::{Agent, UserRole};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::authorization::Authorization;

pub trait ApiE2eScheduler: Send + Sync {
    fn schedule(&self, owner: Uuid) -> impl Future<Output = Result<Uuid, ApplicationError>> + Send;
}

pub struct ScheduleApiE2eTests<R>(pub R);

impl<R: ApiE2eScheduler> ScheduleApiE2eTests<R> {
    pub async fn execute(&self, agent: &Agent) -> Result<Uuid, ApplicationError> {
        let owner = Authorization(agent).user(UserRole::Owner)?;
        self.0.schedule(owner.uuid).await
    }
}
