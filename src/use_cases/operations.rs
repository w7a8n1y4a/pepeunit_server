use std::{future::Future, time::Duration};

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use crate::entities::{
    operations::{OperationKind, OperationTargets},
    shared::error_code::ErrorCode,
};
use crate::use_cases::errors::{ApplicationError, Fault};

pub trait OperationJournal: Send + Sync {
    fn start_operation(
        &self,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
    ) -> impl Future<Output = Result<Uuid>> + Send;
    fn finish_operation(
        &self,
        uuid: Uuid,
        outcome: Result<String, String>,
        time: NaiveDateTime,
    ) -> impl Future<Output = Result<()>> + Send {
        self.finish_with_targets(uuid, outcome, time, OperationTargets::default())
    }
    fn finish_with_targets(
        &self,
        uuid: Uuid,
        outcome: Result<String, String>,
        time: NaiveDateTime,
        targets: OperationTargets,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait CooledOperationJournal: OperationJournal {
    fn start_operation_after_cooldown(
        &self,
        creator: Uuid,
        kind: OperationKind,
        time: NaiveDateTime,
        cooldown: Duration,
    ) -> impl Future<Output = Result<Uuid, ApplicationError>> + Send;
}

pub struct OperationCooldown {
    pub kind: OperationKind,
    pub now: NaiveDateTime,
    pub minimum: Duration,
}

impl OperationCooldown {
    pub fn check(&self, previous: NaiveDateTime) -> Result<(), Fault> {
        let elapsed = (self.now - previous).as_seconds_f64();
        if elapsed > self.minimum.as_secs_f64() {
            return Ok(());
        }
        Err(Fault::operation_task_invalid(
            ErrorCode::OperationTaskCooldown,
            format!(
                "Operation {} is not available, last run was {:.0} s ago, but it should have taken at least {:.0} s",
                self.kind.as_wire(),
                elapsed.round_ties_even(),
                self.minimum.as_secs_f64().round_ties_even()
            ),
        ))
    }
}

pub struct CreateOperation<R>(pub R);
pub struct FinishOperation<R>(pub R);

impl<R: OperationJournal> CreateOperation<R> {
    pub async fn execute(&self, creator: Uuid, kind: OperationKind) -> Result<Uuid> {
        self.0
            .start_operation(creator, kind, Utc::now().naive_utc())
            .await
    }
}

impl<R: CooledOperationJournal> CreateOperation<R> {
    pub async fn execute_after_cooldown(
        &self,
        creator: Uuid,
        kind: OperationKind,
        cooldown: Duration,
    ) -> Result<Uuid, ApplicationError> {
        self.0
            .start_operation_after_cooldown(creator, kind, Utc::now().naive_utc(), cooldown)
            .await
    }
}

impl<R: OperationJournal> FinishOperation<R> {
    pub async fn execute(
        &self,
        uuid: Uuid,
        outcome: Result<String, ApplicationError>,
    ) -> Result<()> {
        self.execute_with_targets(uuid, outcome, OperationTargets::default())
            .await
    }

    pub async fn execute_with_targets(
        &self,
        uuid: Uuid,
        outcome: Result<String, ApplicationError>,
        targets: OperationTargets,
    ) -> Result<()> {
        self.0
            .finish_with_targets(
                uuid,
                outcome.map_err(|error| error.to_string()),
                Utc::now().naive_utc(),
                targets,
            )
            .await
    }
}
pub mod api_e2e_cleanup;
pub mod api_e2e_launch;
pub mod restart;
