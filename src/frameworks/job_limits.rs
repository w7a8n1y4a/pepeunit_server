use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};
use uuid::Uuid;

use crate::entities::instances::http_limits::HttpLimits;
use crate::use_cases::errors::{ApplicationError, Fault};

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Job {
    Repository(Option<Uuid>),
    Peer(Option<Uuid>),
    Firmware,
    ApiE2e,
}

#[derive(Clone)]
pub(super) struct JobLimits {
    slots: Arc<Semaphore>,
    active: Arc<Mutex<HashSet<Job>>>,
    deadline: Duration,
}

pub(super) struct JobPermit {
    job: Job,
    limits: JobLimits,
    _slot: OwnedSemaphorePermit,
}

impl JobLimits {
    pub(super) fn new() -> Self {
        Self {
            slots: Arc::new(Semaphore::new(HttpLimits::JOB_MAX_IN_FLIGHT)),
            active: Arc::default(),
            deadline: Duration::from_secs(HttpLimits::JOB_TIMEOUT_SECONDS),
        }
    }

    pub(super) fn enter(&self, job: Job) -> Result<JobPermit, Fault> {
        let slot = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| Fault::overloaded("The instance background operation pool is full"))?;
        let mut active = self
            .active
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if active.iter().any(|running| job.conflicts(*running)) {
            return Err(Fault::overloaded(
                "An overlapping background operation is already running",
            ));
        }
        active.insert(job);
        Ok(JobPermit {
            job,
            limits: self.clone(),
            _slot: slot,
        })
    }
}

impl Job {
    fn conflicts(self, other: Self) -> bool {
        match (self, other) {
            (Self::Repository(a), Self::Repository(b)) | (Self::Peer(a), Self::Peer(b)) => {
                a == b || a.is_none() || b.is_none()
            }
            _ => self == other,
        }
    }
}

impl JobPermit {
    pub(super) async fn execute<T>(
        &self,
        operation: impl Future<Output = Result<T, ApplicationError>>,
    ) -> Result<T, ApplicationError> {
        timeout(self.limits.deadline, operation)
            .await
            .context("Background operation deadline exceeded")?
    }
}

impl Drop for JobPermit {
    fn drop(&mut self) {
        self.limits
            .active
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&self.job);
    }
}
