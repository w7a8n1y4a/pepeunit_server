use std::time::Instant;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::identity::{Agent, AgentType};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::identity::authorization::Authorization;

#[derive(Clone, Copy)]
pub struct RoutingTimestamp {
    pub run: Uuid,
    pub received: Instant,
    pub processing_started: Instant,
}

impl RoutingTimestamp {
    pub fn new(run: Uuid) -> Self {
        let received = Instant::now();
        Self {
            run,
            received,
            processing_started: received,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub struct RoutingTiming {
    pub samples: u64,
    pub p95_upper_micros: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_p95_upper_micros: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub publish_p95_upper_micros: Option<u64>,
}

impl RoutingTiming {
    pub const BUDGET_MICROS: u64 = 20_000;

    pub fn p95_rank(samples: u64) -> u64 {
        samples - samples / 20
    }

    pub fn meets_budget(self) -> bool {
        self.p95_upper_micros
            .is_some_and(|micros| micros <= Self::BUDGET_MICROS)
    }
}

pub trait RoutingTimings: Send + Sync {
    fn start(&self, run: Uuid);
    fn read(&self, run: Uuid) -> Option<RoutingTiming>;
    fn remove(&self, run: Uuid);
}

pub struct StartRoutingTiming<S>(pub S);
pub struct ReadRoutingTiming<S>(pub S);
pub struct RemoveRoutingTiming<S>(pub S);

impl<S: RoutingTimings> StartRoutingTiming<S> {
    pub fn execute(&self, agent: &Agent, run: Uuid) -> Result<(), ApplicationError> {
        Authorization(agent).require(&[AgentType::Backend])?;
        self.0.start(run);
        Ok(())
    }
}

impl<S: RoutingTimings> ReadRoutingTiming<S> {
    pub fn execute(
        &self,
        agent: &Agent,
        run: Uuid,
    ) -> Result<Option<RoutingTiming>, ApplicationError> {
        Authorization(agent).require(&[AgentType::Backend])?;
        Ok(self.0.read(run))
    }
}

impl<S: RoutingTimings> RemoveRoutingTiming<S> {
    pub fn execute(&self, agent: &Agent, run: Uuid) -> Result<(), ApplicationError> {
        Authorization(agent).require(&[AgentType::Backend])?;
        self.0.remove(run);
        Ok(())
    }
}
