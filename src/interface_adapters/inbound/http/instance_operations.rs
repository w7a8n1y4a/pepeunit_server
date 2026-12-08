use std::sync::Arc;

use axum::{Router, extract::State, http::StatusCode, routing::post};

use super::{ApiError, SessionHeaders, session};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::operations::{
    OperationJournal,
    api_e2e_launch::{ApiE2eScheduler, ScheduleApiE2eTests},
    restart::{InstanceRestart, RequestInstanceRestart},
};

pub struct InstanceOperationsApi<R, T, D, S> {
    pub identity: ResolveAgent<T, R>,
    pub e2e: ScheduleApiE2eTests<D>,
    pub restart: RequestInstanceRestart<R, S>,
}

impl<R, T, D, S> InstanceOperationsApi<R, T, D, S>
where
    R: AgentAccounts + OperationJournal + 'static,
    T: AgentTokens + 'static,
    D: ApiE2eScheduler + 'static,
    S: InstanceRestart + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(&format!("{prefix}/instance/restart"), post(Self::restart))
            .route(
                &format!("{prefix}/maintenance/test-runs"),
                post(Self::launch),
            )
            .route(&format!("{prefix}/instances/reboot"), post(Self::restart))
            .route(
                &format!("{prefix}/instances/integration_tests"),
                post(Self::launch),
            )
            .with_state(Arc::new(self))
    }

    async fn restart(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.restart.execute(&identity.agent).await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn launch(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.e2e.execute(&identity.agent).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}
