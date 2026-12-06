use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Path, State},
    http::StatusCode,
    routing::put,
};
use uuid::Uuid;

use super::{ApiError, SessionHeaders, ValidationIssue, session};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};
use crate::use_cases::telemetry::routing_timing::{
    ReadRoutingTiming, RemoveRoutingTiming, RoutingTiming, RoutingTimings, StartRoutingTiming,
};

const RESOURCE: &str = "/instances/api_e2e/mqtt_routing";

pub fn path(run: Uuid) -> String {
    format!("{RESOURCE}/{run}")
}

pub struct RoutingTimingApi<A, T, S> {
    pub identity: ResolveAgent<T, A>,
    pub start: StartRoutingTiming<S>,
    pub read: ReadRoutingTiming<S>,
    pub remove: RemoveRoutingTiming<S>,
}

impl<A, T, S> RoutingTimingApi<A, T, S>
where
    A: AgentAccounts + 'static,
    T: AgentTokens + 'static,
    S: RoutingTimings + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}{RESOURCE}/{{run}}"),
                put(Self::start).get(Self::read).delete(Self::remove),
            )
            .with_state(Arc::new(self))
    }

    async fn start(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(run): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.start
            .execute(&identity.agent, ValidationIssue::path_uuid("run", &run)?)?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn read(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(run): Path<String>,
    ) -> Result<Json<Option<RoutingTiming>>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Ok(Json(api.read.execute(
            &identity.agent,
            ValidationIssue::path_uuid("run", &run)?,
        )?))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(run): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.remove
            .execute(&identity.agent, ValidationIssue::path_uuid("run", &run)?)?;
        Ok(StatusCode::NO_CONTENT)
    }
}
