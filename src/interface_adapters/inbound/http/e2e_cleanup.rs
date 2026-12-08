use std::sync::Arc;

use axum::{
    Router,
    extract::{Path, RawQuery, State},
    http::StatusCode,
    routing::delete,
};
use serde_json::Value;

use super::{ApiError, Query, SessionHeaders, ValidationIssue, session};
use crate::use_cases::devices::unit_management::{ProcessorNotifier, UnitHistory};
use crate::use_cases::identity::{
    AgentAccounts, AgentTokens, ResolveAgent, registration::GrafanaOrganizations,
};
use crate::use_cases::operations::api_e2e_cleanup::{
    ApiE2eNames, ClearApiE2eData, E2eCleanupStore, RemoveTestAccount,
};

pub struct ApiE2eCleanupApi<R, T, H, G, P> {
    pub identity: ResolveAgent<T, R>,
    pub remove_account: RemoveTestAccount<R, H, G, P>,
    pub clear: ClearApiE2eData<R, H, G, P>,
}

impl<R, T, H, G, P> ApiE2eCleanupApi<R, T, H, G, P>
where
    R: E2eCleanupStore + AgentAccounts + 'static,
    T: AgentTokens + 'static,
    H: UnitHistory + 'static,
    G: GrafanaOrganizations + 'static,
    P: ProcessorNotifier + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/maintenance/test-users/{{uuid}}"),
                delete(Self::remove_account),
            )
            .route(
                &format!("{prefix}/maintenance/test-data"),
                delete(Self::clear),
            )
            .route(
                &format!("{prefix}/users/api_e2e/{{uuid}}"),
                delete(Self::remove_account),
            )
            .route(
                &format!("{prefix}/instances/api_e2e_data"),
                delete(Self::clear),
            )
            .with_state(Arc::new(self))
    }

    async fn remove_account(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let query = Query::new(query.as_deref());
        let digest = query.one("hash_public_key").ok_or_else(|| {
            ValidationIssue::missing(["query", "hash_public_key"], Value::Null).into_request()
        })?;
        api.remove_account
            .execute(&identity.agent, uuid, digest)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn clear(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let query = Query::new(query.as_deref());
        let run = query.one("run_id");
        if let Some(run) = run
            && (run.len() != 7
                || !run
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)))
        {
            return Err(ValidationIssue::pattern(
                ["query", "run_id"],
                run,
                format!("^{}$", ApiE2eNames::RUN_ID),
            )
            .into_request());
        }
        api.clear.execute(&identity.agent, run).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}
