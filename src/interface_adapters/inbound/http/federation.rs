use std::sync::Arc;

use super::{ApiError, SessionHeaders, ValidationIssue, session};
use crate::entities::federation::{Peer, PeerTrust};
use crate::use_cases::{
    federation::{
        collection::FederationRuntime,
        management::{
            ChangePeerTrust, FederationScheduler, PeerManagement, PeerScan, RegisterPeer,
            RemovePeer, SchedulePeerScan,
        },
    },
    identity::{AgentAccounts, AgentTokens, ResolveAgent},
};
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::{patch, post},
};

pub struct FederationApi<R, T, S> {
    pub identity: ResolveAgent<T, R>,
    pub register: RegisterPeer<R>,
    pub change: ChangePeerTrust<R>,
    pub remove: RemovePeer<R>,
    pub scan: SchedulePeerScan<R, S>,
}

impl<R, T, S> FederationApi<R, T, S>
where
    R: AgentAccounts + PeerManagement + FederationRuntime + 'static,
    T: AgentTokens + 'static,
    S: FederationScheduler + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/peers/{{uuid}}/scan"),
                post(Self::scan_one),
            )
            .route(&format!("{prefix}/peers/scan"), post(Self::scan_all))
            .route(&format!("{prefix}/peers"), post(Self::register))
            .route(
                &format!("{prefix}/peers/{{uuid}}"),
                patch(Self::change).delete(Self::remove),
            )
            .route(
                &format!("{prefix}/peers/scan/{{uuid}}"),
                post(Self::scan_one),
            )
            .route(&format!("{prefix}/peers/scan_all"), post(Self::scan_all))
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn register(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<Peer>), ApiError> {
        let fields = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(fields).map_err(ValidationIssue::into_request)?;
        let url = ValidationIssue::text(&fields, "url").map_err(ValidationIssue::into_request)?;
        let peer = api.register.execute(&identity.agent, &url).await?;
        Ok((StatusCode::CREATED, Json(peer)))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: Bytes,
    ) -> Result<Json<Peer>, ApiError> {
        const TRUST: &str = "trust_status";
        let fields = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let fields = ValidationIssue::object(fields).map_err(ValidationIssue::into_request)?;
        let value = ValidationIssue::required_field(&fields, TRUST)
            .map_err(ValidationIssue::into_request)?;
        let trust = value.as_str().and_then(PeerTrust::parse).ok_or_else(|| {
            let [trust, pending, blocking] = PeerTrust::ALL.map(PeerTrust::as_wire);
            ValidationIssue::enum_value(
                ["body", TRUST],
                value.clone(),
                format!("'{trust}', '{pending}' or '{blocking}'"),
            )
            .into_request()
        })?;
        Ok(Json(
            api.change.execute(&identity.agent, uuid, trust).await?,
        ))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.remove
            .execute(&identity.agent, ValidationIssue::path_uuid("uuid", &uuid)?)
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn scan_one(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        api.scan
            .execute(&identity.agent, PeerScan::One(uuid))
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn scan_all(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        api.scan.execute(&identity.agent, PeerScan::All).await?;
        Ok(StatusCode::NO_CONTENT)
    }
}
