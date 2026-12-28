use crate::{
    entities::{identity::UserRole, shared::error_code::ErrorCode},
    interface_adapters::federation::Federation,
    use_cases::{
        errors::{ApplicationError, Fault},
        federation::{
            can_moderate,
            protocol::{Command, public_address},
        },
        identity::authorization::Authorization,
    },
};
use serde_json::Value;
use std::{sync::Arc, time::Duration};

use super::{
    ApiError, PeerResponse, Query, SessionHeaders, ValidationIssue, ValidationResponse, session,
};
use crate::entities::federation::PeerTrust;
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
    Extension, Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, RawQuery, State},
    http::StatusCode,
    routing::{get, patch, post},
};

pub struct FederationApi<R, T, S> {
    pub network: Federation,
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
        let mut router = Router::new();
        for (resource, command) in [
            ("search-users", Command::SearchUsers),
            ("search-units", Command::SearchUnits),
            ("list-unit-io", Command::ListUnitIO),
        ] {
            let handler = post(Self::search).layer(Extension(command));
            for group in ["federation", "peers"] {
                router = router.route(
                    &format!("{prefix}/{group}/{{uuid}}/{resource}"),
                    handler.clone(),
                );
            }
        }
        router
            .route(&format!("{prefix}/federation/summary"), get(Self::summary))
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
            .layer(DefaultBodyLimit::max(64 * 1024))
            .with_state(Arc::new(self))
    }

    async fn summary(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Json<Value>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Authorization(&identity.agent)
            .user(UserRole::User)
            .map_err(ApplicationError::from)?;
        Ok(Json(
            api.network.summary(can_moderate(&identity.agent)).await?,
        ))
    }
    async fn search(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        Extension(cmd): Extension<Command>,
        body: Bytes,
    ) -> Result<Json<Value>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        Authorization(&identity.agent)
            .user(UserRole::User)
            .map_err(ApplicationError::from)?;
        let id = ValidationIssue::path_uuid("uuid", &uuid)?;
        let fields = ValidationIssue::body(&headers, &body)?;
        let body =
            Value::Object(ValidationIssue::object(fields).map_err(ValidationIssue::into_request)?);
        api.network
            .search(id, cmd, body)
            .await
            .map(Json)
            .map_err(|e| {
                let code = e.to_string();
                let public = match code.as_str() {
                    "InvalidRequest"
                    | "RouteUnavailable"
                    | "PeerTrustRequired"
                    | "StreamClosed"
                    | "RequestTimeout"
                    | "UnitUuidInvalid"
                    | "UnitNotFound"
                    | "ResponseTooLarge"
                    | "FederationDisabled"
                    | "PeerRateLimitExceeded" => code,
                    _ => "PeerCollectionFailed".into(),
                };
                ApplicationError::from(Fault::peer_invalid(ErrorCode::PeerCollectionFailed, public))
                    .into()
            })
    }
    async fn register(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        body: Bytes,
    ) -> Result<(StatusCode, Json<PeerResponse>), ApiError> {
        let fields = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let fields = ValidationIssue::object(fields).map_err(ValidationIssue::into_request)?;
        let url = ValidationIssue::text(&fields, "url").map_err(ValidationIssue::into_request)?;
        api.register
            .0
            .federation_settings()
            .await?
            .enabled()
            .map_err(ApplicationError::from)?;
        if let Ok(address) = public_address(&url)
            && api.network.own_address() == Some(address.as_str())
        {
            return Err(ApplicationError::from(Fault::peer_invalid(
                ErrorCode::PeerUrlEndpoint,
                "Local address",
            ))
            .into());
        }
        let peer = api.register.execute(&identity.agent, &url).await?;
        api.network.wake();
        Ok((
            StatusCode::CREATED,
            Json(PeerResponse::new(peer, &api.network)),
        ))
    }

    async fn change(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        body: Bytes,
    ) -> Result<Json<PeerResponse>, ApiError> {
        const TRUST: &str = "trust_status";
        let fields = ValidationIssue::body(&headers, &body)?;
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let fields = ValidationIssue::object(fields).map_err(ValidationIssue::into_request)?;
        let value = ValidationIssue::required_field(&fields, TRUST)
            .map_err(ValidationIssue::into_request)?;
        let trust = value.as_str().and_then(PeerTrust::parse).ok_or_else(|| {
            let [trust, pending, _, blocking] = PeerTrust::ALL.map(PeerTrust::as_wire);
            ValidationIssue::enum_value(
                ["body", TRUST],
                value.clone(),
                format!("'{trust}', '{pending}' or '{blocking}'"),
            )
            .into_request()
        })?;
        let peer = api
            .change
            .execute(
                &identity.agent,
                uuid,
                trust,
                fields.get("instance_key_hash").and_then(|v| v.as_str()),
                fields.get("block_reason").and_then(|v| v.as_str()),
            )
            .await?;
        if let Some(hash) = &peer.instance_key_hash {
            api.network.disconnect(hash);
        }
        api.network.wake();
        Ok(Json(PeerResponse::new(peer, &api.network)))
    }

    async fn remove(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", &uuid)?;
        let removed = api.remove.execute(&identity.agent, uuid).await?;
        if let Some(hash) = removed.instance_key_hash {
            api.network.disconnect(&hash);
        }
        Ok(StatusCode::NO_CONTENT)
    }

    const SCAN_WAIT: Duration = Duration::from_secs(15);

    async fn scan_one(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        api.schedule(headers, Some(uuid), query).await
    }

    async fn scan_all(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        RawQuery(query): RawQuery,
    ) -> Result<StatusCode, ApiError> {
        api.schedule(headers, None, query).await
    }

    async fn schedule(
        &self,
        headers: SessionHeaders,
        uuid: Option<String>,
        query: Option<String>,
    ) -> Result<StatusCode, ApiError> {
        let identity = session(&self.identity, &headers).await?;
        let scan = match uuid {
            Some(uuid) => PeerScan::One(ValidationIssue::path_uuid("uuid", &uuid)?),
            None => PeerScan::All,
        };
        let mut detail = Vec::new();
        let wait = Query::new(query.as_deref())
            .boolean("wait", &mut detail)
            .unwrap_or_default();
        if !detail.is_empty() {
            return Err(ApiError::Request(ValidationResponse { detail }));
        }
        let job = self.scan.execute(&identity.agent, scan).await?;
        if wait {
            match tokio::time::timeout(Self::SCAN_WAIT, job.completion).await {
                Ok(result) => result?,
                Err(_) => return Ok(StatusCode::ACCEPTED),
            }
        }
        Ok(StatusCode::NO_CONTENT)
    }
}
