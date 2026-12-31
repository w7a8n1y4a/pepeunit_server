use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    response::Response,
    routing::post,
};
use serde_json::json;

use super::{ApiError, SessionHeaders, ValidationIssue, private_json, session};
use crate::use_cases::{
    ethereum::{EthereumWallet, WalletAccounts, WalletRequest, WalletResponse, WalletSignatures},
    identity::{AgentAccounts, AgentTokens, ResolveAgent},
};

pub struct WalletApi<R, T, S> {
    pub identity: ResolveAgent<T, R>,
    pub wallet: EthereumWallet<R, S>,
}

impl<R, T, S> WalletApi<R, T, S>
where
    R: AgentAccounts + WalletAccounts + 'static,
    T: AgentTokens + 'static,
    S: WalletSignatures + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/billing/wallet/challenge"),
                post(Self::challenge),
            )
            .route(&format!("{prefix}/billing/wallet/bind"), post(Self::bind))
            .layer(DefaultBodyLimit::max(2048))
            .with_state(Arc::new(self))
    }

    async fn challenge(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Response, ApiError> {
        let session = session(&api.identity, &headers).await?;
        let body = ValidationIssue::body(&headers, &bytes)?;
        let [address] = ValidationIssue::strings(body, ["eth_address"], Vec::new())?;
        let response = api
            .wallet
            .execute(&session.agent, &address, WalletRequest::Challenge)
            .await?;
        Ok(Self::render(response))
    }

    async fn bind(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Response, ApiError> {
        let session = session(&api.identity, &headers).await?;
        let body = ValidationIssue::body(&headers, &bytes)?;
        let [address, signature] =
            ValidationIssue::strings(body, ["eth_address", "signature"], Vec::new())?;
        let response = api
            .wallet
            .execute(
                &session.agent,
                &address,
                WalletRequest::Bind {
                    signature: &signature,
                },
            )
            .await?;
        Ok(Self::render(response))
    }

    fn render(response: WalletResponse) -> Response {
        private_json(match response {
            WalletResponse::Challenge(challenge) => json!({
                "message": challenge.message,
                "expires_at": challenge.expires_at,
            }),
            WalletResponse::Bound { address, bound_at } => json!({
                "eth_address": address,
                "eth_bound_at": bound_at,
            }),
        })
    }
}
