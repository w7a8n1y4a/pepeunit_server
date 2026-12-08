use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    routing::post,
};
use serde::Serialize;

use super::{ApiError, SessionHeaders, ValidationIssue, post_only, session};
use crate::use_cases::identity::login::{
    AuthenticateUser, IssueLoginChallenge, LoginAccounts, LoginTokens, PendingChallenges,
    VerifyIdentitySignature,
};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};

pub struct LoginApi<A, T, P, V> {
    pub identity: ResolveAgent<T, A>,
    pub challenge: IssueLoginChallenge<A, T, P>,
    pub authenticate: AuthenticateUser<A, T, P, V>,
}

#[derive(Serialize)]
struct ChallengeResponse {
    challenge: String,
}

#[derive(Serialize)]
struct TokenResponse {
    token: String,
}

impl<A, T, P, V> LoginApi<A, T, P, V>
where
    A: LoginAccounts + AgentAccounts + 'static,
    T: LoginTokens + AgentTokens + 'static,
    P: PendingChallenges + 'static,
    V: VerifyIdentitySignature + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        Router::new()
            .route(
                &format!("{prefix}/auth/token"),
                post(Self::authenticate).fallback(post_only),
            )
            .route(
                &format!("{prefix}/auth/challenge"),
                post(Self::issue_challenge).fallback(post_only),
            )
            .route(
                &format!("{prefix}/users/auth"),
                post(Self::authenticate).fallback(post_only),
            )
            .route(
                &format!("{prefix}/users/auth/challenge"),
                post(Self::issue_challenge).fallback(post_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn issue_challenge(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Json<ChallengeResponse>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let [hash_public_key] = ValidationIssue::strings(body, ["hash_public_key"], Vec::new())?;
        let challenge = api
            .challenge
            .execute(&identity.agent, &hash_public_key)
            .await?;
        Ok(Json(ChallengeResponse { challenge }))
    }

    async fn authenticate(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<Json<TokenResponse>, ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let [challenge, signature] =
            ValidationIssue::strings(body, ["challenge", "signature"], Vec::new())?;
        let token = api
            .authenticate
            .execute(&identity.agent, &challenge, &signature)
            .await?;
        Ok(Json(TokenResponse { token }))
    }
}
