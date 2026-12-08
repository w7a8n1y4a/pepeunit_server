use std::sync::Arc;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    routing::{get, patch, post, put},
};
use url::form_urlencoded;

use super::{ApiError, SessionHeaders, ValidationIssue, get_only, session, users::UserResponse};
use crate::entities::identity::{UserRole, UserStatus};
use crate::use_cases::identity::{
    AgentAccounts, AgentTokens, ResolveAgent,
    icons::IconImages,
    registration::{
        AccessChange, AccountAccess, AccountRegistration, ChangeAccountAccess, GrafanaAccounts,
        GrafanaOrganizations, IdentityEnrollment, RefreshAccountMenu, RegisterUser,
    },
    telegram::{
        OfferTelegramVerification, START_COMMAND, TelegramRuntime, TelegramVerificationCodes,
    },
};

pub struct AccountWritesApi<R, T, V, I, G, B, C> {
    pub identity: ResolveAgent<T, R>,
    pub register: RegisterUser<R, V, I, G>,
    pub access: ChangeAccountAccess<R, B>,
    pub verification: OfferTelegramVerification<R, C>,
}

impl<R, T, V, I, G, B, C> AccountWritesApi<R, T, V, I, G, B, C>
where
    R: AccountRegistration
        + AccountAccess
        + GrafanaAccounts
        + TelegramRuntime
        + AgentAccounts
        + 'static,
    T: AgentTokens + 'static,
    V: IdentityEnrollment + 'static,
    I: IconImages + 'static,
    G: GrafanaOrganizations + 'static,
    B: RefreshAccountMenu + 'static,
    C: TelegramVerificationCodes + 'static,
{
    pub fn router(self, prefix: &str) -> Router {
        let base = format!("{prefix}/users");
        Router::new()
            .route(
                &format!("{prefix}/users/{{uuid}}/admin"),
                put(Self::grant).delete(Self::revoke),
            )
            .route(
                &format!("{prefix}/users/{{uuid}}/block"),
                put(Self::block).delete(Self::unblock),
            )
            .route(
                &format!("{prefix}/auth/telegram-link"),
                post(Self::verification).fallback(super::post_only),
            )
            .route(&base, post(Self::register))
            .route(&format!("{base}/grant_admin/{{uuid}}"), patch(Self::grant))
            .route(
                &format!("{base}/revoke_admin/{{uuid}}"),
                patch(Self::revoke),
            )
            .route(&format!("{base}/block/{{uuid}}"), patch(Self::block))
            .route(&format!("{base}/unblock/{{uuid}}"), patch(Self::unblock))
            .route(
                &format!("{base}/generate_verification_link/"),
                get(Self::verification).head(get_only),
            )
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::new(self))
    }

    async fn register(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        bytes: Bytes,
    ) -> Result<(StatusCode, Json<UserResponse>), ApiError> {
        let body = ValidationIssue::body(&headers, &bytes)?;
        let identity = session(&api.identity, &headers).await?;
        let [key] = ValidationIssue::strings(body, ["public_key"], Vec::new())?;
        let user = api.register.execute(&identity.agent, &key).await?;
        Ok((StatusCode::CREATED, Json(user.into())))
    }

    async fn grant(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<UserResponse>, ApiError> {
        Ok(Json(
            api.update(&headers, &uuid, AccessChange::Role(UserRole::Admin))
                .await?,
        ))
    }

    async fn revoke(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<Json<UserResponse>, ApiError> {
        Ok(Json(
            api.update(&headers, &uuid, AccessChange::Role(UserRole::User))
                .await?,
        ))
    }

    async fn block(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        api.update(&headers, &uuid, AccessChange::Status(UserStatus::Blocked))
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn unblock(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
        Path(uuid): Path<String>,
    ) -> Result<StatusCode, ApiError> {
        api.update(&headers, &uuid, AccessChange::Status(UserStatus::Active))
            .await?;
        Ok(StatusCode::NO_CONTENT)
    }

    async fn update(
        &self,
        headers: &SessionHeaders,
        uuid: &str,
        change: AccessChange,
    ) -> Result<UserResponse, ApiError> {
        let identity = session(&self.identity, headers).await?;
        let uuid = ValidationIssue::path_uuid("uuid", uuid)?;
        Ok(self
            .access
            .execute(&identity.agent, uuid, change)
            .await?
            .into())
    }

    async fn verification(
        State(api): State<Arc<Self>>,
        headers: SessionHeaders,
    ) -> Result<Json<String>, ApiError> {
        let identity = session(&api.identity, &headers).await?;
        let verification = api.verification.execute(&identity.agent).await?;
        let query = form_urlencoded::Serializer::new(String::new())
            .append_pair(START_COMMAND, &verification.code)
            .finish();
        Ok(Json(format!("{}?{query}", verification.link)))
    }
}
