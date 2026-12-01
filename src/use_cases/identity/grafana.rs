use std::future::Future;

use anyhow::Result;
use chrono::{TimeDelta, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    accounts::ReadUser,
    authorization::Authorization,
    registration::{EnsureGrafanaOrganization, GrafanaAccounts, GrafanaOrganizations},
};
use crate::entities::{
    identity::{Agent, AgentType, UserRole, UserStatus},
    shared::error_code::ErrorCode,
};
use crate::use_cases::errors::{ApplicationError, Fault};

pub trait GrafanaTokens: Send + Sync {
    fn login_ticket(&self) -> Result<String>;
    fn grafana_session(&self, user: Uuid, expires: i64) -> Result<String>;
    fn grafana_datasource(&self, io: Uuid, panel: Uuid) -> Result<String>;
}

#[derive(Deserialize, Serialize)]
pub struct GrafanaTicket {
    pub token: String,
    pub path: Option<String>,
}

pub trait GrafanaTickets: Send + Sync {
    fn store_ticket(
        &self,
        key: &str,
        ticket: GrafanaTicket,
        ttl: u64,
    ) -> impl Future<Output = Result<()>> + Send;
    fn redeem_ticket(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<GrafanaTicket>>> + Send;
}

#[derive(Clone, Copy)]
pub enum GrantKind {
    AuthorizationCode,
    AccessToken,
}

impl GrantKind {
    pub fn key(self) -> &'static str {
        match self {
            Self::AuthorizationCode => "grafana_authorization_code",
            Self::AccessToken => "grafana_access_token",
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct GrafanaProfile {
    pub uuid: Uuid,
    pub name: String,
    pub organization: String,
}

pub trait GrafanaGrants: Send + Sync {
    fn store_grant(
        &self,
        kind: GrantKind,
        key: &str,
        profile: GrafanaProfile,
        ttl: u64,
    ) -> impl Future<Output = Result<()>> + Send;
    fn take_grant(
        &self,
        kind: GrantKind,
        key: &str,
    ) -> impl Future<Output = Result<Option<GrafanaProfile>>> + Send;
}

#[derive(PartialEq, Eq)]
pub struct GrafanaClient {
    pub client_id: String,
    pub redirect_uri: String,
}

impl GrafanaClient {
    pub const ID: &str = "grafana";
}

#[derive(Serialize)]
pub struct IssuedGrafanaTicket {
    pub ticket: String,
    pub expires_in: u64,
}

#[derive(Serialize)]
pub struct GrafanaAccessToken {
    pub access_token: String,
    pub token_type: GrafanaTokenType,
    pub expires_in: u64,
}

#[derive(Serialize)]
pub enum GrafanaTokenType {
    Bearer,
}

pub struct IssueGrafanaTicket<R, T, S> {
    pub runtime: R,
    pub tokens: T,
    pub tickets: S,
}

pub struct RedeemGrafanaTicket<R, S> {
    pub runtime: R,
    pub tickets: S,
}

pub struct AuthorizeGrafanaClient<R, G, S> {
    pub configured: GrafanaClient,
    pub accounts: R,
    pub users: ReadUser<R>,
    pub grafana: G,
    pub grants: S,
}

pub struct ExchangeGrafanaCode<S>(pub S);

pub struct ReadGrafanaProfile<R, S> {
    pub runtime: R,
    pub grants: S,
}

pub const GRAFANA_SESSION_SECONDS: i64 = 120;

impl<R: GrafanaAccounts, T: GrafanaTokens, S: GrafanaTickets> IssueGrafanaTicket<R, T, S> {
    const TICKET_TTL_SECONDS: u64 = 60;

    pub async fn execute(
        &self,
        agent: &Agent,
        path: Option<String>,
    ) -> Result<IssuedGrafanaTicket, ApplicationError> {
        ensure_grafana_enabled(&self.runtime).await?;
        let user = Authorization(agent).user(UserRole::User)?.uuid;
        let expires = Utc::now() + TimeDelta::seconds(GRAFANA_SESSION_SECONDS);
        let token = self.tokens.grafana_session(user, expires.timestamp())?;
        let ticket = self.tokens.login_ticket()?;
        self.tickets
            .store_ticket(
                &ticket,
                GrafanaTicket { token, path },
                Self::TICKET_TTL_SECONDS,
            )
            .await?;
        Ok(IssuedGrafanaTicket {
            ticket,
            expires_in: Self::TICKET_TTL_SECONDS,
        })
    }
}

impl<R: GrafanaAccounts, S: GrafanaTickets> RedeemGrafanaTicket<R, S> {
    pub async fn execute(&self, ticket: &str) -> Result<Option<GrafanaTicket>> {
        if !self.runtime.grafana_enabled().await? {
            return Ok(None);
        }
        self.tickets.redeem_ticket(ticket).await
    }
}

impl<R: GrafanaAccounts, G: GrafanaOrganizations, S: GrafanaGrants>
    AuthorizeGrafanaClient<R, G, S>
{
    const CODE_TTL_SECONDS: u64 = 60;

    pub async fn execute(
        &self,
        agent: &Agent,
        client: &GrafanaClient,
    ) -> Result<Option<String>, ApplicationError> {
        if *client != self.configured {
            return Ok(None);
        }
        ensure_grafana_enabled(&self.accounts).await?;
        Authorization(agent).require(&[AgentType::Grafana])?;
        let Agent::Grafana(uuid) = *agent else {
            unreachable!("Grafana agent passed authorization");
        };
        let profile = self.users.execute(agent, uuid).await?;
        if profile.status == UserStatus::Blocked {
            return Err(Fault::forbidden(
                ErrorCode::AccessAgentBlockedOrNotFound,
                "Agent is blocked or not found",
            )
            .into());
        }
        let profile =
            EnsureGrafanaOrganization::execute(&self.accounts, &self.grafana, profile).await?;
        let code = Uuid::new_v4().to_string();
        self.grants
            .store_grant(
                GrantKind::AuthorizationCode,
                &code,
                GrafanaProfile {
                    uuid,
                    name: profile
                        .login
                        .filter(|login| !login.is_empty())
                        .unwrap_or_else(|| uuid.to_string()),
                    organization: profile.hash_public_key,
                },
                Self::CODE_TTL_SECONDS,
            )
            .await?;
        Ok(Some(code))
    }
}

impl<S: GrafanaGrants> ExchangeGrafanaCode<S> {
    const ACCESS_TTL_SECONDS: u64 = 60;

    pub async fn execute(&self, code: &str) -> Result<Option<GrafanaAccessToken>> {
        let Some(profile) = self
            .0
            .take_grant(GrantKind::AuthorizationCode, code)
            .await?
        else {
            return Ok(None);
        };
        let token = Uuid::new_v4().to_string();
        self.0
            .store_grant(
                GrantKind::AccessToken,
                &token,
                profile,
                Self::ACCESS_TTL_SECONDS,
            )
            .await?;
        Ok(Some(GrafanaAccessToken {
            access_token: token,
            token_type: GrafanaTokenType::Bearer,
            expires_in: Self::ACCESS_TTL_SECONDS,
        }))
    }
}

impl<R: GrafanaAccounts, S: GrafanaGrants> ReadGrafanaProfile<R, S> {
    pub async fn execute(&self, token: &str) -> Result<Option<GrafanaProfile>> {
        if !self.runtime.grafana_enabled().await? {
            return Ok(None);
        }
        self.grants.take_grant(GrantKind::AccessToken, token).await
    }
}

pub async fn ensure_grafana_enabled(
    runtime: &impl GrafanaAccounts,
) -> Result<(), ApplicationError> {
    if !runtime.grafana_enabled().await? {
        return Err(Fault::feature_disabled().into());
    }
    Ok(())
}
