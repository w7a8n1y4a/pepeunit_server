pub mod accounts;
pub mod authorization;
pub mod grafana;
pub mod icons;
pub mod login;
pub mod permissions;
pub mod registration;
pub mod telegram;

use std::future::Future;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::identity::{Agent, AgentType, UserAgent, UserRole, UserStatus};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

#[derive(Clone)]
pub struct AgentClaims {
    pub kind: AgentType,
    pub uuid: Option<Uuid>,
    pub domain: Option<String>,
    pub panel_uuid: Option<Uuid>,
    pub has_expiration: bool,
}

pub struct Session {
    pub agent: Agent,
    pub has_expiration: bool,
}

pub struct AccountStatus {
    pub role: UserRole,
    pub status: UserStatus,
}

pub trait AgentTokens: Send + Sync {
    fn verify(&self, token: &str, at: DateTime<Utc>) -> Result<AgentClaims, Fault>;
}

pub trait AgentAccounts: Send + Sync {
    fn user_status(
        &self,
        uuid: Uuid,
    ) -> impl Future<Output = anyhow::Result<Option<AccountStatus>>> + Send;
    fn unit_exists(&self, uuid: Uuid) -> impl Future<Output = anyhow::Result<bool>> + Send;
}

pub trait OwnerAccount: Send + Sync {
    fn owner_uuid(&self) -> impl Future<Output = anyhow::Result<Option<Uuid>>> + Send;
}

#[derive(Clone)]
pub struct ResolveAgent<T, A> {
    pub tokens: T,
    pub accounts: A,
}

impl<T: AgentTokens, A: AgentAccounts> ResolveAgent<T, A> {
    pub async fn execute(
        &self,
        token: Option<&str>,
        at: DateTime<Utc>,
    ) -> Result<Session, ApplicationError> {
        let Some(token) = token.filter(|token| !token.is_empty()) else {
            return Ok(Session {
                agent: Agent::Bot,
                has_expiration: false,
            });
        };
        self.execute_verified(self.tokens.verify(token, at)?).await
    }

    pub(crate) async fn execute_verified(
        &self,
        claims: AgentClaims,
    ) -> Result<Session, ApplicationError> {
        let has_expiration = claims.has_expiration;
        let agent = self.resolve(claims).await?;
        Ok(Session {
            agent,
            has_expiration,
        })
    }

    async fn resolve(&self, claims: AgentClaims) -> Result<Agent, ApplicationError> {
        match claims.kind {
            AgentType::User => {
                let uuid = claims.uuid.ok_or_else(Self::user_missing)?;
                match self.accounts.user_status(uuid).await? {
                    None => Err(Self::user_missing().into()),
                    Some(account) if account.status == UserStatus::Blocked => {
                        Err(Fault::forbidden(
                            ErrorCode::AccessAgentBlockedOrNotFound,
                            "Agent is blocked or not found",
                        )
                        .into())
                    }
                    Some(account) => Ok(Agent::User(UserAgent {
                        uuid,
                        role: account.role,
                    })),
                }
            }
            AgentType::Unit => {
                let uuid = claims.uuid.ok_or_else(Self::unit_missing)?;
                if !self.accounts.unit_exists(uuid).await? {
                    return Err(Self::unit_missing().into());
                }
                Ok(Agent::Unit(uuid))
            }
            AgentType::Backend => claims
                .domain
                .filter(|domain| !domain.is_empty())
                .map(Agent::Backend)
                .ok_or_else(|| Self::invalid_type().into()),
            AgentType::Grafana if claims.uuid.is_some() => {
                Ok(Agent::Grafana(claims.uuid.ok_or_else(Self::invalid_type)?))
            }
            AgentType::GrafanaUnitIo => {
                let uuid = claims.uuid.ok_or_else(Self::invalid_type)?;
                let panel_uuid = claims.panel_uuid.ok_or_else(Self::invalid_type)?;
                Ok(Agent::GrafanaUnitIo { uuid, panel_uuid })
            }
            _ => Err(Self::invalid_type().into()),
        }
    }

    fn user_missing() -> Fault {
        Fault::forbidden(ErrorCode::AccessUserNotFound, "User not found")
    }

    fn unit_missing() -> Fault {
        Fault::forbidden(ErrorCode::AccessUnitNotFound, "Unit not found")
    }

    fn invalid_type() -> Fault {
        Fault::forbidden(ErrorCode::AccessInvalidAgentType, "Invalid agent type")
    }
}
