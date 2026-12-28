pub mod accounts;
pub mod authorization;
pub mod icons;
pub mod login;
pub mod registration;
pub mod telegram;

use std::future::Future;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::identity::{Agent, AgentType, UserAgent, UserRole, UserStatus};
use crate::entities::language::Language;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};

#[derive(Clone)]
pub struct AgentClaims {
    pub kind: AgentType,
    pub uuid: Option<Uuid>,
    pub domain: Option<String>,
    pub expires_at: Option<i64>,
}

pub struct Session {
    pub language: Language,
    pub agent: Agent,
    pub expires_at: Option<i64>,
}

pub struct AccountStatus {
    pub language: Language,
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
                language: Language::default(),
                agent: Agent::Bot,
                expires_at: None,
            });
        };
        self.execute_verified(self.tokens.verify(token, at)?).await
    }

    pub(crate) async fn execute_verified(
        &self,
        claims: AgentClaims,
    ) -> Result<Session, ApplicationError> {
        let expires_at = claims.expires_at;
        let (agent, language) = self.resolve(claims).await?;
        Ok(Session {
            agent,
            expires_at,
            language,
        })
    }

    async fn resolve(&self, claims: AgentClaims) -> Result<(Agent, Language), ApplicationError> {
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
                    Some(account) => Ok((
                        Agent::User(UserAgent {
                            uuid,
                            role: account.role,
                        }),
                        account.language,
                    )),
                }
            }
            AgentType::Unit => {
                let uuid = claims.uuid.ok_or_else(Self::unit_missing)?;
                if !self.accounts.unit_exists(uuid).await? {
                    return Err(Self::unit_missing().into());
                }
                Ok((Agent::Unit(uuid), Language::default()))
            }
            AgentType::Backend => claims
                .domain
                .filter(|domain| !domain.is_empty())
                .map(|domain| (Agent::Backend(domain), Language::default()))
                .ok_or_else(|| Self::invalid_type().into()),
            _ => Err(Self::invalid_type().into()),
        }
    }

    fn user_missing() -> Fault {
        Fault::forbidden(ErrorCode::AccessUserNotFound, "User not found")
    }

    pub(crate) fn unit_missing() -> Fault {
        Fault::forbidden(ErrorCode::AccessUnitNotFound, "Unit not found")
    }

    fn invalid_type() -> Fault {
        Fault::forbidden(ErrorCode::AccessInvalidAgentType, "Invalid agent type")
    }
}
