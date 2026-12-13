use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::devices::topics::{Direction, MqttAction};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};

pub struct TopicOwner {
    pub unit_uuid: Uuid,
    pub direction: Direction,
}

pub struct MqttPermit {
    pub expires_at: Option<i64>,
}

pub trait MqttTopics: Send + Sync {
    fn owner(&self, uuid: Uuid) -> impl Future<Output = Result<Option<TopicOwner>>> + Send;
}

pub struct AuthorizeMqttTopic<A, T> {
    pub identity: ResolveAgent<T, A>,
    pub topics: A,
    pub domain: String,
}

impl<A: MqttTopics + AgentAccounts, T: AgentTokens> AuthorizeMqttTopic<A, T> {
    pub async fn connect(
        &self,
        token: &str,
        at: DateTime<Utc>,
    ) -> Result<MqttPermit, ApplicationError> {
        let (_, permit) = self.authenticate(token, at).await?;
        Ok(permit)
    }

    pub async fn execute(
        &self,
        token: &str,
        topic: &str,
        action: MqttAction,
        at: DateTime<Utc>,
    ) -> Result<MqttPermit, ApplicationError> {
        let (unit, permit) = self.authenticate(token, at).await?;
        let (domain, address) = topic.split_once('/').unwrap_or((topic, ""));
        if domain != self.domain {
            return Err(Fault::invalid(
                ErrorCode::MqttTopicDomain,
                "MQTT topic belongs to another instance",
            )
            .into());
        }
        if address.is_empty() || address.contains('/') {
            return Err(Fault::invalid(
                ErrorCode::MqttTopicStruct,
                "MQTT topic must contain exactly two levels",
            )
            .into());
        }
        if unit.is_none() && action == MqttAction::Subscribe && address == "+" {
            return Ok(permit);
        }
        let uuid = Uuid::try_parse(address).map_err(|_| {
            Fault::invalid(
                ErrorCode::UnitIoUuidInvalid,
                format!("Unit IO '{address}' is not a UUID"),
            )
        })?;
        if uuid
            .as_hyphenated()
            .encode_lower(&mut Uuid::encode_buffer())
            != address
        {
            return Err(Fault::invalid(
                ErrorCode::MqttTopicStruct,
                "MQTT topic must contain a canonical UnitIO UUID",
            )
            .into());
        }
        let owner =
            self.topics.owner(uuid).await?.ok_or_else(|| {
                Fault::invalid(ErrorCode::UnitIoNotFound, "Unit IO does not exist")
            })?;
        if unit.is_some_and(|uuid| uuid != owner.unit_uuid) {
            return Err(Fault::forbidden(
                ErrorCode::AccessDockedUnitOnly,
                "MQTT topic belongs to another Unit",
            )
            .into());
        }
        let allowed = match (unit, action) {
            (None, MqttAction::Subscribe) => false,
            (Some(_), MqttAction::Publish) => owner.direction == Direction::Output,
            _ => owner.direction == Direction::Input,
        };
        if !allowed {
            return Err(Fault::forbidden(
                ErrorCode::AccessTopicDestinationInvalid,
                "MQTT action is forbidden for this topic",
            )
            .into());
        }
        Ok(permit)
    }

    async fn authenticate(
        &self,
        token: &str,
        at: DateTime<Utc>,
    ) -> Result<(Option<Uuid>, MqttPermit), ApplicationError> {
        let claims = self.identity.tokens.verify(token, at)?;
        if !matches!(claims.kind, AgentType::Backend | AgentType::Unit) {
            return Err(Self::invalid_agent().into());
        }
        let session = self.identity.execute_verified(claims).await?;
        let unit = match session.agent {
            Agent::Backend(domain) if domain == self.domain => None,
            Agent::Backend(_) => {
                return Err(Fault::invalid(
                    ErrorCode::MqttTopicDomain,
                    "MQTT token belongs to another instance",
                )
                .into());
            }
            Agent::Unit(uuid) => Some(uuid),
            _ => return Err(Self::invalid_agent().into()),
        };
        Ok((
            unit,
            MqttPermit {
                expires_at: session.expires_at,
            },
        ))
    }

    fn invalid_agent() -> Fault {
        Fault::forbidden(
            ErrorCode::AccessAgentTypeNotAllowed,
            "Agent type is not allowed",
        )
    }
}
