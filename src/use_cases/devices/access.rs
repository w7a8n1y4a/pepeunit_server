use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::devices::topics::{Direction, MqttAction};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::{AgentAccounts, AgentClaims, AgentTokens, ResolveAgent};

pub struct TopicOwner {
    pub unit_uuid: Uuid,
    pub direction: Direction,
}

pub struct MqttTopicAccess {
    pub unit_exists: bool,
    pub owner: Option<TopicOwner>,
}

pub struct MqttPermit {
    pub expires_at: Option<i64>,
}

pub trait MqttTopics: Send + Sync {
    fn calibration_topic(&self, _uuid: Uuid) -> bool {
        false
    }
    fn topic_access(
        &self,
        uuid: Uuid,
        unit: Option<Uuid>,
    ) -> impl Future<Output = Result<MqttTopicAccess>> + Send;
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
        let (_, permit) = self.resolve(self.claims(token, at)?).await?;
        Ok(permit)
    }

    pub async fn execute(
        &self,
        token: &str,
        topic: &str,
        action: MqttAction,
        at: DateTime<Utc>,
    ) -> Result<MqttPermit, ApplicationError> {
        let claims = self.claims(token, at)?;
        let target = self.topic_address(topic, action, claims.kind);
        let (unit, permit, access) = match (claims.kind, claims.uuid, target.as_ref()) {
            (AgentType::Unit, Some(unit), Ok(Some(uuid))) => {
                let access = self.topics.topic_access(*uuid, Some(unit)).await?;
                if !access.unit_exists {
                    return Err(ResolveAgent::<T, A>::unit_missing().into());
                }
                (
                    Some(unit),
                    MqttPermit {
                        expires_at: claims.expires_at,
                    },
                    access,
                )
            }
            _ => {
                let (unit, permit) = self.resolve(claims).await?;
                let Some(uuid) = target? else {
                    return Ok(permit);
                };
                if unit.is_none() && self.topics.calibration_topic(uuid) {
                    return Ok(permit);
                }
                (unit, permit, self.topics.topic_access(uuid, unit).await?)
            }
        };
        let owner = access
            .owner
            .ok_or_else(|| Fault::invalid(ErrorCode::UnitIoNotFound, "Unit IO does not exist"))?;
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

    fn topic_address(
        &self,
        topic: &str,
        action: MqttAction,
        kind: AgentType,
    ) -> Result<Option<Uuid>, Fault> {
        let (domain, address) = topic.split_once('/').unwrap_or((topic, ""));
        if domain != self.domain {
            return Err(Fault::invalid(
                ErrorCode::MqttTopicDomain,
                "MQTT topic belongs to another instance",
            ));
        }
        if address.is_empty() || address.contains('/') {
            return Err(Fault::invalid(
                ErrorCode::MqttTopicStruct,
                "MQTT topic must contain exactly two levels",
            ));
        }
        if kind == AgentType::Backend && action == MqttAction::Subscribe && address == "+" {
            return Ok(None);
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
            ));
        }
        Ok(Some(uuid))
    }

    fn claims(&self, token: &str, at: DateTime<Utc>) -> Result<AgentClaims, Fault> {
        let claims = self.identity.tokens.verify(token, at)?;
        if !matches!(claims.kind, AgentType::Backend | AgentType::Unit) {
            return Err(Self::invalid_agent());
        }
        Ok(claims)
    }

    async fn resolve(
        &self,
        claims: AgentClaims,
    ) -> Result<(Option<Uuid>, MqttPermit), ApplicationError> {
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
