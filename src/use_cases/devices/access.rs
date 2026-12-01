use std::future::Future;

use anyhow::Result;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::entities::devices::topics::{Direction, MqttAction};
use crate::entities::identity::Agent;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::{AgentAccounts, AgentTokens, ResolveAgent};

pub struct TopicOwner {
    pub unit_uuid: Uuid,
    pub direction: Direction,
}

pub struct MqttPermit {
    pub cacheable: bool,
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
    pub async fn execute(
        &self,
        token: &str,
        topic: &str,
        action: MqttAction,
        at: DateTime<Utc>,
    ) -> Result<MqttPermit, ApplicationError> {
        let session = self.identity.execute(Some(token), at).await?;
        let permit = MqttPermit {
            cacheable: !session.has_expiration,
        };
        let (backend, unit) = match session.agent {
            Agent::Backend(domain) => (Some(domain), None),
            Agent::Unit(uuid) => (None, Some(uuid)),
            _ => {
                return Err(Fault::forbidden(
                    ErrorCode::AccessAgentTypeNotAllowed,
                    "Agent type is not allowed",
                )
                .into());
            }
        };
        let (domain, address) = topic.split_once('/').unwrap_or((topic, ""));
        if domain != self.domain || backend.as_ref().is_some_and(|name| name != domain) {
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
        if backend.is_some() && action == MqttAction::Subscribe && address == "+" {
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
        let allowed = match (backend, action) {
            (Some(_), MqttAction::Subscribe) => false,
            (None, MqttAction::Publish) => owner.direction == Direction::Output,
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
}
