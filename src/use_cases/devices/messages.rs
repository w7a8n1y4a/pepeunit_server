use std::{future::Future, sync::Arc};

use anyhow::{Context, Result};
use base64::{
    Engine, alphabet,
    engine::general_purpose::{GeneralPurpose, GeneralPurposeConfig},
};
use bytes::Bytes;
use chrono::{NaiveDateTime, Utc};
use futures_util::future::BoxFuture;
use uuid::Uuid;

use super::unit::{UnitCatalog, UnitOwners, check_device_ownership};
use super::unit_io::{UnitIoStore, require_direction, unit_io_not_found};
use super::unit_management::ReadSelectedManifest;
use crate::entities::devices::firmware::BackendCommand;
use crate::entities::devices::literal::{JsonLiteralError, ManifestLiteral};
use crate::entities::devices::payload::{Codec, Declaration, Payload};
use crate::entities::devices::topics::{Direction, MqttQos, UnitIo};
use crate::entities::identity::permissions::{DeviceResource, ResourceOwners};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::repositories::mutation::TaggedManifestReader;
use crate::use_cases::repositories::{RepositoryCatalog, RepositoryTags};

pub trait MqttPayloadLimit: Send + Sync {
    fn mqtt_payload_kib(&self) -> impl Future<Output = Result<i32>> + Send;
}

pub trait InputStateStore:
    UnitIoStore + UnitOwners + UnitCatalog + RepositoryCatalog + MqttPayloadLimit
{
    fn store_input_state(
        &self,
        uuid: Uuid,
        state: &str,
        updated: NaiveDateTime,
    ) -> impl Future<Output = Result<Option<UnitIo>>> + Send;
}

pub(crate) const BYTES_PER_KIB: i64 = 1024;

pub trait SendDeviceMessage: Send + Sync {
    fn check_connected(&self, _topic: &str) -> Result<(), Fault> {
        Ok(())
    }

    fn send(
        &self,
        topic: &str,
        payload: Bytes,
        qos: MqttQos,
    ) -> impl Future<Output = Result<(), Fault>> + Send;
}

pub trait ClearDeviceLogs: Send + Sync {
    fn clear(&self, unit: Uuid) -> BoxFuture<'_, Result<()>>;
}

pub struct InputMessage {
    pub io_uuid: Uuid,
    pub payload: Bytes,
    pub qos: MqttQos,
}

#[derive(Clone)]
pub struct InspectInputState<R, W, M> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub reserved_inputs: Arc<[String]>,
}

pub struct SendInputMessage<R, W, M, P> {
    pub inspect: InspectInputState<R, W, M>,
    pub publisher: P,
    pub logs: Arc<dyn ClearDeviceLogs>,
    pub domain: String,
}

pub struct SendInputState<R, W, M, P>(pub Arc<SendInputMessage<R, W, M, P>>);

impl<R, W, M> InspectInputState<R, W, M>
where
    R: InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    const BASE64: GeneralPurpose = GeneralPurpose::new(
        &alphabet::STANDARD,
        GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
    );

    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        state: &str,
    ) -> Result<InputMessage, ApplicationError> {
        let io = self.authorize(agent, uuid).await?;
        self.validate(&io, state).await
    }

    pub(crate) async fn authorize(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<UnitIo, ApplicationError> {
        let auth = Authorization(agent);
        auth.require(&[AgentType::User, AgentType::Unit])?;
        let io = self
            .store
            .unit_io(uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        require_direction(&io, Direction::Input)?;
        if self.reserved_inputs.contains(&io.topic_name) {
            check_device_ownership(
                &self.store,
                agent,
                DeviceResource::UnitIo(uuid),
                ResourceOwners {
                    creator: io.creator_uuid,
                    unit: io.unit_uuid,
                },
            )
            .await?;
        } else {
            auth.rewrite_input(&io)?;
            auth.view_device((&io).into(), &self.store).await?;
        }
        Ok(io)
    }

    pub(super) async fn validate(
        &self,
        io: &UnitIo,
        state: &str,
    ) -> Result<InputMessage, ApplicationError> {
        let (field, limit) = self.input_constraints(io).await?;
        Self::validate_payload(io.uuid, &field, state, limit)
    }

    pub(crate) async fn validate_many<'a>(
        &self,
        io: &UnitIo,
        states: impl Iterator<Item = &'a str> + Send,
        expected_codec: Option<Codec>,
    ) -> Result<(), ApplicationError> {
        let (field, limit) = self.input_constraints(io).await?;
        if expected_codec.is_some_and(|codec| codec != field.codec) {
            return Err(Fault::unit_io_invalid(
                ErrorCode::UnitIoStateInvalid,
                "The selected message codec does not match the UnitIO input",
            )
            .into());
        }
        for state in states {
            Self::validate_payload(io.uuid, &field, state, limit)?;
        }
        Ok(())
    }

    async fn input_constraints(
        &self,
        io: &UnitIo,
    ) -> Result<(Arc<Declaration>, i64), ApplicationError> {
        let field = self.selected.field_for_io(&self.store, io).await?;
        let limit = i64::from(self.store.mqtt_payload_kib().await?.max(0)) * BYTES_PER_KIB;
        Ok((field, limit))
    }

    pub(crate) fn validate_payload(
        uuid: Uuid,
        field: &Declaration,
        state: &str,
        limit: i64,
    ) -> Result<InputMessage, ApplicationError> {
        let payload = match field.codec {
            Codec::Raw => {
                let bytes = Self::BASE64.decode(state).map_err(|_| {
                    Fault::unit_io_invalid(
                        ErrorCode::UnitIoStateInvalid,
                        "Input state must be valid Base64",
                    )
                })?;
                Bytes::from(bytes)
            }
            Codec::Json | Codec::Utf8 => Bytes::copy_from_slice(state.as_bytes()),
        };
        if payload.len() as u64 > limit as u64 {
            return Err(Fault::mqtt_invalid(
                ErrorCode::MqttPayloadTooLarge,
                format!("Input payload exceeds {limit} bytes"),
            )
            .into());
        }
        let value =
            match field.codec {
                Codec::Raw => Payload::Raw(payload.clone()),
                Codec::Utf8 if state.contains('\0') => {
                    return Err(Fault::unit_io_invalid(
                        ErrorCode::UnitIoStateInvalid,
                        "Input state cannot store a NUL character",
                    )
                    .into());
                }
                Codec::Utf8 => Payload::Text(state.to_owned()),
                Codec::Json => Payload::Json(ManifestLiteral::parse_json(state).map_err(
                    |error| match error {
                        JsonLiteralError::Syntax { .. } => Fault::json_invalid(
                            ErrorCode::UnitIoStateJsonInvalid,
                            "Data UnitIO state is invalid",
                        ),
                        JsonLiteralError::InvalidValue => Fault::unit_io_invalid(
                            ErrorCode::UnitIoStateJsonInvalid,
                            error.to_string(),
                        ),
                    },
                )?),
            };
        ManifestLiteral::validate(&field.field, &value).map_err(|error| {
            Fault::unit_io_invalid(ErrorCode::UnitIoStateInvalid, error.to_string())
        })?;
        let qos = field
            .qos
            .unwrap_or_default()
            .try_into()
            .context("Invalid input QoS")?;
        Ok(InputMessage {
            io_uuid: uuid,
            payload,
            qos,
        })
    }
}

impl<R, W, M, P> SendInputMessage<R, W, M, P>
where
    R: InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    P: SendDeviceMessage,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        state: &str,
    ) -> Result<(), ApplicationError> {
        let io = self.inspect.authorize(agent, uuid).await?;
        let message = self.inspect.validate(&io, state).await?;
        self.send(&io, message).await
    }

    async fn send(&self, io: &UnitIo, message: InputMessage) -> Result<(), ApplicationError> {
        let topic = format!("{}/{}", self.domain, message.io_uuid);
        if io.topic_name == BackendCommand::LogSync.topic() {
            self.publisher.check_connected(&topic)?;
            self.logs.clear(io.unit_uuid).await?;
        }
        self.publisher
            .send(&topic, message.payload, message.qos)
            .await?;
        Ok(())
    }
}

impl<R, W, M, P> SendInputState<R, W, M, P>
where
    R: InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    P: SendDeviceMessage,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        state: &str,
    ) -> Result<UnitIo, ApplicationError> {
        let io = self.0.inspect.authorize(agent, uuid).await?;
        if io.topic_name == BackendCommand::Update.topic() {
            return Err(Fault::unit_io_invalid(
                ErrorCode::UnitIoStateInvalid,
                "Use the firmware update operation for this input",
            )
            .into());
        }
        let message = self.0.inspect.validate(&io, state).await?;
        self.0.send(&io, message).await?;
        Ok(self
            .0
            .inspect
            .store
            .store_input_state(uuid, state, Utc::now().naive_utc())
            .await?
            .ok_or_else(unit_io_not_found)?)
    }
}

impl Authorization<'_> {
    fn rewrite_input(&self, io: &UnitIo) -> Result<(), Fault> {
        if matches!(self.0, Agent::Unit(_)) && !io.is_rewritable_input {
            return Err(Fault::forbidden(
                ErrorCode::AccessUnitInputDenied,
                "The Unit requesting the information does not have access to it",
            ));
        }
        Ok(())
    }
}
