use std::collections::HashMap;
use std::future::Future;
use std::time::Instant;

use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use uuid::Uuid;

use crate::entities::devices::payload::{Codec, Field, Payload, Rejection, Routing};
use crate::entities::devices::routing::SelectedLink;
use crate::entities::devices::topics::Direction;
use crate::entities::telemetry::data_pipe::{Alert, PipeState, Sample};
use crate::entities::telemetry::logs::LogOutput;
use crate::use_cases::federation::delivery::{Dispatch, outgoing_value};
use crate::use_cases::telemetry::configuration::{Node, PipeConfigurations, Snapshot};
use crate::use_cases::telemetry::resources::{MessageCounts, ResourceIncrement};
use crate::use_cases::telemetry::routing_timing::RoutingTimestamp;

pub struct IncomingMessage {
    pub is_external: bool,
    pub unit_io_uuid: Uuid,
    pub wire: Bytes,
    pub received_at: DateTime<Utc>,
    pub routing_timestamp: Option<RoutingTimestamp>,
}

pub struct OutgoingMessage {
    pub is_external: bool,
    pub unit_io_uuid: Uuid,
    pub wire: Bytes,
    pub qos: u8,
    pub routing_timestamp: Option<RoutingTimestamp>,
}

pub struct UnitState<'a> {
    pub unit_uuid: Uuid,
    pub json: &'a str,
    pub tag_name: &'a str,
    pub at: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub firmware_wait: Duration,
}

#[derive(Debug)]
pub enum MessageEffect {
    Resource(ResourceIncrement),
    Persist(TelemetryWrite),
}

#[derive(Debug)]
pub enum TelemetryWrite {
    Sample(Uuid, Uuid, Sample),
    Alert(Alert),
}

pub trait MessagePorts: Send + Sync {
    fn billing_allows(&self, user_uuid: Uuid) -> bool;
    fn external(&self, message: Dispatch) -> impl Future<Output = Result<()>> + Send;
    fn effect(&self, event: MessageEffect) -> impl Future<Output = Result<()>> + Send;
    fn publish(&self, message: OutgoingMessage) -> impl Future<Output = Result<()>> + Send;
    fn record_forwarding(&self, elapsed: std::time::Duration, succeeded: bool);
    fn reject(
        &self,
        unit_io_uuid: Uuid,
        reason: &Rejection,
    ) -> impl Future<Output = Result<()>> + Send;
    fn update_state(&self, state: UnitState<'_>) -> impl Future<Output = Result<()>> + Send;
    fn touch_unit(
        &self,
        unit_uuid: Uuid,
        at: DateTime<Utc>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct ProcessingOptions {
    pub firmware_wait: Duration,
}

pub struct ProcessMessage<'a, P> {
    ports: &'a P,
    options: &'a ProcessingOptions,
    states: HashMap<Uuid, PipeState>,
}

impl<'a, P: MessagePorts> ProcessMessage<'a, P> {
    pub fn new(ports: &'a P, options: &'a ProcessingOptions) -> Self {
        Self {
            ports,
            options,
            states: HashMap::new(),
        }
    }

    pub async fn execute(
        &mut self,
        snapshot: &Snapshot,
        pipes: Option<&PipeConfigurations>,
        message: IncomingMessage,
    ) -> Result<()> {
        let source = snapshot
            .nodes
            .get(&message.unit_io_uuid)
            .context("UnitIO has no loaded manifest definition")?;
        let user_uuid = source.unit_io.creator_uuid;
        if !self.ports.billing_allows(user_uuid) {
            return Ok(());
        }
        let mut increment = ResourceIncrement {
            unit_io_uuid: message.unit_io_uuid,
            at: message.received_at,
            requests: 1,
            bytes: message.wire.len() as u64,
            user_uuid,
            ..Default::default()
        };
        let outcome = self
            .process(snapshot, pipes, source, message, &mut increment.messages)
            .await;
        self.ports
            .effect(MessageEffect::Resource(increment))
            .await?;
        outcome
    }

    async fn process(
        &mut self,
        snapshot: &Snapshot,
        pipes: Option<&PipeConfigurations>,
        source: &Node,
        message: IncomingMessage,
        counts: &mut MessageCounts,
    ) -> Result<()> {
        let IncomingMessage {
            unit_io_uuid,
            wire,
            received_at,
            routing_timestamp,
            is_external,
        } = message;
        let value = match source.declaration.decode(&wire) {
            Ok(value) => value,
            Err(reason) => return Err(self.reject(source, reason).await),
        };

        let mut routing_error = None;
        if source.unit_io.direction == Direction::Output {
            self.standard_output(source, &value, &wire, received_at)
                .await?;
            if source.declaration.routing != Some(Routing::SelectedLink)
                && snapshot
                    .links
                    .get(&unit_io_uuid)
                    .is_none_or(|destinations| destinations.is_empty())
                && snapshot
                    .external
                    .get(&unit_io_uuid)
                    .is_none_or(Vec::is_empty)
            {
                counts.local_out = 1;
            }
            let selected_remote = if let Some(destinations) = snapshot.external.get(&unit_io_uuid) {
                let selected = match (&value, source.declaration.routing) {
                    (Payload::Json(json), Some(Routing::SelectedLink)) => json[SelectedLink::INPUT]
                        .as_str()
                        .and_then(|id| Uuid::parse_str(id).ok()),
                    _ => None,
                };
                let mut selected_remote = false;
                for destination in destinations {
                    if source.declaration.routing == Some(Routing::Broadcast)
                        || selected == Some(destination.input)
                    {
                        selected_remote |= selected.is_some();
                        if let Err(error) = self
                            .ports
                            .external(Dispatch {
                                output: unit_io_uuid,
                                destination: destination.clone(),
                                value: outgoing_value(&value),
                                queued_at: Instant::now(),
                            })
                            .await
                        {
                            routing_error = Some(error);
                        }
                    }
                }
                selected_remote
            } else {
                false
            };
            match source.declaration.routing {
                Some(Routing::Broadcast) => {
                    if let Some(inputs) = snapshot.links.get(&unit_io_uuid)
                        && !inputs.is_empty()
                    {
                        let started = Instant::now();
                        for input in inputs {
                            let target = &snapshot.nodes[input];
                            if !self.ports.billing_allows(target.unit_io.creator_uuid) {
                                continue;
                            }
                            let converted = snapshot.conversions.convert(
                                &value,
                                &source.declaration.field,
                                &target.declaration.field,
                            );
                            if let Err(error) =
                                self.forward(target, converted, routing_timestamp).await
                            {
                                tracing::debug!(output = %unit_io_uuid, %input, %error, "Cannot forward UnitIO message");
                                routing_error = Some(error);
                            } else {
                                counts.local_out += 1;
                            }
                        }
                        self.ports
                            .record_forwarding(started.elapsed(), routing_error.is_none());
                    }
                }
                Some(Routing::SelectedLink) if selected_remote => {}
                Some(Routing::SelectedLink) => {
                    let (input, field, data) = match Self::selected_link(snapshot, source, &value) {
                        Ok(selection) => selection,
                        Err(reason) => return Err(self.reject(source, reason).await),
                    };
                    let started = Instant::now();
                    let target = &snapshot.nodes[&input];
                    let converted = snapshot
                        .conversions
                        .convert_json(data, Some(field), &target.declaration.field)
                        .map(Payload::Json);
                    if self.ports.billing_allows(target.unit_io.creator_uuid) {
                        routing_error = self
                            .forward(target, converted, routing_timestamp)
                            .await
                            .err();
                        counts.local_out = u64::from(routing_error.is_none());
                        self.ports
                            .record_forwarding(started.elapsed(), routing_error.is_none());
                    }
                }
                None => {}
            }
        } else if is_external {
            counts.external_in = 1;
        } else {
            counts.local_in = 1;
        }
        if let Some(pipe) = pipes.and_then(|pipes| pipes.get(&unit_io_uuid)) {
            let (wire, at) =
                if LogOutput::matches(source.unit_io.direction, &source.unit_io.topic_name)
                    && let Payload::Json(Value::Array(mut entries)) = value
                {
                    LogOutput::normalize_times(&mut entries, received_at);
                    (Bytes::from(serde_json::to_vec(&entries)?), received_at)
                } else {
                    (wire, Utc::now())
                };
            let state = self.states.entry(unit_io_uuid).or_default();
            let result = pipe.config.process(
                &pipe.target,
                state,
                &wire,
                source.declaration.codec == Codec::Raw,
                at,
            )?;
            if let Some(result) = result {
                self.ports
                    .effect(MessageEffect::Persist(TelemetryWrite::Sample(
                        unit_io_uuid,
                        source.unit_io.creator_uuid,
                        result.sample,
                    )))
                    .await?;
                if let Some(alert) = result.alert {
                    self.ports
                        .effect(MessageEffect::Persist(TelemetryWrite::Alert(alert)))
                        .await?;
                }
            }
        }
        routing_error.map_or(Ok(()), Err)
    }

    fn selected_link<'b>(
        snapshot: &Snapshot,
        source: &'b Node,
        value: &'b Payload,
    ) -> Result<(Uuid, &'b Field, &'b Value), Rejection> {
        let object = match value {
            Payload::Json(Value::Object(object)) => Some(object),
            _ => None,
        };
        let input = object
            .and_then(|object| object.get(SelectedLink::INPUT))
            .and_then(Value::as_str)
            .and_then(|text| Uuid::try_parse(text).ok())
            .ok_or_else(|| Rejection("selected-link requires a valid input_uuid".into()))?;
        if !snapshot
            .links
            .get(&source.unit_io.uuid)
            .is_some_and(|links| links.contains(&input))
        {
            return Err(Rejection(format!(
                "Input {input} is not linked to this Output"
            )));
        }
        let declaration = object.and_then(|object| {
            let action = object.get(Field::ACTION).and_then(Value::as_str);
            SelectedLink::data_field(&source.declaration.field, action)
        });
        let data = object.and_then(|object| object.get(SelectedLink::DATA));
        match (declaration, data) {
            (Some(field), Some(data)) => Ok((input, field, data)),
            _ => Err(Rejection("selected-link requires declared data".into())),
        }
    }

    async fn forward(
        &self,
        target: &Node,
        value: Result<Payload, Rejection>,
        routing_timestamp: Option<RoutingTimestamp>,
    ) -> Result<()> {
        let declaration = &target.declaration;
        let wire = value.and_then(|value| declaration.encode(value));
        let (wire, qos) = match (wire, declaration.qos) {
            (Ok(wire), Some(qos @ (0 | 1))) => (wire, qos),
            (Ok(_), _) => {
                return Err(self
                    .reject(target, Rejection("invalid Input QoS".into()))
                    .await);
            }
            (Err(reason), _) => return Err(self.reject(target, reason).await),
        };
        self.ports
            .publish(OutgoingMessage {
                is_external: false,
                unit_io_uuid: target.unit_io.uuid,
                wire,
                qos,
                routing_timestamp,
            })
            .await
    }

    async fn reject(&self, node: &Node, reason: Rejection) -> anyhow::Error {
        let uuid = node.unit_io.uuid;
        if let Err(error) = self.ports.reject(uuid, &reason).await {
            tracing::error!(%uuid, %error, "Cannot store UnitIO rejection");
        }
        anyhow::Error::new(reason).context(format!("UnitIO {uuid}"))
    }

    async fn standard_output(
        &self,
        source: &Node,
        value: &Payload,
        wire: &Bytes,
        received_at: DateTime<Utc>,
    ) -> Result<()> {
        let unit_uuid = source.unit_io.unit_uuid;
        match source.unit_io.topic_name.as_str() {
            "state" => {
                let Some(tag_name) = DeviceState::tag_name(value) else {
                    return Err(self
                        .reject(
                            source,
                            Rejection("state requires a non-empty pu_tag_version".into()),
                        )
                        .await);
                };
                self.ports
                    .update_state(UnitState {
                        unit_uuid,
                        json: std::str::from_utf8(wire)?,
                        tag_name,
                        at: Utc::now(),
                        received_at,
                        firmware_wait: self.options.firmware_wait,
                    })
                    .await
            }
            LogOutput::TOPIC => self.ports.touch_unit(unit_uuid, received_at).await,
            _ => Ok(()),
        }
    }
}

struct DeviceState;

impl DeviceState {
    const TAG_VERSION: &str = "pu_tag_version";

    fn tag_name(value: &Payload) -> Option<&str> {
        let Payload::Json(value) = value else {
            return None;
        };
        value
            .get(Self::TAG_VERSION)?
            .as_str()
            .filter(|tag| !tag.is_empty())
    }
}
