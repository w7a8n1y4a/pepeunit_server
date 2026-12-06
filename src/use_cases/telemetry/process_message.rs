use std::collections::HashMap;
use std::future::Future;
use std::time::Instant;

use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{DateTime, Duration, NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::entities::devices::payload::{Codec, Field, Payload, Rejection, Routing};
use crate::entities::devices::routing::SelectedLink;
use crate::entities::devices::topics::Direction;
use crate::entities::telemetry::data_pipe::{Alert, PipeState, Sample};
use crate::entities::telemetry::logs::{LogLevel, UnitLog};
use crate::use_cases::telemetry::configuration::{Node, PipeConfigurations, Snapshot};
use crate::use_cases::telemetry::resources::ResourceIncrement;
use crate::use_cases::telemetry::routing_timing::RoutingTimestamp;

pub struct IncomingMessage {
    pub unit_io_uuid: Uuid,
    pub wire: Bytes,
    pub received_at: DateTime<Utc>,
    pub routing_timestamp: Option<RoutingTimestamp>,
}

pub struct OutgoingMessage {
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
    pub firmware_wait: Duration,
}

enum StandardOutput {
    State,
    Log,
}

impl StandardOutput {
    fn from_topic(value: &str) -> Option<Self> {
        match value {
            "state" => Some(Self::State),
            "log" => Some(Self::Log),
            _ => None,
        }
    }
}

#[derive(Debug)]
pub enum MessageEffect {
    Resource(ResourceIncrement),
    Persist(TelemetryWrite),
}

#[derive(Debug)]
pub enum TelemetryWrite {
    Sample(Uuid, Sample),
    Alert(Alert),
}

pub trait MessagePorts: Send + Sync {
    fn effect(&self, event: MessageEffect) -> impl Future<Output = Result<()>> + Send;
    fn publish(&self, message: OutgoingMessage) -> impl Future<Output = Result<()>> + Send;
    fn record_forwarding(&self, elapsed: std::time::Duration, succeeded: bool);
    fn reject(
        &self,
        unit_io_uuid: Uuid,
        reason: &Rejection,
    ) -> impl Future<Output = Result<()>> + Send;
    fn update_state(&self, state: UnitState<'_>) -> impl Future<Output = Result<()>> + Send;
    fn store_logs(&self, logs: &[UnitLog]) -> impl Future<Output = Result<()>> + Send;
    fn touch_unit(
        &self,
        unit_uuid: Uuid,
        at: DateTime<Utc>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub struct ProcessingOptions {
    pub firmware_wait: Duration,
    pub log_expiration: Duration,
    pub notifications: bool,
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
        let IncomingMessage {
            unit_io_uuid,
            wire,
            received_at,
            routing_timestamp,
        } = message;
        let source = snapshot
            .nodes
            .get(&unit_io_uuid)
            .context("UnitIO has no loaded manifest definition")?;
        self.ports
            .effect(MessageEffect::Resource(ResourceIncrement {
                unit_io_uuid,
                at: received_at,
                requests: 1,
                bytes: wire.len() as u64,
                data_pipe_bytes: 0,
            }))
            .await?;
        let value = match source.declaration.decode(&wire) {
            Ok(value) => value,
            Err(reason) => return Err(self.reject(source, reason).await),
        };

        let mut routing_error = None;
        if source.unit_io.direction == Direction::Output {
            self.standard_output(source, &value, &wire).await?;
            match source.declaration.routing {
                Some(Routing::Broadcast) => {
                    if let Some(inputs) = snapshot.links.get(&unit_io_uuid)
                        && !inputs.is_empty()
                    {
                        let started = Instant::now();
                        for input in inputs {
                            let target = &snapshot.nodes[input];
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
                            }
                        }
                        self.ports
                            .record_forwarding(started.elapsed(), routing_error.is_none());
                    }
                }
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
                    routing_error = self
                        .forward(target, converted, routing_timestamp)
                        .await
                        .err();
                    self.ports
                        .record_forwarding(started.elapsed(), routing_error.is_none());
                }
                None => {}
            }
        }
        if let Some(pipe) = pipes.and_then(|pipes| pipes.get(&unit_io_uuid)) {
            let state = self.states.entry(unit_io_uuid).or_default();
            let result = pipe.config.process(
                &pipe.target,
                state,
                &wire,
                source.declaration.codec == Codec::Raw,
                Utc::now(),
                self.options.notifications,
            )?;
            if let Some(result) = result {
                self.ports
                    .effect(MessageEffect::Persist(TelemetryWrite::Sample(
                        unit_io_uuid,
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

    async fn standard_output(&self, source: &Node, value: &Payload, wire: &Bytes) -> Result<()> {
        let unit_uuid = source.unit_io.unit_uuid;
        let now = Utc::now();
        match StandardOutput::from_topic(&source.unit_io.topic_name) {
            Some(StandardOutput::State) => {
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
                        at: now,
                        firmware_wait: self.options.firmware_wait,
                    })
                    .await
            }
            Some(StandardOutput::Log) => {
                let entries =
                    match UnitLog::prepare(value, unit_uuid, now, self.options.log_expiration) {
                        Ok(entries) => entries,
                        Err(reason) => return Err(self.reject(source, reason).await),
                    };
                self.ports.store_logs(&entries).await?;
                self.ports.touch_unit(unit_uuid, now).await
            }
            None => Ok(()),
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

#[derive(Deserialize)]
struct DeviceLog {
    level: LogLevel,
    text: String,
    create_datetime: Option<String>,
}

impl UnitLog {
    fn prepare(
        value: &Payload,
        unit_uuid: Uuid,
        now: DateTime<Utc>,
        expiration: Duration,
    ) -> Result<Vec<UnitLog>, Rejection> {
        let Payload::Json(Value::Array(entries)) = value else {
            return Err(Rejection("log requires a non-empty array".into()));
        };
        if entries.is_empty() {
            return Err(Rejection("log requires a non-empty array".into()));
        }
        entries
            .iter()
            .enumerate()
            .map(|(index, value)| {
                let log = DeviceLog::deserialize(value)
                    .map_err(|_| Rejection(format!("log item {index} requires level and text")))?;
                let at = match log.create_datetime.filter(|time| !time.is_empty()) {
                    Some(time) => Self::parse_time(&time).ok_or_else(|| {
                        Rejection(format!("log item {index}: invalid create_datetime"))
                    })?,
                    None => now + Duration::seconds(index as i64),
                };
                Ok(UnitLog {
                    uuid: Uuid::new_v4(),
                    unit_uuid,
                    level: log.level,
                    text: log.text,
                    at,
                    expires_at: now + expiration,
                })
            })
            .collect()
    }

    fn parse_time(text: &str) -> Option<DateTime<Utc>> {
        let text = text.replacen(' ', "T", 1);
        DateTime::parse_from_rfc3339(&text)
            .map(|at| at.to_utc())
            .ok()
            .or_else(|| {
                NaiveDateTime::parse_from_str(&text, "%Y-%m-%dT%H:%M:%S%.f")
                    .ok()
                    .map(|at| at.and_utc())
            })
    }
}
