use std::{fmt, str::FromStr};

use chrono::NaiveDateTime;
use num_bigint::{BigInt, Sign};
use serde::Serialize;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub enum Direction {
    Input,
    Output,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub enum Visibility {
    Public,
    Internal,
    Private,
}

impl Visibility {
    pub const ALL: [Self; 3] = [Self::Public, Self::Internal, Self::Private];

    pub fn allows_child(self, child: Self) -> bool {
        self <= child
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|level| level.as_wire() == value)
    }

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Public => "Public",
            Self::Internal => "Internal",
            Self::Private => "Private",
        }
    }
}

pub struct UnitIo {
    pub uuid: Uuid,
    pub direction: Direction,
    pub visibility_level: Visibility,
    pub is_rewritable_input: bool,
    pub max_connections: i32,
    pub topic_name: String,
    pub last_update_datetime: NaiveDateTime,
    pub is_data_pipe_active: bool,
    pub data_pipe_yml: Option<String>,
    pub data_pipe_status: Option<String>,
    pub data_pipe_error: Option<String>,
    pub create_datetime: NaiveDateTime,
    pub state: Option<String>,
    pub last_message_error: Option<String>,
    pub unit_uuid: Uuid,
    pub creator_uuid: Uuid,
}

impl UnitIo {
    pub fn allows_max_connections(limit: &BigInt) -> bool {
        limit.sign() == Sign::Plus
    }
}

pub struct TopicLink {
    pub uuid: Uuid,
    pub output_uuid: Uuid,
    pub input_uuid: Uuid,
    pub creator_uuid: Uuid,
}

pub struct LinkUsage {
    pub incoming: i64,
    pub outgoing: i64,
    pub exists: bool,
}

pub enum LinkUsageViolation {
    IncomingLimit,
    OutgoingLimit,
    Duplicate,
}

impl LinkUsage {
    pub fn check(&self, input_max: i32, output_max: i32) -> Result<(), LinkUsageViolation> {
        if self.incoming >= i64::from(input_max) {
            return Err(LinkUsageViolation::IncomingLimit);
        }
        if self.outgoing >= i64::from(output_max) {
            return Err(LinkUsageViolation::OutgoingLimit);
        }
        if self.exists {
            return Err(LinkUsageViolation::Duplicate);
        }
        Ok(())
    }
}

impl Direction {
    pub const ALL: [Self; 2] = [Self::Input, Self::Output];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Input => "Input",
            Self::Output => "Output",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|direction| direction.as_wire() == value)
    }
}

#[derive(Clone, Copy)]
pub enum MqttQos {
    AtMostOnce,
    AtLeastOnce,
}

impl TryFrom<u8> for MqttQos {
    type Error = fmt::Error;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::AtMostOnce),
            1 => Ok(Self::AtLeastOnce),
            _ => Err(fmt::Error),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub enum MqttAction {
    Publish,
    Subscribe,
}

impl MqttAction {
    pub const PUBLISH: &str = "publish";
    pub const SUBSCRIBE: &str = "subscribe";
}

impl FromStr for MqttAction {
    type Err = fmt::Error;

    fn from_str(action: &str) -> Result<Self, Self::Err> {
        match action {
            Self::PUBLISH => Ok(Self::Publish),
            Self::SUBSCRIBE => Ok(Self::Subscribe),
            _ => Err(fmt::Error),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
pub enum MqttAuthorization {
    Allow,
    Deny,
}
