pub mod accounts;
pub mod icons;
pub mod permissions;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UserId(pub Uuid);

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum AgentType {
    Bot,
    User,
    Unit,
    Backend,
    Grafana,
    #[serde(rename = "GrafanaUnitIO")]
    GrafanaUnitIo,
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum UserRole {
    User,
    Admin,
    Owner,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum UserStatus {
    Active,
    Blocked,
}

#[derive(Clone, Copy, Debug)]
pub struct UserAgent {
    pub uuid: Uuid,
    pub role: UserRole,
}

#[derive(Clone, Debug)]
pub enum Agent {
    Bot,
    User(UserAgent),
    Unit(Uuid),
    Backend(String),
    Grafana(Uuid),
    GrafanaUnitIo { uuid: Uuid, panel_uuid: Uuid },
}

impl Agent {
    pub fn kind(&self) -> AgentType {
        match self {
            Self::Bot => AgentType::Bot,
            Self::User(_) => AgentType::User,
            Self::Unit(_) => AgentType::Unit,
            Self::Backend(_) => AgentType::Backend,
            Self::Grafana(_) => AgentType::Grafana,
            Self::GrafanaUnitIo { .. } => AgentType::GrafanaUnitIo,
        }
    }

    pub fn class_name(&self) -> &'static str {
        match self {
            Self::Bot => "AgentBot",
            Self::User(_) => "AgentUser",
            Self::Unit(_) => "AgentUnit",
            Self::Backend(_) => "AgentBackend",
            Self::Grafana(_) => "AgentGrafana",
            Self::GrafanaUnitIo { .. } => "AgentGrafanaUnitIO",
        }
    }
}

impl AgentType {
    pub fn description(self) -> &'static str {
        match self {
            Self::Bot => "<AgentType.BOT: 'Bot'>",
            Self::User => "<AgentType.USER: 'User'>",
            Self::Unit => "<AgentType.UNIT: 'Unit'>",
            Self::Backend => "<AgentType.BACKEND: 'Backend'>",
            Self::Grafana => "<AgentType.GRAFANA: 'Grafana'>",
            Self::GrafanaUnitIo => "<AgentType.GRAFANA_UNIT_IO: 'GrafanaUnitIO'>",
            Self::Unknown => "<AgentType.UNKNOWN: 'Unknown'>",
        }
    }
}

impl UserRole {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::User => "User",
            Self::Admin => "Admin",
            Self::Owner => "Owner",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        [Self::User, Self::Admin, Self::Owner]
            .into_iter()
            .find(|role| role.as_wire() == value)
    }

    pub fn description(self) -> &'static str {
        match self {
            Self::User => "<UserRole.USER: 'User'>",
            Self::Admin => "<UserRole.ADMIN: 'Admin'>",
            Self::Owner => "<UserRole.OWNER: 'Owner'>",
        }
    }
}

impl UserStatus {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Active => "Active",
            Self::Blocked => "Blocked",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        [Self::Active, Self::Blocked]
            .into_iter()
            .find(|status| status.as_wire() == value)
    }
}
