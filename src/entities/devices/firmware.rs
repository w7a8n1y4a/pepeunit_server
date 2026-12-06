use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::repositories::RepositoryTag;

pub struct FirmwareRevision<'a> {
    pub branch: &'a str,
    pub target_repository_tag_uuid: Option<Uuid>,
    pub automatic: bool,
    pub asset_name: Option<&'a str>,
}

#[derive(Serialize)]
pub struct FirmwareTag {
    pub uuid: Uuid,
    pub tag_name: String,
    #[serde(skip)]
    pub revision: String,
}

impl From<&RepositoryTag> for FirmwareTag {
    fn from(tag: &RepositoryTag) -> Self {
        Self {
            uuid: tag.uuid,
            tag_name: tag.tag_name.clone(),
            revision: tag.revision.clone(),
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum BackendCommand {
    Update,
    EnvUpdate,
    #[serde(rename = "IOTopicsUpdate")]
    IoTopicsUpdate,
    LogSync,
    Reset,
}

impl BackendCommand {
    pub const ALL: [Self; 5] = [
        Self::Update,
        Self::EnvUpdate,
        Self::IoTopicsUpdate,
        Self::LogSync,
        Self::Reset,
    ];

    pub fn topic(self) -> &'static str {
        match self {
            Self::Update => "update",
            Self::EnvUpdate => "env_update",
            Self::IoTopicsUpdate => "io_topics_update",
            Self::LogSync => "log_sync",
            Self::Reset => "reset",
        }
    }

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Update => "Update",
            Self::EnvUpdate => "EnvUpdate",
            Self::IoTopicsUpdate => "IOTopicsUpdate",
            Self::LogSync => "LogSync",
            Self::Reset => "Reset",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|command| command.as_wire() == value)
    }
}
