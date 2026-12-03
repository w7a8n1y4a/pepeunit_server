use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::{firmware::FirmwareRevision, topics::Visibility};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnitId(pub Uuid);

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum FirmwareUpdateStatus {
    RequestSent,
    Error,
    Success,
}

#[derive(Clone, Serialize)]
pub struct UnitTelemetry {
    pub ifconfig: Vec<Value>,
    pub millis: Option<f64>,
    pub mem_free: Option<f64>,
    pub mem_alloc: Option<f64>,
    pub freq: Option<f64>,
    pub statvfs: Vec<Value>,
    pub pu_commit_version: Option<String>,
}

#[derive(Clone)]
pub struct Unit {
    pub uuid: Uuid,
    pub icon_uuid: Uuid,
    pub visibility_level: Visibility,
    pub name: String,
    pub create_datetime: NaiveDateTime,
    pub is_auto_update_unit: bool,
    pub is_compilable_unit: bool,
    pub is_only_tag_update: bool,
    pub target_firmware_platform: Option<String>,
    pub target_branch: String,
    pub target_commit: Option<String>,
    pub unit_state: Option<UnitTelemetry>,
    pub current_commit_version: Option<String>,
    pub last_update_datetime: NaiveDateTime,
    pub creator_uuid: Uuid,
    pub repo_uuid: Uuid,
    pub cipher_env_dict: Option<String>,
    pub firmware_update_status: Option<FirmwareUpdateStatus>,
    pub firmware_update_error: Option<String>,
    pub last_firmware_update_datetime: Option<NaiveDateTime>,
}

#[derive(Clone, Default)]
pub struct UnitRevision {
    pub visibility_level: Option<Visibility>,
    pub name: Option<String>,
    pub target_branch: Option<String>,
    pub is_auto_update_unit: Option<bool>,
    pub is_only_tag_update: Option<bool>,
    pub target_firmware_platform: Option<String>,
    pub target_commit: Option<String>,
}

impl Unit {
    pub fn revise(&mut self, change: UnitRevision) {
        if let Some(name) = change.name {
            self.name = name;
        }
        if let Some(visibility) = change.visibility_level {
            self.visibility_level = visibility;
        }
        if let Some(branch) = change.target_branch {
            self.target_branch = branch;
        }
        if let Some(auto) = change.is_auto_update_unit {
            if self.is_auto_update_unit && !auto {
                self.target_commit = None;
            }
            self.is_auto_update_unit = auto;
        }
        if let Some(commit) = change.target_commit {
            self.target_commit = Some(commit);
        }
        if let Some(tagged) = change.is_only_tag_update {
            self.is_only_tag_update = tagged;
        }
        if let Some(platform) = change.target_firmware_platform {
            self.target_firmware_platform = Some(platform);
        }
    }

    pub fn matches_revision(&self, previous: &Self) -> bool {
        self.visibility_level == previous.visibility_level
            && self.name == previous.name
            && self.target_branch == previous.target_branch
            && self.target_commit == previous.target_commit
            && self.target_firmware_platform == previous.target_firmware_platform
            && self.is_auto_update_unit == previous.is_auto_update_unit
            && self.is_only_tag_update == previous.is_only_tag_update
            && self.is_compilable_unit == previous.is_compilable_unit
            && self.cipher_env_dict == previous.cipher_env_dict
    }

    pub fn revision(&self) -> FirmwareRevision<'_> {
        FirmwareRevision::new(
            &self.target_branch,
            self.target_commit.as_deref(),
            self.is_auto_update_unit,
            self.is_only_tag_update,
            self.is_compilable_unit,
        )
    }
}

impl FirmwareUpdateStatus {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::RequestSent => "RequestSent",
            Self::Error => "Error",
            Self::Success => "Success",
        }
    }
}
