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
    pub pu_tag_version: Option<String>,
}

#[derive(Clone)]
pub struct Unit {
    pub uuid: Uuid,
    pub icon_uuid: Uuid,
    pub visibility_level: Visibility,
    pub name: String,
    pub create_datetime: NaiveDateTime,
    pub is_auto_update_unit: bool,
    pub target_firmware_asset: Option<String>,
    pub target_branch: String,
    pub target_repository_tag_uuid: Option<Uuid>,
    pub selected_repository_tag_uuid: Option<Uuid>,
    pub selected_tag_name: Option<String>,
    pub selected_tag_revision: Option<String>,
    pub selected_asset_available: bool,
    pub unit_state: Option<UnitTelemetry>,
    pub current_repository_tag_uuid: Option<Uuid>,
    pub current_tag_name: Option<String>,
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
    pub target_firmware_asset: Option<Option<String>>,
    pub repository_tag_uuid: Option<Uuid>,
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
            self.is_auto_update_unit = auto;
        }
        if self.is_auto_update_unit {
            self.target_repository_tag_uuid = None;
        } else if let Some(uuid) = change.repository_tag_uuid {
            self.target_repository_tag_uuid = Some(uuid);
        }
        if let Some(asset) = change.target_firmware_asset {
            self.target_firmware_asset = asset;
        }
    }

    pub fn matches_revision(&self, previous: &Self) -> bool {
        self.visibility_level == previous.visibility_level
            && self.name == previous.name
            && self.target_branch == previous.target_branch
            && self.target_repository_tag_uuid == previous.target_repository_tag_uuid
            && self.target_firmware_asset == previous.target_firmware_asset
            && self.is_auto_update_unit == previous.is_auto_update_unit
            && self.cipher_env_dict == previous.cipher_env_dict
    }

    pub fn selection(&self) -> FirmwareRevision<'_> {
        FirmwareRevision {
            branch: &self.target_branch,
            target_repository_tag_uuid: self.target_repository_tag_uuid,
            asset_name: self.target_firmware_asset.as_deref(),
            automatic: self.is_auto_update_unit,
        }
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
