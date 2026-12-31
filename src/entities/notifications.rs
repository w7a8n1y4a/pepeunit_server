use std::sync::LazyLock;

use chrono::NaiveDateTime;
use regex::Regex;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::operations::{OperationKind, OperationTarget};

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(untagged)]
pub enum NotificationKind {
    Activity(ActivityNotice),
    Operation(OperationKind),
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum ActivityNotice {
    OwnerAnnouncement,
    InstanceDailyState,
    InstanceResourceLimit,
    UnitDailySummary,
    DataPipeAlert,
    FirmwareUpdateFailed,
    FederationLink,
    FederationPending,
    FederationKeyMismatch,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct NotificationUnit {
    pub uuid: Uuid,
    pub name: String,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub enum NotificationContext {
    Target(OperationTarget),
    Link {
        status: super::federation::links::LinkStatus,
    },
    Peer {
        url: String,
        instance_key_hash: String,
    },
}

impl NotificationContext {
    pub fn from_payload(kind: NotificationKind, payload: &serde_json::Value) -> Option<Self> {
        match kind {
            NotificationKind::Operation(
                operation @ (OperationKind::ScanPeer | OperationKind::UpdateRepo),
            ) => {
                let target =
                    OperationTarget::deserialize(payload.get("targets")?.get("items")?.get(0)?)
                        .ok()?;
                match (operation, &target) {
                    (OperationKind::ScanPeer, OperationTarget::Peer { .. })
                    | (OperationKind::UpdateRepo, OperationTarget::Repository { .. }) => {
                        Some(Self::Target(target))
                    }
                    _ => None,
                }
            }
            NotificationKind::Activity(ActivityNotice::FederationLink) => Some(Self::Link {
                status: super::federation::links::LinkStatus::deserialize(&payload["status"])
                    .ok()?,
            }),
            NotificationKind::Activity(ActivityNotice::FederationKeyMismatch) => Some(Self::Peer {
                url: payload["url"].as_str()?.into(),
                instance_key_hash: payload["instance_key_hash"].as_str()?.into(),
            }),
            _ => None,
        }
    }
}

#[derive(Deserialize, Serialize)]
pub struct NotificationMessage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<NotificationContext>,
    pub uuid: Uuid,
    pub user_uuid: Uuid,
    pub create_datetime: NaiveDateTime,
    #[serde(rename = "type")]
    pub kind: NotificationKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unit: Option<NotificationUnit>,
    pub small_text: String,
    pub table_text: String,
    pub big_text: Option<String>,
    pub is_read: bool,
    pub read_datetime: Option<NaiveDateTime>,
}

pub struct NotificationSettings {
    pub uuid: Uuid,
    pub user_uuid: Uuid,
    pub is_scheduled_alert_enable: bool,
    pub scheduled_notification_time: String,
    pub is_data_pipe_alert_enable: bool,
    pub is_telegram_alert_enable: bool,
}

impl NotificationKind {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Activity(activity) => activity.as_wire(),
            Self::Operation(operation) => operation.as_wire(),
        }
    }

    pub fn wire_names() -> impl Iterator<Item = &'static str> {
        ActivityNotice::ALL
            .into_iter()
            .map(ActivityNotice::as_wire)
            .chain(OperationKind::ALL.into_iter().map(OperationKind::as_wire))
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        ActivityNotice::ALL
            .into_iter()
            .find(|kind| kind.as_wire() == value)
            .map(Self::Activity)
            .or_else(|| {
                OperationKind::ALL
                    .into_iter()
                    .find(|kind| kind.as_wire() == value)
                    .map(Self::Operation)
            })
    }
}

impl ActivityNotice {
    const ALL: [Self; 9] = [
        Self::OwnerAnnouncement,
        Self::InstanceDailyState,
        Self::InstanceResourceLimit,
        Self::UnitDailySummary,
        Self::DataPipeAlert,
        Self::FirmwareUpdateFailed,
        Self::FederationLink,
        Self::FederationPending,
        Self::FederationKeyMismatch,
    ];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::OwnerAnnouncement => "OwnerAnnouncement",
            Self::InstanceDailyState => "InstanceDailyState",
            Self::InstanceResourceLimit => "InstanceResourceLimit",
            Self::UnitDailySummary => "UnitDailySummary",
            Self::DataPipeAlert => "DataPipeAlert",
            Self::FirmwareUpdateFailed => "FirmwareUpdateFailed",
            Self::FederationLink => "FederationLink",
            Self::FederationPending => "FederationPending",
            Self::FederationKeyMismatch => "FederationKeyMismatch",
        }
    }
}

impl NotificationSettings {
    pub fn allows(&self, kind: NotificationKind) -> bool {
        match kind {
            NotificationKind::Activity(ActivityNotice::DataPipeAlert) => {
                self.is_data_pipe_alert_enable
            }
            NotificationKind::Activity(
                ActivityNotice::InstanceDailyState | ActivityNotice::UnitDailySummary,
            ) => self.is_scheduled_alert_enable,
            _ => true,
        }
    }

    pub fn for_user(user_uuid: Uuid) -> Self {
        Self {
            uuid: Uuid::new_v4(),
            user_uuid,
            is_scheduled_alert_enable: true,
            scheduled_notification_time: "16:00".into(),
            is_data_pipe_alert_enable: true,
            is_telegram_alert_enable: true,
        }
    }

    pub fn valid_schedule(value: &str) -> bool {
        static UTC_TIME: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r"\A(?:[01]\d|2[0-3]):[0-5]\d\z").expect("Valid UTC schedule pattern")
        });
        UTC_TIME.is_match(value)
    }
}
pub mod activity;
