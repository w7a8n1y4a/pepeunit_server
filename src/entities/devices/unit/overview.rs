use serde::Serialize;
use uuid::Uuid;

use super::{FirmwareUpdateStatus, UnitTelemetry};

#[derive(Clone, Copy)]
pub enum UnitStatusFilter {
    NeedsAttention,
    UpdateAvailable,
    UpdateFailed,
    Offline,
    Updating,
    UpToDate,
    Unknown,
}

impl UnitStatusFilter {
    pub const ALL: [Self; 7] = [
        Self::NeedsAttention,
        Self::UpdateAvailable,
        Self::UpdateFailed,
        Self::Offline,
        Self::Updating,
        Self::UpToDate,
        Self::Unknown,
    ];

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_wire() == value)
    }

    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::NeedsAttention => "needs_attention",
            Self::UpdateAvailable => "update_available",
            Self::UpdateFailed => "update_failed",
            Self::Offline => "offline",
            Self::Updating => "updating",
            Self::UpToDate => "up_to_date",
            Self::Unknown => "unknown",
        }
    }
}

pub struct UnitHealth {
    update_available: bool,
    update_failed: bool,
    offline: bool,
    low_memory: bool,
    reports_memory: bool,
}

impl UnitHealth {
    pub fn from_snapshot(
        installed: Option<Uuid>,
        selected: Option<Uuid>,
        asset_available: bool,
        update_status: Option<FirmwareUpdateStatus>,
        offline: bool,
        telemetry: Option<&UnitTelemetry>,
    ) -> Self {
        let updating = matches!(update_status, Some(FirmwareUpdateStatus::RequestSent));
        let update_available = !updating
            && asset_available
            && installed
                .zip(selected)
                .is_some_and(|(installed, selected)| installed != selected);
        let memory = telemetry.and_then(|sample| sample.memory.as_ref());
        let ram = memory.and_then(|m| memory_is_low(m.ram_free, m.ram_size));
        let flash = memory.and_then(|m| memory_is_low(m.flash_free, m.flash_size));
        Self {
            update_available,
            update_failed: matches!(update_status, Some(FirmwareUpdateStatus::Error)),
            offline,
            low_memory: ram == Some(true) || flash == Some(true),
            reports_memory: ram.is_some() || flash.is_some(),
        }
    }
}

fn memory_is_low(free: Option<u64>, size: Option<u64>) -> Option<bool> {
    let (free, size) = free.zip(size)?;
    (size > 0 && free <= size).then_some(free <= size / 10)
}

#[derive(Default, Serialize)]
pub struct UnitOverview {
    pub total: usize,
    pub updates_available: usize,
    pub update_failed: usize,
    pub offline: usize,
    pub low_memory: usize,
    pub memory_reporting: usize,
    pub needs_attention: usize,
    pub status_needs_attention: usize,
    pub attention: Vec<UnitAttention>,
}

#[derive(Serialize)]
pub struct UnitAttention {
    pub uuid: Uuid,
    pub name: String,
    pub update_failed: bool,
    pub low_memory: bool,
}

impl UnitOverview {
    const ATTENTION_LIMIT: usize = 3;

    pub fn record(&mut self, uuid: Uuid, name: String, health: UnitHealth) {
        self.total += 1;
        self.updates_available += usize::from(health.update_available);
        self.update_failed += usize::from(health.update_failed);
        self.status_needs_attention +=
            usize::from(health.update_available || health.update_failed || health.offline);
        self.offline += usize::from(health.offline);
        self.low_memory += usize::from(health.low_memory);
        self.memory_reporting += usize::from(health.reports_memory);
        if health.update_failed || health.low_memory {
            self.needs_attention += 1;
            if self.attention.len() < Self::ATTENTION_LIMIT {
                self.attention.push(UnitAttention {
                    uuid,
                    name,
                    update_failed: health.update_failed,
                    low_memory: health.low_memory,
                });
            }
        }
    }
}
