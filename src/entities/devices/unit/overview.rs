use serde::Serialize;
use uuid::Uuid;

use super::{FirmwareUpdateStatus, UnitTelemetry};

pub struct UnitHealth {
    update_available: bool,
    update_failed: bool,
    low_memory: bool,
    reports_memory: bool,
}

impl UnitHealth {
    pub fn from_snapshot(
        installed: Option<Uuid>,
        selected: Option<Uuid>,
        asset_available: bool,
        update_status: Option<FirmwareUpdateStatus>,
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
    pub low_memory: usize,
    pub memory_reporting: usize,
    pub needs_attention: usize,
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
