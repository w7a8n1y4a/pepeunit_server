use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::repositories::RepositoryAddress;

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub enum OperationTarget {
    Repository {
        repository_uuid: Uuid,
        repository_url: String,
    },
    Peer {
        peer_uuid: Uuid,
        url: String,
        instance_key_hash: String,
    },
}

#[derive(Default, Deserialize, Serialize)]
pub struct OperationTargets {
    pub count: usize,
    pub items: Vec<OperationTarget>,
}

impl OperationTargets {
    const MAX_ITEMS: usize = 10;

    pub fn add(&mut self, target: OperationTarget) {
        self.count += 1;
        if self.items.len() < Self::MAX_ITEMS {
            self.items.push(target);
        }
    }

    pub fn repository(&mut self, uuid: Uuid, url: String) {
        self.add(OperationTarget::Repository {
            repository_uuid: uuid,
            repository_url: RepositoryAddress::published(url).unwrap_or_default(),
        });
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum OperationStatus {
    Running,
    Success,
    Error,
}

pub mod calibration;
pub mod integration_tests;

impl OperationStatus {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Running => "Running",
            Self::Success => "Success",
            Self::Error => "Error",
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum OperationKind {
    ExportAccount,
    ImportAccount,
    IntegrationTests,
    Calibration,
    ScanAllPeers,
    ScanPeer,
    UpdateAllRepos,
    UpdateRepo,
    UpdateAllUnitsFirmware,
    RebootInstance,
}

impl OperationKind {
    pub const ALL: [Self; 10] = [
        Self::ExportAccount,
        Self::ImportAccount,
        Self::IntegrationTests,
        Self::Calibration,
        Self::ScanAllPeers,
        Self::ScanPeer,
        Self::UpdateAllRepos,
        Self::UpdateRepo,
        Self::UpdateAllUnitsFirmware,
        Self::RebootInstance,
    ];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::ExportAccount => "ExportAccount",
            Self::ImportAccount => "ImportAccount",
            Self::Calibration => "Calibration",
            Self::IntegrationTests => "IntegrationTests",
            Self::ScanAllPeers => "ScanAllPeers",
            Self::ScanPeer => "ScanPeer",
            Self::UpdateAllRepos => "UpdateAllRepos",
            Self::UpdateRepo => "UpdateRepo",
            Self::UpdateAllUnitsFirmware => "UpdateAllUnitsFirmware",
            Self::RebootInstance => "RebootInstance",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|kind| kind.as_wire() == value)
    }
}
