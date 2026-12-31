use serde::{Deserialize, Serialize};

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
