use num_bigint::BigInt;
use num_traits::ToPrimitive;
use serde::{Deserialize, Serialize};

#[derive(PartialEq, Eq, Hash)]
pub struct FirmwareRevision<'a> {
    pub branch: &'a str,
    pub pinned: Option<&'a str>,
    pub tags_only: bool,
    pub release_required: bool,
}

impl<'a> FirmwareRevision<'a> {
    pub fn allows_update_mode(compiled: bool, auto_update: bool, tags_only: bool) -> bool {
        !compiled || !auto_update || tags_only
    }

    pub fn new(
        branch: &'a str,
        commit: Option<&'a str>,
        auto_update: bool,
        tags_only: bool,
        compiled: bool,
    ) -> Self {
        Self {
            branch,
            pinned: (!auto_update).then(|| commit.unwrap_or_default()),
            tags_only: tags_only || compiled,
            release_required: compiled,
        }
    }
}

#[derive(Serialize)]
pub struct FirmwareVersion {
    pub commit: String,
    pub tag: Option<String>,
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

#[derive(Clone, Copy)]
pub enum FirmwareArchive {
    Zip,
    Tar,
    Tgz { window_bits: i32, level: i32 },
}

pub enum InvalidTgzOption {
    WindowBits(BigInt),
    Level(BigInt),
}

impl FirmwareArchive {
    pub const DEFAULT_WINDOW: i32 = 9;
    pub const DEFAULT_LEVEL: i32 = 9;
    pub const WINDOWS: [i32; 21] = [
        -15, -14, -13, -12, -11, -10, -9, 9, 10, 11, 12, 13, 14, 15, 25, 26, 27, 28, 29, 30, 31,
    ];
    pub const LEVELS: [i32; 11] = [-1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
    pub const ENVIRONMENT_PATH: &str = ".env";
    pub const TOPICS_PATH: &str = "io_topics.yml";
    pub const IGNORE_PATH: &str = ".pepeignore";

    pub fn tgz(window_bits: BigInt, level: BigInt) -> Result<Self, InvalidTgzOption> {
        let window_bits = window_bits
            .to_i32()
            .filter(|value| Self::WINDOWS.contains(value))
            .ok_or(InvalidTgzOption::WindowBits(window_bits))?;
        let level = level
            .to_i32()
            .filter(|value| Self::LEVELS.contains(value))
            .ok_or(InvalidTgzOption::Level(level))?;
        Ok(Self::Tgz { window_bits, level })
    }

    pub fn extension(self) -> &'static str {
        match self {
            Self::Zip => ".zip",
            Self::Tar => ".tar",
            Self::Tgz { .. } => ".tgz",
        }
    }
}
