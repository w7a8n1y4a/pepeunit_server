use super::{
    dashboards::{DashboardBindingHint, DashboardTile},
    devices::topics::Direction,
    repositories::{GitCredentials, GitPlatform},
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountArchive {
    pub format_version: u32,
    pub profile: Profile,
    pub repositories: Vec<ArchiveRepo>,
    pub units: Vec<ArchiveUnit>,
    pub links: Vec<ArchiveLink>,
    pub dashboards: Vec<ArchiveBoard>,
}

impl AccountArchive {
    pub const VERSION: u32 = 1;
    pub const MAX_BYTES: usize = 10 * 1024 * 1024;

    pub fn valid_key(key: &str) -> bool {
        key.len() == 64 && key.bytes().all(|byte| byte.is_ascii_hexdigit())
    }

    pub fn detach_external_sources(&mut self) {
        let owned: HashSet<Uuid> = self
            .units
            .iter()
            .flat_map(|u| u.unit_ios.iter().map(|io| io.uuid))
            .collect();
        for tile in self
            .dashboards
            .iter_mut()
            .flat_map(|board| &mut board.tiles)
        {
            let mut pending: HashMap<Uuid, Uuid> = tile
                .pending_bindings
                .iter()
                .map(|hint| (hint.key, hint.key))
                .collect();
            let mut bind = |id: &mut Uuid, direction: Option<Direction>| {
                if owned.contains(id) {
                    return;
                }
                *id = *pending.entry(*id).or_insert_with(|| {
                    let key = Uuid::new_v4();
                    tile.pending_bindings.push(DashboardBindingHint {
                        key,
                        direction,
                        topic: None,
                        repository_url: None,
                        repository_name: None,
                        unit_name: None,
                    });
                    key
                });
            };
            for source in &mut tile.sources {
                bind(&mut source.unit_io_uuid, None);
            }
            if let Some(control) = &mut tile.control {
                bind(&mut control.unit_io_uuid, Some(Direction::Input));
                for command in control
                    .buttons
                    .iter_mut()
                    .flat_map(|btn| &mut btn.linked_commands)
                {
                    bind(&mut command.unit_io_uuid, Some(Direction::Input));
                }
            }
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub login: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_zone: Option<i16>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub font: Option<String>,
    pub icon: String,
    pub scheduled: bool,
    pub schedule: String,
    pub data_pipe_alert: bool,
    pub telegram_alert: bool,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveRepo {
    pub uuid: Uuid,
    pub platform: GitPlatform,
    pub url: String,
    pub public: bool,
    pub credentials: Option<GitCredentials>,
    pub tags: Vec<ArchiveTag>,
}

#[derive(Deserialize, Serialize)]
pub struct ArchiveTag {
    pub uuid: Uuid,
    pub name: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveUnit {
    pub uuid: Uuid,
    pub repo: Uuid,
    pub name: String,
    pub icon: String,
    pub branch: String,
    pub automatic: bool,
    pub selected_tag: Uuid,
    pub current_tag: Option<Uuid>,
    pub asset: Option<String>,
    pub state: Option<String>,
    pub environment: Option<String>,
    pub storage: Option<String>,
    pub unit_ios: Vec<ArchiveIo>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveIo {
    pub uuid: Uuid,
    pub direction: Direction,
    pub topic: String,
    pub rewritable: bool,
    pub value: Option<String>,
    pub signals: Vec<ArchiveSignal>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSignal {
    pub name: String,
    pub payload: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveLink {
    pub output: Uuid,
    pub input: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveBoard {
    pub uuid: Uuid,
    pub name: String,
    pub time_range_seconds: u32,
    pub refresh_seconds: u32,
    pub tiles: Vec<DashboardTile>,
}
