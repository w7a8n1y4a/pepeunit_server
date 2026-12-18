use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use uuid::Uuid;

use super::{DashboardFilter, DashboardStore, DashboardUpdate};
use crate::entities::{
    dashboards::{Dashboard, DashboardControlMode, DashboardSummary, DashboardTile},
    devices::{firmware::BackendCommand, topics::UnitIo},
    identity::permissions::{DeviceResource, GrantHolder},
    identity::{Agent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    devices::{
        messages::{InputStateStore, InspectInputState},
        unit_io::{UnitIoStore, unit_io_not_found},
    },
    errors::{ApplicationError, Fault},
    identity::authorization::Authorization,
    pagination::{PageRequest, Paged},
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
};

pub struct CreateDashboard<R>(pub R);
pub struct ReadDashboard<R>(pub R);
pub struct ListDashboards<R>(pub R);
pub struct RemoveDashboard<R>(pub R);
pub struct UpdateDashboard<R, W, M> {
    pub store: R,
    pub inputs: InspectInputState<R, W, M>,
}

impl<R: DashboardStore> CreateDashboard<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        name: String,
    ) -> Result<Dashboard, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        let name = name.trim().to_owned();
        if !Dashboard::permitted_name(&name) {
            return Err(invalid_dashboard("Dashboard name must contain 1–120 characters").into());
        }
        self.0
            .insert_dashboard(Dashboard::new(name, creator, Utc::now().naive_utc()))
            .await
    }
}

impl<R: DashboardStore> ReadDashboard<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<Dashboard, ApplicationError> {
        read_dashboard(&self.0, agent, uuid).await
    }
}

impl<R: DashboardStore> ListDashboards<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        filter: DashboardFilter,
        requested: PageRequest,
        maximum: i32,
    ) -> Result<Paged<DashboardSummary>, ApplicationError> {
        let page = requested.validate(maximum)?;
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        Ok(self.0.list_dashboards(creator, filter, page).await?)
    }
}

impl<R: DashboardStore> RemoveDashboard<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        let dashboard = read_dashboard(&self.0, agent, uuid).await?;
        Ok(self.0.delete_dashboard(dashboard.uuid).await?)
    }
}

impl<R, W, M> UpdateDashboard<R, W, M>
where
    R: DashboardStore + InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        mut update: DashboardUpdate,
    ) -> Result<Dashboard, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        let dashboard = read_dashboard(&self.store, agent, uuid).await?;
        if dashboard.revision != update.revision {
            return Err(revision_conflict().into());
        }
        update.name = update.name.trim().to_owned();
        if !Dashboard::permitted_name(&update.name) {
            return Err(invalid_dashboard("Dashboard name must contain 1–120 characters").into());
        }
        if !valid_time_range(update.time_range_seconds)
            || (update.refresh_seconds != 0 && !(5..=3600).contains(&update.refresh_seconds))
        {
            return Err(
                invalid_dashboard("Invalid dashboard time range or refresh interval").into(),
            );
        }
        validate_tiles(&self.store, &mut update.tiles).await?;
        let sources = update
            .tiles
            .iter()
            .flat_map(|tile| &tile.sources)
            .map(|source| source.unit_io_uuid)
            .collect::<BTreeSet<_>>();
        for source in sources {
            dashboard_source(&self.store, agent, source).await?;
        }
        let previous_controls = dashboard
            .tiles
            .iter()
            .filter_map(|tile| tile.control.as_ref().map(|control| (tile.uuid, control)))
            .collect::<BTreeMap<_, _>>();
        for tile in &update.tiles {
            let Some(control) = tile.control.as_ref() else {
                continue;
            };
            if previous_controls.get(&tile.uuid).copied() == Some(control) {
                continue;
            }
            if control.mode == DashboardControlMode::FirmwareUpdate {
                let io = self.inputs.authorize(agent, control.unit_io_uuid).await?;
                if io.topic_name != BackendCommand::Update.topic() {
                    return Err(invalid_dashboard(
                        "A firmware update control needs the Update input",
                    )
                    .into());
                }
                continue;
            }
            let numeric_payloads = control.number.map(|number| number.validation_payloads());
            let mut messages = BTreeMap::<Uuid, Vec<&str>>::new();
            let primary = messages.entry(control.unit_io_uuid).or_default();
            primary.extend(control.buttons.iter().map(|button| button.payload.as_str()));
            if let Some(payloads) = &numeric_payloads {
                primary.extend(payloads.iter().map(String::as_str));
            }
            for command in control
                .buttons
                .iter()
                .flat_map(|button| &button.linked_commands)
            {
                messages
                    .entry(command.unit_io_uuid)
                    .or_default()
                    .push(&command.payload);
            }
            for (input, payloads) in messages {
                let io = self.inputs.authorize(agent, input).await?;
                if io.topic_name == BackendCommand::Update.topic() {
                    return Err(invalid_dashboard(
                        "Use the firmware update operation for this input",
                    )
                    .into());
                }
                self.inputs
                    .validate_many(&io, payloads.into_iter(), control.message_codec)
                    .await?;
            }
        }
        self.store.update_dashboard(uuid, creator, update).await
    }
}

pub(super) fn valid_time_range(seconds: u32) -> bool {
    (Dashboard::MINIMUM_RANGE..=Dashboard::MAXIMUM_RANGE).contains(&seconds)
}

pub(super) async fn validate_tiles(
    store: &impl DashboardStore,
    tiles: &mut [DashboardTile],
) -> Result<(), ApplicationError> {
    if tiles.len() > Dashboard::MAX_TILES {
        return Err(invalid_dashboard("The dashboard can hold up to 32 tiles").into());
    }
    let source_limit = store.maximum_unit_ios_per_panel().await?.max(0) as usize;
    let mut ids = BTreeSet::new();
    for tile in tiles {
        tile.title = tile.title.trim().to_owned();
        tile.validate(source_limit).map_err(invalid_dashboard)?;
        if !ids.insert(tile.uuid) {
            return Err(invalid_dashboard("Tile identifiers must be unique").into());
        }
    }
    Ok(())
}

pub(super) async fn dashboard_source(
    store: &impl UnitIoStore,
    agent: &Agent,
    uuid: Uuid,
) -> Result<UnitIo, ApplicationError> {
    let auth = Authorization(agent);
    let user = auth.user(UserRole::User)?;
    let io = store.unit_io(uuid).await?.ok_or_else(unit_io_not_found)?;
    if io.creator_uuid != user.uuid
        && !store
            .has_grant(GrantHolder::User(user.uuid), DeviceResource::UnitIo(uuid))
            .await?
    {
        auth.check_creator(Some(io.creator_uuid), "UnitIO")?;
    }
    Ok(io)
}

pub(super) async fn read_dashboard(
    store: &impl DashboardStore,
    agent: &Agent,
    uuid: Uuid,
) -> Result<Dashboard, ApplicationError> {
    let auth = Authorization(agent);
    auth.user(UserRole::User)?;
    let dashboard = store
        .find_dashboard(uuid)
        .await?
        .ok_or_else(dashboard_not_found)?;
    auth.check_creator(dashboard.creator_uuid, "Dashboard")?;
    Ok(dashboard)
}

pub(crate) fn dashboard_not_found() -> Fault {
    Fault::invalid(ErrorCode::DashboardNotFound, "Dashboard does not exist")
}

pub(crate) fn invalid_dashboard(message: &'static str) -> Fault {
    Fault::invalid(ErrorCode::DashboardSettingsInvalid, message)
}

pub(crate) fn revision_conflict() -> Fault {
    Fault::invalid(
        ErrorCode::DashboardRevisionConflict,
        "The dashboard has been updated",
    )
}
