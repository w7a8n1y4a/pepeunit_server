use std::collections::{BTreeMap, BTreeSet};

use chrono::Utc;
use uuid::Uuid;

use super::{
    DashboardFilter, DashboardImport, DashboardStore, DashboardUpdate,
    bindings::validate_control_binding,
};
use crate::entities::{
    dashboards::{Dashboard, DashboardControlMode, DashboardSummary, DashboardTile},
    devices::topics::UnitIo,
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
pub struct ImportDashboard<R, W, M>(pub InspectInputState<R, W, M>);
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
        self.0
            .insert_dashboard(Dashboard::new(
                dashboard_name(&name)?,
                creator,
                Utc::now().naive_utc(),
            ))
            .await
    }
}

impl<R, W, M> ImportDashboard<R, W, M>
where
    R: DashboardStore + InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        mut import: DashboardImport,
    ) -> Result<Dashboard, ApplicationError> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        let mut dashboard = Dashboard::new(
            dashboard_name(&import.name)?,
            creator,
            Utc::now().naive_utc(),
        );
        dashboard.time_range_seconds = import
            .time_range_seconds
            .unwrap_or(Dashboard::DEFAULT_RANGE);
        dashboard.refresh_seconds = import.refresh_seconds.unwrap_or(Dashboard::DEFAULT_REFRESH);
        validate_timing(dashboard.time_range_seconds, dashboard.refresh_seconds)?;
        validate_tiles(&self.0.store, &mut import.tiles).await?;
        validate_bindings(&self.0, agent, &import.tiles, &[]).await?;
        dashboard.tiles = import.tiles;
        self.0.store.insert_dashboard(dashboard).await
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
        update.name = dashboard_name(&update.name)?;
        validate_timing(update.time_range_seconds, update.refresh_seconds)?;
        validate_tiles(&self.store, &mut update.tiles).await?;
        validate_bindings(&self.inputs, agent, &update.tiles, &dashboard.tiles).await?;
        self.store.update_dashboard(uuid, creator, update).await
    }
}

fn dashboard_name(name: &str) -> Result<String, Fault> {
    let name = name.trim();
    if !Dashboard::permitted_name(name) {
        return Err(invalid_dashboard(
            "Dashboard name must contain 1–120 characters",
        ));
    }
    Ok(name.to_owned())
}

fn validate_timing(time_range_seconds: u32, refresh_seconds: u32) -> Result<(), Fault> {
    if !valid_time_range(time_range_seconds)
        || (refresh_seconds != 0 && !(5..=3600).contains(&refresh_seconds))
    {
        return Err(invalid_dashboard(
            "Invalid dashboard time range or refresh interval",
        ));
    }
    Ok(())
}

async fn validate_bindings<R, W, M>(
    inputs: &InspectInputState<R, W, M>,
    agent: &Agent,
    tiles: &[DashboardTile],
    previous: &[DashboardTile],
) -> Result<(), ApplicationError>
where
    R: InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    let sources = tiles
        .iter()
        .flat_map(|tile| {
            tile.sources
                .iter()
                .map(|source| source.unit_io_uuid)
                .filter(|uuid| !tile.binding_is_pending(*uuid))
        })
        .collect::<BTreeSet<_>>();
    for source in sources {
        dashboard_source(&inputs.store, agent, source).await?;
    }
    let previous_controls = previous
        .iter()
        .filter(|tile| tile.control.is_some())
        .map(|tile| (tile.uuid, tile))
        .collect::<BTreeMap<_, _>>();
    for tile in tiles {
        let Some(control) = tile.control.as_ref() else {
            continue;
        };
        if previous_controls.get(&tile.uuid).is_some_and(|previous| {
            previous.control.as_ref() == Some(control)
                && previous.pending_bindings == tile.pending_bindings
        }) {
            continue;
        }
        if control.mode == DashboardControlMode::FirmwareUpdate {
            if tile.binding_is_pending(control.unit_io_uuid) {
                continue;
            }
            validate_control_binding(
                inputs,
                agent,
                control.unit_io_uuid,
                control.mode,
                std::iter::empty(),
                None,
            )
            .await?;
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
            if tile.binding_is_pending(input) {
                continue;
            }
            validate_control_binding(
                inputs,
                agent,
                input,
                control.mode,
                payloads.into_iter(),
                control.message_codec,
            )
            .await?;
        }
    }
    Ok(())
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
