use serde::Deserialize;
use uuid::Uuid;

use super::management::{dashboard_source, invalid_dashboard};
use crate::entities::{
    dashboards::{DashboardBindingHint, DashboardControlMode, DashboardControlNumber},
    devices::{firmware::BackendCommand, payload::Codec, topics::UnitIo},
    identity::{Agent, UserRole},
    repositories::RepositoryAddress,
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    devices::messages::{InputStateStore, InspectInputState},
    errors::ApplicationError,
    identity::authorization::Authorization,
    repositories::{RepositoryTags, mutation::TaggedManifestReader},
};

pub struct ReadDashboardBinding<R, W, M>(pub InspectInputState<R, W, M>);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DashboardControlBindingCheck {
    mode: DashboardControlMode,
    payloads: Vec<String>,
    message_codec: Option<Codec>,
    number: Option<DashboardControlNumber>,
}

impl<R: InputStateStore, W: RepositoryTags, M: TaggedManifestReader> ReadDashboardBinding<R, W, M> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        control: bool,
    ) -> Result<DashboardBindingHint, ApplicationError> {
        let auth = Authorization(agent);
        auth.user(UserRole::User)?;
        let store = &self.0.store;
        let io = if control {
            self.0.authorize(agent, uuid).await?
        } else {
            dashboard_source(store, agent, uuid).await?
        };
        describe_binding(store, &auth, io).await
    }

    pub async fn check_control(
        &self,
        agent: &Agent,
        uuid: Uuid,
        control: DashboardControlBindingCheck,
    ) -> Result<DashboardBindingHint, ApplicationError> {
        let auth = Authorization(agent);
        auth.user(UserRole::User)?;
        let numeric = control
            .number
            .map(DashboardControlNumber::validation_payloads);
        let payloads = control.payloads.iter().chain(numeric.iter().flatten());
        let io = validate_control_binding(
            &self.0,
            agent,
            uuid,
            control.mode,
            payloads.map(String::as_str),
            control.message_codec,
        )
        .await?;
        describe_binding(&self.0.store, &auth, io).await
    }
}

pub(super) async fn validate_control_binding<'a, R, W, M>(
    inputs: &InspectInputState<R, W, M>,
    agent: &Agent,
    uuid: Uuid,
    mode: DashboardControlMode,
    payloads: impl Iterator<Item = &'a str> + Send,
    codec: Option<Codec>,
) -> Result<UnitIo, ApplicationError>
where
    R: InputStateStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    let io = inputs.authorize(agent, uuid).await?;
    let update_input = io.topic_name == BackendCommand::Update.topic();
    match (mode, update_input) {
        (DashboardControlMode::FirmwareUpdate, true) => {}
        (DashboardControlMode::FirmwareUpdate, false) => {
            return Err(
                invalid_dashboard("A firmware update control needs the Update input").into(),
            );
        }
        (_, true) => {
            return Err(
                invalid_dashboard("Use the firmware update operation for this input").into(),
            );
        }
        (_, false) => inputs.validate_many(&io, payloads, codec).await?,
    }
    Ok(io)
}

async fn describe_binding(
    store: &impl InputStateStore,
    auth: &Authorization<'_>,
    io: UnitIo,
) -> Result<DashboardBindingHint, ApplicationError> {
    let mut hint = DashboardBindingHint {
        key: io.uuid,
        topic: Some(io.topic_name),
        direction: Some(io.direction),
        repository_url: None,
        repository_name: None,
        unit_name: None,
    };
    if let Some(unit) = store.unit(io.unit_uuid).await? {
        match auth.view_device((&unit).into(), store).await {
            Ok(()) => {}
            Err(ApplicationError::Fault(fault))
                if fault.code == ErrorCode::AccessPrivateVisibility =>
            {
                return Ok(hint.discard_invalid_text());
            }
            Err(error) => return Err(error),
        }
        hint.unit_name = Some(unit.name);
        if let Some(row) = store.find(unit.repo_uuid).await?
            && auth.view_repository(&row.repository).is_ok()
        {
            hint.repository_url = RepositoryAddress::published(row.repository.repository_url);
            hint.repository_name = row
                .repository
                .front_unit_yml_search
                .map(|search| search.name);
        }
    }
    Ok(hint.discard_invalid_text())
}
