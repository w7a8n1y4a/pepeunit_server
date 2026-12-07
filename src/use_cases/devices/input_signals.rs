use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use super::messages::{InputStateStore, InspectInputState};
use crate::entities::devices::{firmware::BackendCommand, input_signal::InputSignal};
use crate::entities::identity::{Agent, UserRole};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::pagination::{Page, PageRequest, Paged};
use crate::use_cases::repositories::{RepositoryTags, mutation::TaggedManifestReader};

#[derive(Clone, Copy)]
pub struct SignalOwner {
    pub user: Uuid,
    pub input: Uuid,
}

pub enum SignalWrite {
    Create,
    Update,
}

pub trait InputSignalStore: InputStateStore {
    fn input_signals(
        &self,
        owner: SignalOwner,
        page: Page,
    ) -> impl Future<Output = Result<Paged<InputSignal>>> + Send;

    fn input_signal(
        &self,
        owner: SignalOwner,
        uuid: Uuid,
    ) -> impl Future<Output = Result<Option<InputSignal>>> + Send;

    fn save_input_signal(
        &self,
        owner: SignalOwner,
        signal: InputSignal,
        mode: SignalWrite,
    ) -> impl Future<Output = Result<Option<InputSignal>>> + Send;

    fn remove_input_signal(
        &self,
        owner: SignalOwner,
        uuid: Uuid,
    ) -> impl Future<Output = Result<bool>> + Send;
}

pub struct ListInputSignals<'a, R, W, M>(pub &'a InspectInputState<R, W, M>);
pub struct ReadInputSignal<'a, R, W, M>(pub &'a InspectInputState<R, W, M>);
pub struct SaveInputSignal<'a, R, W, M>(pub &'a InspectInputState<R, W, M>);
pub struct RemoveInputSignal<'a, R, W, M>(pub &'a InspectInputState<R, W, M>);

impl<R, W, M> ListInputSignals<'_, R, W, M>
where
    R: InputSignalStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        input: Uuid,
        page: PageRequest,
        maximum: i32,
    ) -> Result<Paged<InputSignal>, ApplicationError> {
        let owner = owner(agent, input)?;
        let page = page.validate(maximum)?;
        self.0.authorize(agent, input).await?;
        Ok(self.0.store.input_signals(owner, page).await?)
    }
}

impl<R, W, M> ReadInputSignal<'_, R, W, M>
where
    R: InputSignalStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        input: Uuid,
        uuid: Uuid,
    ) -> Result<InputSignal, ApplicationError> {
        let owner = owner(agent, input)?;
        self.0.authorize(agent, input).await?;
        Ok(self
            .0
            .store
            .input_signal(owner, uuid)
            .await?
            .ok_or_else(missing)?)
    }
}

impl<R, W, M> SaveInputSignal<'_, R, W, M>
where
    R: InputSignalStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        input: Uuid,
        mut signal: InputSignal,
        mode: SignalWrite,
    ) -> Result<InputSignal, ApplicationError> {
        let owner = owner(agent, input)?;
        let io = self.0.authorize(agent, input).await?;
        if BackendCommand::ALL
            .iter()
            .any(|command| *command != BackendCommand::Update && command.topic() == io.topic_name)
        {
            return Err(Fault::unit_io_invalid(
                ErrorCode::UnitIoSignalReadOnly,
                "This input has a fixed signal",
            )
            .into());
        }
        signal.name = signal.name.trim().to_owned();
        if signal.name.is_empty() || signal.name.contains('\0') {
            return Err(Fault::unit_io_invalid(
                ErrorCode::UnitIoSignalNameInvalid,
                "Signal name must be nonempty text without NUL characters",
            )
            .into());
        }
        self.0.validate(&io, &signal.payload).await?;
        Ok(self
            .0
            .store
            .save_input_signal(owner, signal, mode)
            .await?
            .ok_or_else(missing)?)
    }
}

impl<R, W, M> RemoveInputSignal<'_, R, W, M>
where
    R: InputSignalStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        input: Uuid,
        uuid: Uuid,
    ) -> Result<(), ApplicationError> {
        let owner = owner(agent, input)?;
        self.0.authorize(agent, input).await?;
        if !self.0.store.remove_input_signal(owner, uuid).await? {
            return Err(missing().into());
        }
        Ok(())
    }
}

fn owner(agent: &Agent, input: Uuid) -> Result<SignalOwner, Fault> {
    Ok(SignalOwner {
        user: Authorization(agent).user(UserRole::User)?.uuid,
        input,
    })
}

fn missing() -> Fault {
    Fault::invalid(
        ErrorCode::UnitIoSignalNotFound,
        "Input signal does not exist",
    )
}
