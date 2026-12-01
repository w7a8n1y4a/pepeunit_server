use std::{future::Future, sync::Arc};

use anyhow::Result;
use uuid::Uuid;

use crate::entities::devices::topics::UnitIo;
use crate::entities::identity::{Agent, AgentType};
use crate::entities::instances::PublicSettings;
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::data_pipe::{ConfigIssue, DataPipeConfig, DataPipeOptions, Policy};
use crate::use_cases::devices::{
    messages::{BYTES_PER_KIB, MqttPayloadLimit},
    unit::UnitCatalog,
    unit_io::{ReadUnitIo, unit_io_not_found},
    unit_management::{ProcessorNotifier, ReadSelectedManifest, manifest_field},
};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{RepositoryCatalog, RepositoryWorktrees};
use crate::use_cases::telemetry::samples::SampleUnits;

pub enum ConfigDocument {
    Parsed(Box<DataPipeConfig>),
    Invalid(Vec<ConfigIssue>),
}

pub trait DataPipeDocuments: Send + Sync {
    type Artifact: Send + 'static;

    fn decode(
        &self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<ConfigDocument, ApplicationError>> + Send;
    fn load(&self, text: &str) -> Result<DataPipeConfig, ApplicationError>;
    fn dump(&self, config: &DataPipeConfig) -> Result<String>;
    fn export(
        &self,
        text: String,
    ) -> impl Future<Output = Result<Self::Artifact, ApplicationError>> + Send;
}

pub trait PipeSettingsStore:
    SampleUnits + UnitCatalog + RepositoryCatalog + MqttPayloadLimit
{
    fn store_pipe_config(
        &self,
        uuid: Uuid,
        text: &str,
    ) -> impl Future<Output = Result<bool>> + Send;
}

pub struct PipeConfiguration<R, W, M, D> {
    pub store: R,
    pub read: ReadUnitIo<R>,
    pub selected: ReadSelectedManifest<W, M>,
    pub documents: D,
}

pub struct ReadDataPipeOptions<R, W, M, D>(pub Arc<PipeConfiguration<R, W, M, D>>);
pub struct PreviewDataPipeConfig<R, W, M, D>(pub Arc<PipeConfiguration<R, W, M, D>>);
pub struct DownloadDataPipeConfig<R, D> {
    pub store: R,
    pub documents: D,
}
pub struct SaveDataPipeConfig<R, W, M, D, P> {
    pub configs: Arc<PipeConfiguration<R, W, M, D>>,
    pub notifier: P,
}

impl<R, W, M, D> PipeConfiguration<R, W, M, D>
where
    R: PipeSettingsStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    D: DataPipeDocuments,
{
    async fn preview_access(&self, agent: &Agent) -> Result<(), ApplicationError> {
        require_data_pipe(&self.store).await?;
        Ok(Authorization(agent).require(&[
            AgentType::Bot,
            AgentType::User,
            AgentType::Unit,
            AgentType::Backend,
        ])?)
    }
}

impl<R, W, M, D> ReadDataPipeOptions<R, W, M, D>
where
    R: PipeSettingsStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    D: DataPipeDocuments,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<DataPipeOptions, ApplicationError> {
        self.0.preview_access(agent).await?;
        let io = self.0.read.execute(agent, uuid).await?;
        let (version, manifest) = self
            .0
            .selected
            .for_uuid(&self.0.store, io.unit_uuid)
            .await?;
        let field = manifest_field(&io, &version, &manifest)?;
        Ok(DataPipeOptions::read(
            &field.field,
            PublicSettings::TIME_WINDOW_SIZES,
        ))
    }
}

impl<R, W, M, D> PreviewDataPipeConfig<R, W, M, D>
where
    R: PipeSettingsStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    D: DataPipeDocuments,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Option<Uuid>,
        bytes: Vec<u8>,
    ) -> Result<Vec<ConfigIssue>, ApplicationError> {
        self.0.preview_access(agent).await?;
        let selection = if let Some(uuid) = uuid {
            let io = self.0.read.execute(agent, uuid).await?;
            let (version, manifest) = self
                .0
                .selected
                .for_uuid(&self.0.store, io.unit_uuid)
                .await?;
            Some((io, version, manifest))
        } else {
            None
        };
        let field = selection
            .as_ref()
            .map(|(io, version, manifest)| manifest_field(io, version, manifest))
            .transpose()?;
        match self.0.documents.decode(bytes).await? {
            ConfigDocument::Parsed(config) => {
                let mqtt_limit = i64::from(self.0.store.mqtt_payload_kib().await?) * BYTES_PER_KIB;
                Ok(config.check(
                    mqtt_limit,
                    PublicSettings::TIME_WINDOW_SIZES,
                    field.map(|decl| &decl.field),
                ))
            }
            ConfigDocument::Invalid(issues) => Ok(issues),
        }
    }
}

impl<R, W, M, D, P> SaveDataPipeConfig<R, W, M, D, P>
where
    R: PipeSettingsStore,
    W: RepositoryWorktrees + RepositoryFiles,
    M: CommittedManifestReader,
    D: DataPipeDocuments,
    P: ProcessorNotifier,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        bytes: Vec<u8>,
    ) -> Result<(), ApplicationError> {
        let store = &self.configs.store;
        require_data_pipe(store).await?;
        let authorization = Authorization(agent);
        authorization.require(&[AgentType::User])?;
        let io = store.unit_io(uuid).await?.ok_or_else(unit_io_not_found)?;
        authorization.check_creator(Some(io.creator_uuid), "UnitIO")?;
        require_active(&io)?;
        let (version, manifest) = self.configs.selected.for_uuid(store, io.unit_uuid).await?;
        let field = manifest_field(&io, &version, &manifest)?;
        let config = match self.configs.documents.decode(bytes).await? {
            ConfigDocument::Invalid(issues) => return Err(invalid_config(issues).into()),
            ConfigDocument::Parsed(config) => config,
        };
        let mqtt_limit = i64::from(store.mqtt_payload_kib().await?) * BYTES_PER_KIB;
        let issues = config.check(
            mqtt_limit,
            PublicSettings::TIME_WINDOW_SIZES,
            Some(&field.field),
        );
        if !issues.is_empty() {
            return Err(invalid_config(issues).into());
        }
        let encoded = self.configs.documents.dump(&config)?;
        if !store.store_pipe_config(uuid, &encoded).await? {
            return Err(unit_io_not_found().into());
        }
        self.notifier.reload().await;
        Ok(())
    }
}

impl<R: SampleUnits, D: DataPipeDocuments> DownloadDataPipeConfig<R, D> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<D::Artifact, ApplicationError> {
        require_data_pipe(&self.store).await?;
        let auth = Authorization(agent);
        auth.require(&[AgentType::User])?;
        let io = self
            .store
            .unit_io(uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        auth.view_device((&io).into(), &self.store).await?;
        require_active(&io)?;
        let configuration = require_config(&io)?.to_owned();
        self.documents.export(configuration).await
    }
}

pub(super) async fn require_data_pipe(store: &impl SampleUnits) -> Result<(), ApplicationError> {
    if !store.data_pipe_enabled().await? {
        return Err(Fault::feature_disabled().into());
    }
    Ok(())
}

pub(crate) fn require_active(io: &UnitIo) -> Result<(), Fault> {
    if io.is_data_pipe_active {
        return Ok(());
    }
    Err(Fault::data_pipe_invalid(
        ErrorCode::DatapipeNotActive,
        "Data pipe is not active",
    ))
}

pub(crate) fn require_config(io: &UnitIo) -> Result<&str, Fault> {
    io.data_pipe_yml
        .as_deref()
        .filter(|text| !text.is_empty())
        .ok_or_else(|| {
            Fault::data_pipe_invalid(ErrorCode::DatapipeNotFilled, "Data pipe is not filled")
        })
}

pub(super) fn load_history_config(
    io: &UnitIo,
    documents: &impl DataPipeDocuments,
) -> Result<DataPipeConfig, ApplicationError> {
    require_active(io)?;
    let config = documents.load(require_config(io)?)?;
    if config.policy() == Policy::LastValue {
        return Err(Fault::data_pipe_invalid(
            ErrorCode::DatapipeLastValueUnsupported,
            "LastValue type is not supported on this function",
        )
        .into());
    }
    Ok(config)
}

pub(crate) fn invalid_config(issues: Vec<ConfigIssue>) -> Fault {
    match issues.into_iter().next() {
        Some(issue) => Fault::data_pipe_invalid(issue.code, issue.message),
        None => Fault::data_pipe_invalid(
            ErrorCode::DatapipeConfigInvalid,
            "Invalid DataPipe configuration",
        ),
    }
}
