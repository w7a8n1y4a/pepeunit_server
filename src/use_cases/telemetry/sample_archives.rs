use std::future::Future;

use anyhow::Result;
use uuid::Uuid;

use super::{
    pipe_documents::{DataPipeDocuments, load_history_config},
    samples::{SampleUnits, sample_owner},
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::{
    data_pipe::{DataPipeConfig, Policy},
    samples::StoredSample,
};
use crate::use_cases::errors::{ApplicationError, Fault};

pub trait SampleArchiveStore: Send + Sync {
    fn export_samples(
        &self,
        uuid: Uuid,
        policy: Policy,
        maximum: u32,
    ) -> impl Future<Output = Result<Vec<StoredSample>>> + Send;
    fn replace_samples(
        &self,
        uuid: Uuid,
        policy: Policy,
        samples: Vec<StoredSample>,
    ) -> impl Future<Output = Result<()>> + Send;
}

pub trait SampleCsv: Send + Sync {
    type Artifact: Send + 'static;

    fn read(
        &self,
        uuid: Uuid,
        config: DataPipeConfig,
        bytes: Vec<u8>,
        maximum: u32,
    ) -> impl Future<Output = Result<Vec<StoredSample>, ApplicationError>> + Send;
    fn archive(
        &self,
        samples: Vec<StoredSample>,
    ) -> impl Future<Output = Result<Self::Artifact>> + Send;
}

pub struct ExportDataPipeSamples<U, H, D, C> {
    pub units: U,
    pub history: H,
    pub documents: D,
    pub csv: C,
    pub maximum_rows: u32,
}

pub struct ImportDataPipeSamples<U, H, D, C> {
    pub units: U,
    pub history: H,
    pub documents: D,
    pub csv: C,
    pub maximum_rows: u32,
}

impl<U: SampleUnits, H: SampleArchiveStore, D: DataPipeDocuments, C: SampleCsv>
    ExportDataPipeSamples<U, H, D, C>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<C::Artifact, ApplicationError> {
        let io = sample_owner(
            &self.units,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        let config = load_history_config(&io, &self.documents)?;
        let samples = self
            .history
            .export_samples(io.uuid, config.policy(), self.maximum_rows + 1)
            .await?;
        if samples.len() > self.maximum_rows as usize {
            return Err(Fault::invalid(
                ErrorCode::HttpResultTooLarge,
                "CSV export exceeds the instance row limit",
            )
            .into());
        }
        if samples.is_empty() {
            return Err(
                Fault::data_pipe_invalid(ErrorCode::DatapipeNoData, "No data found").into(),
            );
        }
        Ok(self.csv.archive(samples).await?)
    }
}

impl<U: SampleUnits, H: SampleArchiveStore, D: DataPipeDocuments, C: SampleCsv>
    ImportDataPipeSamples<U, H, D, C>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        bytes: Vec<u8>,
    ) -> Result<(), ApplicationError> {
        let io = sample_owner(&self.units, agent, uuid, &[AgentType::User]).await?;
        let config = load_history_config(&io, &self.documents)?;
        let policy = config.policy();
        let samples = self
            .csv
            .read(io.uuid, config, bytes, self.maximum_rows)
            .await?;
        self.history
            .replace_samples(io.uuid, policy, samples)
            .await?;
        Ok(())
    }
}
