use std::{future::Future, path::Path, sync::Arc};

use num_bigint::BigInt;
use uuid::Uuid;

use crate::entities::devices::environment::DeviceEnvironment;
use crate::entities::devices::firmware::{FirmwareArchive, InvalidTgzOption};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::repositories::Repository;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::environment::{
    EnvironmentStore, FirmwareCredentials, UnitEnvironments, UnitSources,
};
use crate::use_cases::devices::unit::UnitStateCipher;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::RepositoryWorktrees;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};

pub trait FirmwareSources: Send + Sync {
    fn checkout_sources(
        &self,
        repository: &Repository,
        commit: &str,
        destination: &Path,
        index: &Path,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}

pub trait FirmwareArchives: Send + Sync {
    type Artifact: Send + 'static;

    fn create_archive(
        &self,
        source: Option<&Repository>,
        commit: &str,
        environment: DeviceEnvironment,
        format: FirmwareArchive,
    ) -> impl Future<Output = Result<Self::Artifact, ApplicationError>> + Send;
}

pub struct DownloadFirmware<R, W, M, C, T, A> {
    pub environments: Arc<UnitEnvironments<R, W, M, C, T>>,
    pub archives: A,
}

pub enum FirmwareArchiveRequest {
    Zip,
    Tar,
    Tgz { window_bits: BigInt, level: BigInt },
}

impl FirmwareArchiveRequest {
    fn resolve(self) -> Result<FirmwareArchive, Fault> {
        match self {
            Self::Zip => Ok(FirmwareArchive::Zip),
            Self::Tar => Ok(FirmwareArchive::Tar),
            Self::Tgz { window_bits, level } => {
                FirmwareArchive::tgz(window_bits, level).map_err(|error| match error {
                    InvalidTgzOption::WindowBits(value) => Fault::unit_invalid(
                        ErrorCode::UnitWbitsInvalid,
                        format!(
                            "Wbits {value} is not valid, available {:?}",
                            FirmwareArchive::WINDOWS
                        ),
                    ),
                    InvalidTgzOption::Level(value) => Fault::unit_invalid(
                        ErrorCode::UnitLevelInvalid,
                        format!(
                            "Level {value} is not valid, available {:?}",
                            FirmwareArchive::LEVELS
                        ),
                    ),
                })
            }
        }
    }
}

impl<R, W, M, C, T, A> DownloadFirmware<R, W, M, C, T, A>
where
    R: EnvironmentStore,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
    A: FirmwareArchives,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        request: FirmwareArchiveRequest,
    ) -> Result<(A::Artifact, FirmwareArchive), ApplicationError> {
        let format = request.resolve()?;
        let UnitSources {
            unit,
            repository,
            version,
            manifest,
        } = self
            .environments
            .owned_sources(agent, uuid, &[AgentType::User, AgentType::Unit])
            .await?;
        let environment = self
            .environments
            .assemble(&unit, &manifest, &version.commit, Default::default())
            .await?;
        UnitEnvironments::<R, W, M, C, T>::validate(&environment, &manifest)?;
        let source = (!unit.is_compilable_unit).then_some(&repository);
        let artifact = self
            .archives
            .create_archive(source, &version.commit, environment, format)
            .await?;
        Ok((artifact, format))
    }
}
