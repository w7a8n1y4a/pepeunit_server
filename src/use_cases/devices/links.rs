use std::{future::Future, sync::Arc};

use anyhow::Result;
use uuid::Uuid;

use super::unit::UnitCatalog;
use super::unit_io::{UnitIoStore, require_direction, unit_io_not_found};
use super::unit_management::{ProcessorNotifier, ReadSelectedManifest, manifest_field};
use crate::entities::devices::compatibility::LinkCompatibility;
use crate::entities::devices::topics::{Direction, TopicLink, UnitIo};
use crate::entities::identity::{Agent, UserRole};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::authorization::Authorization;
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{RepositoryCatalog, RepositoryWorktrees};
use crate::use_cases::telemetry::configuration::RepositoryDefinitions;

#[derive(Clone, Copy)]
pub struct LinkEndpoints {
    pub output_uuid: Uuid,
    pub input_uuid: Uuid,
}

pub struct LinkUsage {
    pub incoming: i64,
    pub outgoing: i64,
    pub exists: bool,
}

impl LinkUsage {
    pub fn check(
        &self,
        endpoints: LinkEndpoints,
        input_max: i32,
        output_max: i32,
    ) -> Result<(), Fault> {
        if self.incoming >= i64::from(input_max) {
            return Err(Fault::unit_io_invalid(
                ErrorCode::UnitIoInputConnectionLimit,
                format!(
                    "Maximum number of incoming connections ({input_max}) reached for input node {}",
                    endpoints.input_uuid
                ),
            ));
        }
        if self.outgoing >= i64::from(output_max) {
            return Err(Fault::unit_io_invalid(
                ErrorCode::UnitIoOutputConnectionLimit,
                format!(
                    "Maximum number of outgoing connections ({output_max}) reached for output node {}",
                    endpoints.output_uuid
                ),
            ));
        }
        if self.exists {
            return Err(Fault::unit_io_invalid(ErrorCode::LinkExists, "Link exist"));
        }
        Ok(())
    }
}

pub trait LinkStore: UnitIoStore {
    fn connection_usage(
        &self,
        endpoints: LinkEndpoints,
    ) -> impl Future<Output = Result<LinkUsage>> + Send;
    fn create_link(
        &self,
        link: TopicLink,
    ) -> impl Future<Output = Result<TopicLink, ApplicationError>> + Send;
    fn find_link(
        &self,
        endpoints: LinkEndpoints,
    ) -> impl Future<Output = Result<Option<TopicLink>>> + Send;
    fn remove_link(&self, uuid: Uuid) -> impl Future<Output = Result<()>> + Send;
}

#[derive(Clone)]
pub struct ReadLinkEndpoints<R> {
    pub store: R,
    pub reserved_inputs: Arc<[String]>,
}

pub struct CompareLinkContracts<R, W, M, D> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub definitions: D,
}

pub struct CheckLinkCompatibility<R, W, M, D> {
    pub endpoints: ReadLinkEndpoints<R>,
    pub compare: Arc<CompareLinkContracts<R, W, M, D>>,
}

pub struct CreateLink<R, W, M, D, P> {
    pub endpoints: ReadLinkEndpoints<R>,
    pub compare: Arc<CompareLinkContracts<R, W, M, D>>,
    pub notifier: P,
}

pub struct RemoveLink<R, P> {
    pub store: R,
    pub notifier: P,
}

impl<R: UnitIoStore> ReadLinkEndpoints<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        endpoints: LinkEndpoints,
    ) -> Result<(Uuid, UnitIo, UnitIo), ApplicationError> {
        let authorization = Authorization(agent);
        let requester = authorization.user(UserRole::User)?.uuid;
        let output = self
            .store
            .unit_io(endpoints.output_uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        require_direction(&output, Direction::Output)?;
        authorization
            .view_device((&output).into(), &self.store)
            .await?;
        let input = self
            .store
            .unit_io(endpoints.input_uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        require_direction(&input, Direction::Input)?;
        authorization
            .view_device((&input).into(), &self.store)
            .await?;
        if self.reserved_inputs.contains(&input.topic_name) {
            authorization.check_creator(Some(input.creator_uuid), "UnitIO")?;
        }
        Ok((requester, output, input))
    }
}

impl<R, W, M, D> CompareLinkContracts<R, W, M, D>
where
    R: UnitCatalog + RepositoryCatalog,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    D: RepositoryDefinitions,
{
    pub async fn execute(
        &self,
        output: &UnitIo,
        input: &UnitIo,
    ) -> Result<LinkCompatibility, ApplicationError> {
        let output_manifest = self
            .selected
            .for_uuid(&self.store, output.unit_uuid)
            .await?;
        let input_manifest = if output.unit_uuid == input.unit_uuid {
            None
        } else {
            Some(self.selected.for_uuid(&self.store, input.unit_uuid).await?)
        };
        let (input_version, input_definition) = input_manifest.as_ref().unwrap_or(&output_manifest);
        let from = manifest_field(output, &output_manifest.0, &output_manifest.1)?;
        let to = manifest_field(input, input_version, input_definition)?;
        let conversions = self
            .definitions
            .conversions(LinkCompatibility::required_conversions(from, to))
            .await?;
        Ok(LinkCompatibility::compare(from, to, &conversions))
    }
}

impl<R, W, M, D> CheckLinkCompatibility<R, W, M, D>
where
    R: UnitIoStore + UnitCatalog + RepositoryCatalog,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    D: RepositoryDefinitions,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        endpoints: LinkEndpoints,
    ) -> Result<LinkCompatibility, ApplicationError> {
        let (_, output, input) = self.endpoints.execute(agent, endpoints).await?;
        self.compare.execute(&output, &input).await
    }
}

impl<R, W, M, D, P> CreateLink<R, W, M, D, P>
where
    R: LinkStore + UnitCatalog + RepositoryCatalog,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    D: RepositoryDefinitions,
    P: ProcessorNotifier,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        endpoints: LinkEndpoints,
    ) -> Result<TopicLink, ApplicationError> {
        let (creator, output, input) = self.endpoints.execute(agent, endpoints).await?;
        let store = &self.endpoints.store;
        let usage = store.connection_usage(endpoints).await?;
        usage.check(endpoints, input.max_connections, output.max_connections)?;
        let compatibility = self.compare.execute(&output, &input).await?;
        if let Some(issue) = compatibility.issue {
            let path = if compatibility.path.is_empty() {
                "$".into()
            } else {
                compatibility.path.join(".")
            };
            return Err(Fault::unit_io_invalid(
                ErrorCode::LinkIncompatible,
                format!(
                    "Output and Input are incompatible at {path} ({})",
                    issue.as_wire()
                ),
            )
            .into());
        }
        let link = store
            .create_link(TopicLink {
                uuid: Uuid::new_v4(),
                output_uuid: output.uuid,
                input_uuid: input.uuid,
                creator_uuid: creator,
            })
            .await?;
        self.notifier.reload().await;
        Ok(link)
    }
}

impl<R: LinkStore, P: ProcessorNotifier> RemoveLink<R, P> {
    pub async fn execute(
        &self,
        agent: &Agent,
        endpoints: LinkEndpoints,
    ) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        let requester = authorization.user(UserRole::User)?.uuid;
        let link = self
            .store
            .find_link(endpoints)
            .await?
            .ok_or_else(|| Fault::invalid(ErrorCode::LinkNotFound, "Link does not exist"))?;
        let input = self
            .store
            .unit_io(link.input_uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        self.store
            .unit_io(link.output_uuid)
            .await?
            .ok_or_else(unit_io_not_found)?;
        if link.creator_uuid == requester {
            authorization.check_creator(Some(link.creator_uuid), "Link")?;
        } else {
            authorization.check_creator(Some(input.creator_uuid), "UnitIO")?;
        }
        self.store.remove_link(link.uuid).await?;
        self.notifier.reload().await;
        Ok(())
    }
}
