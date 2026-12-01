use uuid::Uuid;

use super::unit::{UnitCatalog, UnitOwners, owned_unit};
use crate::entities::devices::firmware::FirmwareVersion;
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::{
    RepositoryCatalog, RepositoryWorktrees, repository_not_found,
};

pub struct ReadFirmwareVersion<R, W> {
    pub catalog: R,
    pub worktrees: W,
}

impl<R: UnitCatalog + UnitOwners + RepositoryCatalog, W: RepositoryWorktrees>
    ReadFirmwareVersion<R, W>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<FirmwareVersion, ApplicationError> {
        let unit = owned_unit(
            &self.catalog,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        let row = self
            .catalog
            .find(unit.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        let revision = unit.revision();
        let version = self
            .worktrees
            .select_firmware(&row.repository, &revision)
            .await?;
        if revision.release_required && version.tag.is_none() {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoCommitWithoutTag,
                format!("Commit {} without Tag", version.commit),
            )
            .into());
        }
        Ok(version)
    }
}
pub mod artifacts;
pub mod commands;
pub mod revisions;
