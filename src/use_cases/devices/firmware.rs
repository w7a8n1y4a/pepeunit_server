use anyhow::Context;
use uuid::Uuid;

use super::unit::{UnitCatalog, UnitOwners, owned_unit};
use crate::entities::devices::{
    firmware::{FirmwareRevision, FirmwareVersion},
    manifest::Manifest,
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::repositories::{FirmwarePlatform, Repository};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::{
    CatalogRow, RepositoryCatalog, RepositoryWorktrees, repository_not_found,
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
        select_version(&self.worktrees, &row.repository, &unit.revision()).await
    }
}

pub(super) async fn select_version(
    worktrees: &impl RepositoryWorktrees,
    repo: &Repository,
    revision: &FirmwareRevision<'_>,
) -> Result<FirmwareVersion, ApplicationError> {
    let version = worktrees.select_firmware(repo, revision).await?;
    require_release(revision.release_required, &version)?;
    Ok(version)
}

pub(super) fn validate_pin(revision: &FirmwareRevision<'_>) -> Result<(), Fault> {
    if let Some(commit) = revision.pinned
        && (commit.is_empty() || revision.branch.is_empty())
    {
        return Err(Fault::unit_invalid(
            ErrorCode::UnitManualUpdateBranchCommit,
            "Unit updated manually requires branch and commit to be filled out",
        ));
    }
    Ok(())
}

pub(super) fn validate_unit_firmware(
    catalog: &impl RepositoryCatalog,
    row: &CatalogRow,
    revision: &FirmwareRevision<'_>,
    version: &FirmwareVersion,
    manifest: &Manifest,
    platform: Option<&str>,
) -> Result<bool, ApplicationError> {
    let compiled = manifest
        .search()
        .context("Missing Unit search fields")?
        .is_compiled();
    if !FirmwareRevision::allows_update_mode(
        compiled,
        revision.pinned.is_none(),
        revision.tags_only,
    ) {
        return Err(Fault::unit_invalid(
            ErrorCode::UnitAutoupdateTagsOnly,
            "Compiled units use only tags when updating automatically",
        )
        .into());
    }
    require_release(compiled, version)?;
    if compiled {
        release_asset(catalog, row, version, platform)?;
    }
    Ok(compiled)
}

fn require_release(required: bool, version: &FirmwareVersion) -> Result<(), Fault> {
    if required && version.tag.is_none() {
        return Err(Fault::git_invalid(
            ErrorCode::GitRepoCommitWithoutTag,
            format!("Commit {} without Tag", version.commit),
        ));
    }
    Ok(())
}

fn release_asset(
    store: &impl RepositoryCatalog,
    row: &CatalogRow,
    version: &FirmwareVersion,
    platform: Option<&str>,
) -> Result<FirmwarePlatform, ApplicationError> {
    let mut releases = store
        .firmware_releases(row)?
        .ok_or_else(|| Fault::invalid(ErrorCode::RepoReleasesMissing, "Releases does not exist"))?;
    let items = version
        .tag
        .as_ref()
        .and_then(|tag| releases.shift_remove(tag))
        .filter(|items| !items.is_empty())
        .ok_or_else(|| {
            Fault::git_invalid(
                ErrorCode::GitRepoTagNoPlatforms,
                "Release tag has no platforms",
            )
        })?;
    if let Some(index) = items
        .iter()
        .position(|item| Some(item.name.as_str()) == platform)
    {
        return Ok(items
            .into_iter()
            .nth(index)
            .expect("Located firmware platform"));
    }
    let names = items
        .iter()
        .map(|item| format!("'{}'", item.name))
        .collect::<Vec<_>>()
        .join(", ");
    Err(Fault::git_invalid(
        ErrorCode::GitRepoPlatformNotFound,
        format!(
            "Platform {} not found, available: [{names}]",
            platform.unwrap_or("None")
        ),
    )
    .into())
}

pub mod artifacts;
pub mod commands;
pub mod revisions;
