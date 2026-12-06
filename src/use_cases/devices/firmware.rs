use chrono::Utc;
use uuid::Uuid;

use super::unit::{UnitCatalog, UnitOwners, owned_unit};
use crate::entities::devices::{
    firmware::{FirmwareRevision, FirmwareTag},
    unit::Unit,
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::repositories::{FirmwareAsset, Repository, RepositoryTag};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::{RepositoryTags, require_branch};

pub struct ReadFirmwareTag<R> {
    pub catalog: R,
}

impl<R: UnitCatalog + UnitOwners> ReadFirmwareTag<R> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<FirmwareTag, ApplicationError> {
        let unit = owned_unit(
            &self.catalog,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        Ok(unit_firmware_tag(&unit)?)
    }
}

pub(super) fn unit_firmware_tag(unit: &Unit) -> Result<FirmwareTag, Fault> {
    Ok(FirmwareTag {
        uuid: unit
            .selected_repository_tag_uuid
            .ok_or_else(no_selected_tag)?,
        tag_name: unit.selected_tag_name.clone().ok_or_else(no_selected_tag)?,
        revision: unit
            .selected_tag_revision
            .clone()
            .ok_or_else(no_selected_tag)?,
    })
}

pub(super) fn no_selected_tag() -> Fault {
    Fault::git_invalid(
        ErrorCode::GitRepoVersionMissing,
        "Select a repository tag for this Unit",
    )
}

pub(super) async fn selected_tag(
    tags: &impl RepositoryTags,
    unit: &Unit,
) -> Result<RepositoryTag, ApplicationError> {
    let uuid = unit
        .selected_repository_tag_uuid
        .ok_or_else(no_selected_tag)?;
    Ok(tags
        .tag(unit.repo_uuid, uuid)
        .await?
        .ok_or_else(no_selected_tag)?)
}

pub(super) async fn select_tag(
    tags: &impl RepositoryTags,
    repo: &Repository,
    revision: &FirmwareRevision<'_>,
) -> Result<RepositoryTag, ApplicationError> {
    if revision.automatic {
        require_branch(repo, revision.branch)?;
        let asset_name = require_asset_name(revision.asset_name)?;
        return Ok(tags
            .latest_release(repo.uuid, revision.branch, asset_name)
            .await?
            .ok_or_else(|| {
                Fault::git_invalid(
                    ErrorCode::GitRepoVersionMissing,
                    format!(
                        "Branch '{}' has no published tag with asset '{asset_name}'",
                        revision.branch
                    ),
                )
            })?);
    }
    let uuid = revision
        .target_repository_tag_uuid
        .ok_or_else(no_selected_tag)?;
    Ok(tags.tag(repo.uuid, uuid).await?.ok_or_else(|| {
        Fault::git_invalid(
            ErrorCode::GitRepoTagNotFound,
            "The selected tag is not in the repository",
        )
    })?)
}

pub(super) fn validate_tag_branch(
    repo: &Repository,
    branch: &str,
    tag: &RepositoryTag,
) -> Result<(), Fault> {
    require_branch(repo, branch)?;
    if !tag.available_branches.iter().any(|name| name == branch) {
        return Err(Fault::git_invalid(
            ErrorCode::GitRepoTagNotInBranch,
            format!("Tag '{}' is not on branch '{branch}'", tag.tag_name),
        ));
    }
    Ok(())
}

fn require_asset_name(name: Option<&str>) -> Result<&str, Fault> {
    name.filter(|name| !name.is_empty() && name.len() <= 4096)
        .ok_or_else(|| {
            Fault::unit_invalid(
                ErrorCode::GitRepoAssetNotFound,
                "Select a release asset with a name of at most 4096 bytes",
            )
        })
}

pub(super) fn find_asset<'a>(
    tag: &'a RepositoryTag,
    name: &str,
) -> Result<&'a FirmwareAsset, Fault> {
    require_asset_name(Some(name))?;
    let published = tag
        .release_publish_datetime
        .is_some_and(|date| date <= Utc::now());
    tag.assets
        .iter()
        .find(|asset| published && asset.name == name)
        .ok_or_else(|| {
            Fault::git_invalid(
                ErrorCode::GitRepoAssetNotFound,
                format!(
                    "Tag '{}' has no published asset named '{name}'",
                    tag.tag_name
                ),
            )
        })
}

pub mod artifacts;
pub mod commands;
pub mod revisions;
