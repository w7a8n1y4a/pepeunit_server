use std::future::Future;

use uuid::Uuid;

use super::{find_asset, selected_tag};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::repositories::{FirmwareAsset, GitCredentials, Repository};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::unit::{UnitCatalog, UnitOwners, owned_unit};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::{
    RepositoryCatalog, RepositoryCredentialVault, RepositoryTags, repository_not_found,
};

pub const FIRMWARE_ASSET_PATH: &str = "/units/{uuid}/firmware/asset";

pub(super) fn asset_url(
    api_base: &str,
    unit_uuid: Uuid,
    tag_uuid: Uuid,
    name: &str,
) -> anyhow::Result<reqwest::Url> {
    let path = FIRMWARE_ASSET_PATH.replace("{uuid}", &unit_uuid.to_string());
    let mut url = reqwest::Url::parse(&format!("{api_base}{path}"))?;
    url.query_pairs_mut()
        .append_pair("repository_tag_uuid", &tag_uuid.to_string())
        .append_pair("asset_name", name);
    anyhow::ensure!(
        url.as_str().len() <= 2048,
        "Firmware asset URL exceeds 2048 bytes"
    );
    Ok(url)
}

pub trait FirmwareAssets: Send + Sync {
    type Body: Send + 'static;

    fn download(
        &self,
        repo: &Repository,
        asset: &FirmwareAsset,
        credentials: Option<&GitCredentials>,
    ) -> impl Future<Output = Result<Self::Body, ApplicationError>> + Send;
}

pub struct DownloadFirmware<R, V, A> {
    pub catalog: R,
    pub vault: V,
    pub assets: A,
}

impl<R, V, A> DownloadFirmware<R, V, A>
where
    R: UnitCatalog + UnitOwners + RepositoryCatalog + RepositoryTags,
    V: RepositoryCredentialVault,
    A: FirmwareAssets,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        tag_uuid: Uuid,
        name: &str,
    ) -> Result<A::Body, ApplicationError> {
        let unit = owned_unit(
            &self.catalog,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        if unit.target_firmware_asset.as_deref() != Some(name) {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoAssetNotFound,
                "The selected firmware asset has changed",
            )
            .into());
        }
        let row = self
            .catalog
            .find(unit.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?;
        let tag = selected_tag(&self.catalog, &unit).await?;
        if tag.uuid != tag_uuid {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoTagNotFound,
                "The selected firmware tag has changed",
            )
            .into());
        }
        let asset = find_asset(&tag, name)?;
        let entries = self.vault.open(
            row.repository
                .cipher_credentials_private_repository
                .as_deref(),
        )?;
        let credentials = if row.repository.is_public_repository {
            None
        } else {
            Some(entries.first_valid().ok_or_else(|| {
                Fault::repo_invalid(
                    ErrorCode::RepoNoValidCredentials,
                    "No valid credentials for this repository",
                )
            })?)
        };
        self.assets
            .download(&row.repository, asset, credentials)
            .await
    }
}
