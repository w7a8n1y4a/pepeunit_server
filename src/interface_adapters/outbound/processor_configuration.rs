use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use futures_util::{StreamExt, TryStreamExt, stream};
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use uuid::Uuid;

use crate::entities::devices::manifest::Manifest;
use crate::entities::devices::routing::{UnitConversions, UnitPair};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::interface_adapters::outbound::git::GitRevisions;
use crate::interface_adapters::outbound::measurement::UcumRegistry;
use crate::use_cases::telemetry::configuration::{
    RepositoryDefinitions, RepositoryVersion, VersionSelection,
};

pub struct CachedGitDefinitions {
    cache: PathBuf,
    manifests: Arc<UnitManifestRepository>,
    measurements: Arc<UcumRegistry>,
}

impl CachedGitDefinitions {
    const MAX_MANIFEST_BYTES: u64 = 1024 * 1024;
    const MANIFEST: &str = "unit.yml";
    const GIT_READ_CONCURRENCY: usize = 8;

    pub fn new(cache: PathBuf) -> Result<Self> {
        Ok(Self {
            cache,
            manifests: Arc::new(UnitManifestRepository::new()?),
            measurements: Arc::new(UcumRegistry::new()?),
        })
    }

    async fn manifest_bytes(&self, version: &RepositoryVersion) -> Result<Option<Vec<u8>>> {
        version.validate()?;
        let mut child = Command::new("git")
            .arg("-C")
            .arg(self.cache.join(version.repo_uuid.to_string()))
            .args(["cat-file", "blob"])
            .arg(format!("{}:{}", version.commit, Self::MANIFEST))
            .kill_on_drop(true)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("Start Git to read cached Unit manifest")?;
        let mut content = Vec::new();
        child
            .stdout
            .take()
            .context("Read Git stdout")?
            .take(Self::MAX_MANIFEST_BYTES + 1)
            .read_to_end(&mut content)
            .await?;
        if content.len() as u64 > Self::MAX_MANIFEST_BYTES {
            child.kill().await?;
            tracing::warn!(?version, "Unit manifest exceeds the maximum size");
            return Ok(None);
        }
        let status = child.wait().await?;
        if !status.success() {
            ensure!(
                status.code().is_some(),
                "Git terminated while reading manifest for {version:?}"
            );
            tracing::warn!(?version, "Cannot read cached Unit manifest");
            return Ok(None);
        }
        Ok(Some(content))
    }
}

impl RepositoryDefinitions for CachedGitDefinitions {
    async fn selected_commits(&self, units: &[VersionSelection]) -> Result<HashMap<Uuid, String>> {
        GitRevisions { cache: &self.cache }.select(units).await
    }

    async fn manifests(
        &self,
        versions: Vec<RepositoryVersion>,
    ) -> Result<HashMap<RepositoryVersion, Arc<Manifest>>> {
        stream::iter(versions.into_iter().map(|version| async move {
            let Some(content) = self.manifest_bytes(&version).await? else {
                return Ok(None);
            };
            let reader = self.manifests.clone();
            tokio::task::spawn_blocking(move || match reader.read(&content) {
                Ok(manifest) => Some((version, Arc::new(manifest))),
                Err(error) => {
                    tracing::warn!(?version, %error, "Invalid Unit manifest");
                    None
                }
            })
            .await
            .context("Join the Unit manifest reader")
        }))
        .buffer_unordered(Self::GIT_READ_CONCURRENCY)
        .try_filter_map(|manifest| async { Ok(manifest) })
        .try_collect()
        .await
    }

    async fn conversions(&self, pairs: HashSet<UnitPair>) -> Result<UnitConversions> {
        let registry = self.measurements.clone();
        tokio::task::spawn_blocking(move || {
            UnitConversions::new(pairs.into_iter().filter_map(|pair| {
                let conversion = registry.conversion(&pair.0, &pair.1)?;
                Some((pair, conversion))
            }))
        })
        .await
        .context("Join the UCUM conversion reader")
    }
}
