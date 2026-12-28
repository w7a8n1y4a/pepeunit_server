use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result};
use futures_util::{StreamExt, TryStreamExt, stream};

use crate::entities::devices::manifest::Manifest;
use crate::entities::devices::routing::{UnitConversions, UnitPair};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::interface_adapters::outbound::measurement::UcumRegistry;
use crate::use_cases::telemetry::configuration::{RepositoryDefinitions, TagManifestKey};

use super::postgres::PostgresStore;

#[derive(Clone)]
pub struct PostgresDefinitions {
    store: PostgresStore,
    manifests: Arc<UnitManifestRepository>,
    measurements: Arc<UcumRegistry>,
}

impl PostgresDefinitions {
    const MANIFEST_PARSE_CONCURRENCY: usize = 8;

    pub fn new(store: PostgresStore) -> Result<Self> {
        Ok(Self {
            store,
            manifests: Arc::new(UnitManifestRepository::new()?),
            measurements: Arc::new(UcumRegistry::new()?),
        })
    }
}

impl RepositoryDefinitions for PostgresDefinitions {
    async fn manifests(
        &self,
        tags: Vec<TagManifestKey>,
    ) -> Result<HashMap<TagManifestKey, Arc<Manifest>>> {
        let manifests = self.store.tagged_manifests(&tags).await?;
        stream::iter(manifests.into_iter().map(|(tag, content)| async move {
            let reader = self.manifests.clone();
            tokio::task::spawn_blocking(move || match reader.read_tagged(&content) {
                Ok(manifest) => Some((tag, Arc::new(manifest))),
                Err(error) => {
                    tracing::warn!(?tag, %error, "Invalid Unit manifest");
                    None
                }
            })
            .await
            .context("Join the Unit manifest reader")
        }))
        .buffer_unordered(Self::MANIFEST_PARSE_CONCURRENCY)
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
