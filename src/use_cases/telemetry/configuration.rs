use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use anyhow::{Result, ensure};
use uuid::Uuid;

use crate::entities::devices::manifest::Manifest;
use crate::entities::devices::payload::{Declaration, Routing};
use crate::entities::devices::routing::{SelectedLink, UnitConversions, UnitPair};
use crate::entities::devices::topics::Direction;
use crate::entities::telemetry::data_pipe::{AlertTarget, DataPipeConfig};

pub struct VersionSelection {
    pub unit_uuid: Uuid,
    pub repo_uuid: Uuid,
    pub target_branch: String,
    pub target_commit: Option<String>,
    pub is_auto_update_unit: bool,
    pub is_compilable_unit: bool,
    pub is_only_tag_update: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RepositoryVersion {
    pub repo_uuid: Uuid,
    pub commit: String,
}

pub struct UnitIo {
    pub uuid: Uuid,
    pub unit_uuid: Uuid,
    pub creator_uuid: Uuid,
    pub direction: Direction,
    pub topic_name: String,
}

pub struct Link {
    pub output_uuid: Uuid,
    pub input_uuid: Uuid,
    pub creator_uuid: Option<Uuid>,
}

pub struct ConfigurationRows {
    pub units: Vec<VersionSelection>,
    pub nodes: Vec<UnitIo>,
    pub links: Vec<Link>,
}

pub struct Node {
    pub unit_io: UnitIo,
    pub declaration: Arc<Declaration>,
    reserved_input: bool,
}

pub enum PipeConfiguration {
    Parsed(Arc<ConfiguredPipe>),
    Missing,
    Invalid,
}

pub struct ConfiguredPipe {
    pub config: DataPipeConfig,
    pub target: AlertTarget,
}

pub type PipeConfigurations = HashMap<Uuid, Arc<ConfiguredPipe>>;

#[derive(Default)]
pub struct Snapshot {
    pub nodes: HashMap<Uuid, Node>,
    pub links: HashMap<Uuid, HashSet<Uuid>>,
    pub conversions: UnitConversions,
    pub commits: HashMap<Uuid, String>,
    manifests: HashMap<RepositoryVersion, Arc<Manifest>>,
}

pub trait ConfigurationRepository: Send + Sync {
    fn rows(&self) -> impl Future<Output = Result<ConfigurationRows>> + Send;

    fn active_pipes(&self)
    -> impl Future<Output = Result<HashMap<Uuid, PipeConfiguration>>> + Send;
}

pub trait RepositoryDefinitions: Send + Sync {
    fn selected_commits(
        &self,
        units: &[VersionSelection],
    ) -> impl Future<Output = Result<HashMap<Uuid, String>>> + Send;
    fn manifests(
        &self,
        versions: Vec<RepositoryVersion>,
    ) -> impl Future<Output = Result<HashMap<RepositoryVersion, Arc<Manifest>>>> + Send;
    fn conversions(
        &self,
        pairs: HashSet<UnitPair>,
    ) -> impl Future<Output = Result<UnitConversions>> + Send;
}

pub struct RefreshConfiguration<R, D> {
    pub database: R,
    pub definitions: D,
}

impl<R: ConfigurationRepository, D: RepositoryDefinitions> RefreshConfiguration<R, D> {
    pub async fn execute(&self, previous: &Snapshot) -> Result<Snapshot> {
        let rows = self.database.rows().await?;
        let commits = self.definitions.selected_commits(&rows.units).await?;
        let versions: HashMap<_, _> = rows
            .units
            .iter()
            .filter_map(|unit| {
                let commit = commits.get(&unit.unit_uuid)?;
                Some((
                    unit.unit_uuid,
                    RepositoryVersion {
                        repo_uuid: unit.repo_uuid,
                        commit: commit.clone(),
                    },
                ))
            })
            .collect();

        let mut manifests = HashMap::new();
        let mut missing = HashSet::new();
        for version in versions.values() {
            if let Some(manifest) = previous.manifests.get(version) {
                manifests.insert(version.clone(), Arc::clone(manifest));
            } else {
                missing.insert(version.clone());
            }
        }
        manifests.extend(
            self.definitions
                .manifests(missing.into_iter().collect())
                .await?,
        );

        let mut snapshot = Snapshot::build(rows, commits, &versions, manifests);
        snapshot.conversions = self.definitions.conversions(snapshot.unit_pairs()).await?;
        Ok(snapshot)
    }

    pub async fn active_pipes(&self, previous: &PipeConfigurations) -> Result<PipeConfigurations> {
        let rows = self.database.active_pipes().await?;
        Ok(rows
            .into_iter()
            .filter_map(|(uuid, stored)| match stored {
                PipeConfiguration::Parsed(pipe) => Some((uuid, pipe)),
                PipeConfiguration::Missing => {
                    previous.get(&uuid).map(|pipe| (uuid, Arc::clone(pipe)))
                }
                PipeConfiguration::Invalid => None,
            })
            .collect())
    }
}

impl RepositoryVersion {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            Self::is_commit_id(&self.commit),
            "invalid selected commit for repo {}",
            self.repo_uuid
        );
        Ok(())
    }

    pub fn is_commit_id(commit: &str) -> bool {
        matches!(commit.len(), 40 | 64)
            && commit
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }
}

impl Snapshot {
    fn build(
        rows: ConfigurationRows,
        mut commits: HashMap<Uuid, String>,
        versions: &HashMap<Uuid, RepositoryVersion>,
        manifests: HashMap<RepositoryVersion, Arc<Manifest>>,
    ) -> Self {
        let mut units: HashMap<_, _> = versions
            .iter()
            .filter_map(|(uuid, version)| Some((*uuid, manifests.get(version)?)))
            .collect();
        let mut nodes = HashMap::with_capacity(rows.nodes.len());
        let mut counts = HashMap::<_, usize>::new();
        for unit_io in rows.nodes {
            let uuid = unit_io.unit_uuid;
            let Some(manifest) = units.get(&uuid) else {
                continue;
            };
            let (direction, topic) = (unit_io.direction, &unit_io.topic_name);
            let declaration = manifest.topics(direction).get(topic);
            let Some(declaration) = declaration else {
                tracing::warn!(unit = %uuid, %topic, "Missing manifest declaration for UnitIO");
                units.remove(&uuid);
                continue;
            };
            let reserved_input = direction == Direction::Input && manifest.is_reserved_input(topic);
            nodes.insert(
                unit_io.uuid,
                Node {
                    unit_io,
                    reserved_input,
                    declaration: Arc::clone(declaration),
                },
            );
            *counts.entry(uuid).or_default() += 1;
        }
        commits.retain(|uuid, _| {
            units.get(uuid).is_some_and(|manifest| {
                let complete =
                    counts.get(uuid).copied().unwrap_or_default() == manifest.topic_count();
                if !complete {
                    tracing::warn!(unit = %uuid, "Incomplete UnitIO set");
                }
                complete
            })
        });
        nodes.retain(|_, node| commits.contains_key(&node.unit_io.unit_uuid));

        let mut links = HashMap::<_, HashSet<_>>::new();
        for link in rows.links {
            let (Some(source), Some(target)) =
                (nodes.get(&link.output_uuid), nodes.get(&link.input_uuid))
            else {
                continue;
            };
            if source.unit_io.direction != Direction::Output
                || target.unit_io.direction != Direction::Input
            {
                tracing::warn!(output = %link.output_uuid, input = %link.input_uuid, "Link requires an Output and an Input");
                continue;
            }
            if target.reserved_input && link.creator_uuid != Some(target.unit_io.creator_uuid) {
                tracing::warn!(output = %link.output_uuid, input = %link.input_uuid, "Reserved Input requires its creator's approval");
                continue;
            }
            links
                .entry(link.output_uuid)
                .or_default()
                .insert(link.input_uuid);
        }
        Self {
            nodes,
            links,
            conversions: UnitConversions::default(),
            commits,
            manifests,
        }
    }

    fn unit_pairs(&self) -> HashSet<UnitPair> {
        let mut pairs = HashSet::new();
        for (output_uuid, input_uuids) in &self.links {
            let output = &self.nodes[output_uuid].declaration;
            for input_uuid in input_uuids {
                let input = &self.nodes[input_uuid].declaration.field;
                match output.routing {
                    Some(Routing::Broadcast) => {
                        UnitConversions::collect_pairs(Some(&output.field), input, &mut pairs);
                    }
                    Some(Routing::SelectedLink) => {
                        for field in SelectedLink::fields(&output.field) {
                            UnitConversions::collect_pairs(Some(field), input, &mut pairs);
                        }
                    }
                    None => {}
                }
            }
        }
        pairs
    }
}
