use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use uuid::Uuid;

use crate::entities::devices::manifest::Manifest;
use crate::entities::devices::payload::{Declaration, Routing};
use crate::entities::devices::routing::{SelectedLink, UnitConversions, UnitPair};
use crate::entities::devices::topics::Direction;
use crate::entities::telemetry::data_pipe::{AlertTarget, DataPipeConfig};
use crate::use_cases::federation::delivery::Destination;

pub struct TagSelection {
    pub unit_uuid: Uuid,
    pub tag: TagManifestKey,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TagManifestKey {
    pub repo_uuid: Uuid,
    pub tag_uuid: Uuid,
    pub revision: String,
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
    pub units: Vec<TagSelection>,
    pub nodes: Vec<UnitIo>,
    pub links: Vec<Link>,
    pub external: Vec<(Uuid, Destination)>,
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
    pub external: HashMap<Uuid, Vec<Destination>>,
    pub conversions: UnitConversions,
    manifests: HashMap<TagManifestKey, Arc<Manifest>>,
}

pub trait ConfigurationRepository: Send + Sync {
    fn rows(&self) -> impl Future<Output = Result<ConfigurationRows>> + Send;

    fn active_pipes(&self)
    -> impl Future<Output = Result<HashMap<Uuid, PipeConfiguration>>> + Send;
}

pub trait RepositoryDefinitions: Send + Sync {
    fn manifests(
        &self,
        tags: Vec<TagManifestKey>,
    ) -> impl Future<Output = Result<HashMap<TagManifestKey, Arc<Manifest>>>> + Send;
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
        let tags: HashMap<_, _> = rows
            .units
            .iter()
            .map(|unit| (unit.unit_uuid, unit.tag.clone()))
            .collect();

        let mut manifests = HashMap::new();
        let mut missing = HashSet::new();
        for tag in tags.values() {
            if let Some(manifest) = previous.manifests.get(tag) {
                manifests.insert(tag.clone(), Arc::clone(manifest));
            } else {
                missing.insert(tag.clone());
            }
        }
        manifests.extend(
            self.definitions
                .manifests(missing.into_iter().collect())
                .await?,
        );

        let mut snapshot = Snapshot::build(rows, &tags, manifests);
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

impl Snapshot {
    fn build(
        rows: ConfigurationRows,
        tags: &HashMap<Uuid, TagManifestKey>,
        manifests: HashMap<TagManifestKey, Arc<Manifest>>,
    ) -> Self {
        let mut units: HashMap<_, _> = tags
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
        units.retain(|uuid, manifest| {
            let complete = counts.get(uuid).copied().unwrap_or_default() == manifest.topic_count();
            if !complete {
                tracing::warn!(unit = %uuid, "Incomplete UnitIO set");
            }
            complete
        });
        nodes.retain(|_, node| units.contains_key(&node.unit_io.unit_uuid));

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
        let mut external = HashMap::<_, Vec<_>>::new();
        for (output, destination) in rows.external {
            if let Some(node) = nodes.get(&output)
                && node.unit_io.direction == Direction::Output
                && units.get(&node.unit_io.unit_uuid).is_some_and(|manifest| {
                    !manifest.is_reserved(Direction::Output, &node.unit_io.topic_name)
                })
            {
                external.entry(output).or_default().push(destination);
            }
        }
        Self {
            nodes,
            links,
            external,
            conversions: UnitConversions::default(),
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
