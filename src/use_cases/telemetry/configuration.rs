use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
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

pub(crate) fn processing_worker(uuid: Uuid, workers: usize) -> usize {
    let key = uuid.as_u128();
    ((key ^ (key >> u64::BITS)) % workers as u128) as usize
}

#[derive(Clone, Copy, Serialize, Deserialize)]
pub(crate) struct ProbeRoute {
    pub output: Uuid,
    pub input: Uuid,
}

pub(crate) struct Probe {
    pub routes: Vec<ProbeRoute>,
    pub snapshot: Snapshot,
    pub pipes: PipeConfigurations,
    delivered: std::sync::atomic::AtomicU64,
    processed: std::sync::atomic::AtomicU64,
    stored: std::sync::atomic::AtomicU64,
}

impl Probe {
    const MAX_ROUTES: usize = 64;

    pub(crate) fn new(creator_uuid: Uuid, workers: usize, route_limit: usize) -> Result<Self> {
        ensure!(
            workers > 0,
            "Calibration requires at least one DataPipe worker"
        );
        ensure!(route_limit > 0, "Calibration requires at least one route");
        let count = route_limit.min(workers).min(Self::MAX_ROUTES);
        let mut routes = Vec::with_capacity(count);
        let mut assigned = HashSet::with_capacity(count);
        let mut snapshot = Snapshot::default();
        let mut pipes = PipeConfigurations::with_capacity(count);
        let incoming = Arc::new(serde_json::from_str::<Declaration>(
            r#"{"type":"int","codec":"json","qos":1}"#,
        )?);
        let outgoing = Arc::new(serde_json::from_str::<Declaration>(
            r#"{"type":"int","codec":"json","routing":"broadcast"}"#,
        )?);
        while routes.len() < count {
            let output = Uuid::new_v4();
            if !assigned.insert(processing_worker(output, workers)) {
                continue;
            }
            let input = Uuid::new_v4();
            let unit_uuid = Uuid::new_v4();
            routes.push(ProbeRoute { output, input });
            for (uuid, direction, topic_name, declaration) in [
                (input, Direction::Input, "input", &incoming),
                (output, Direction::Output, "output", &outgoing),
            ] {
                snapshot.nodes.insert(
                    uuid,
                    Node {
                        unit_io: UnitIo {
                            uuid,
                            unit_uuid,
                            creator_uuid,
                            direction,
                            topic_name: topic_name.into(),
                        },
                        declaration: Arc::clone(declaration),
                        reserved_input: false,
                    },
                );
            }
            snapshot.links.insert(output, HashSet::from([input]));
            let pipe = ConfiguredPipe {
                config: serde_json::from_str(
                    r#"{
                    "active_period": {"type":"Permanent"},
                    "filters": {"type_input_value":"Number","max_rate":0,"max_size":0},
                    "processing_policy": {"policy_type":"TimeWindow","time_window_size":60}
                }"#,
                )?,
                target: AlertTarget {
                    unit_io_uuid: output,
                    unit_uuid,
                    creator_uuid,
                    unit_name: "Calibration".into(),
                    topic_name: "output".into(),
                },
            };
            pipes.insert(output, Arc::new(pipe));
        }
        Ok(Self {
            routes,
            snapshot,
            pipes,
            delivered: Default::default(),
            processed: Default::default(),
            stored: Default::default(),
        })
    }

    pub(crate) fn observe(&self, messages: super::resources::MessageCounts, stored: u64) {
        use std::sync::atomic::Ordering;
        self.delivered
            .fetch_add(messages.local_in, Ordering::Relaxed);
        self.processed
            .fetch_add(messages.local_out, Ordering::Relaxed);
        self.stored.fetch_add(stored, Ordering::Relaxed);
    }

    pub(crate) fn counts(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering;
        (
            self.delivered.load(Ordering::Relaxed),
            self.processed.load(Ordering::Relaxed),
            self.stored.load(Ordering::Relaxed),
        )
    }
}
