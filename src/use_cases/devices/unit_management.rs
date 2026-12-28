use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::Arc;

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use uuid::Uuid;

use super::firmware::{find_asset, select_tag, selected_tag, validate_tag_branch};
use super::unit::{ReadUnit, UnitCatalog, UnitOwners, owned_unit, unit_not_found};
use crate::entities::devices::{
    firmware::{FirmwareRevision, FirmwareTag},
    manifest::{Manifest, ManifestDocs},
    payload::{Codec, Declaration},
    topics::{Direction, UnitIo, Visibility},
    unit::{Unit, UnitId},
};
use crate::entities::identity::icons::IconContent;
use crate::entities::identity::{Agent, AgentType, UserId, UserRole};
use crate::entities::repositories::{RepositoryId, RepositoryTag};
use crate::entities::shared::{error_code::ErrorCode, name::NamePolicy};
use crate::entities::telemetry::data_pipe::ValueType;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::{authorization::Authorization, icons::IconImages};
use crate::use_cases::repositories::mutation::TaggedManifestReader;
use crate::use_cases::repositories::{
    RepositoryCatalog, RepositoryCredentialVault, RepositoryTags, repository_not_found,
    require_repository_credentials,
};

pub struct NewUnitCommand {
    pub repository: RepositoryId,
    pub visibility_level: Visibility,
    pub name: String,
    pub target_branch: String,
    pub is_auto_update_unit: bool,
    pub target_firmware_asset: Option<String>,
    pub repository_tag_uuid: Option<Uuid>,
}

pub struct CreateUnitRecord {
    pub unit: UnitId,
    pub creator: UserId,
    pub data: NewUnitCommand,
    pub selected_tag: FirmwareTag,
    pub created: NaiveDateTime,
    pub topics: Vec<NewTopic>,
}

pub struct NewTopic {
    pub name: String,
    pub direction: Direction,
    pub reserved: bool,
    pub default_pipe: DefaultPipe,
}

#[derive(Clone, Copy)]
pub enum DefaultPipe {
    ReservedInput,
    LastValue(ValueType, Option<i64>),
    TimeWindow,
}

impl DefaultPipe {
    pub(crate) fn for_topic(
        direction: Direction,
        reserved: bool,
        declaration: Option<&Declaration>,
    ) -> Self {
        if reserved {
            match direction {
                Direction::Input => Self::ReservedInput,
                Direction::Output => Self::TimeWindow,
            }
        } else if declaration.is_some_and(|topic| topic.field.kind.numeric()) {
            Self::LastValue(ValueType::Number, None)
        } else {
            let max_chars = declaration.and_then(|topic| {
                let max_bytes = topic.field.max_bytes?;
                let chars = match topic.codec {
                    Codec::Json => return None,
                    Codec::Utf8 => max_bytes,
                    Codec::Raw => max_bytes.div_ceil(3).checked_mul(4)?,
                };
                i64::try_from(chars).ok()
            });
            Self::LastValue(ValueType::Text, max_chars)
        }
    }
}

pub struct UnitTopic {
    pub uuid: Uuid,
    pub topic: String,
    pub qos: u8,
}

pub struct UnitTopics {
    pub input: BTreeMap<String, UnitTopic>,
    pub output: BTreeMap<String, UnitTopic>,
}

pub trait UnitManagementStore: UnitCatalog + UnitOwners + RepositoryCatalog {
    fn create_unit(
        &self,
        record: CreateUnitRecord,
        icon: IconContent,
    ) -> impl Future<Output = Result<Option<Unit>>> + Send;
    fn topic_uuids(
        &self,
        unit: Uuid,
    ) -> impl Future<Output = Result<HashMap<(Direction, String), Uuid>>> + Send;
}

pub trait ProcessorNotifier: Send + Sync {
    fn reload(&self) -> impl Future<Output = ()> + Send;
}

pub trait UnitHistory: Send + Sync {
    fn clear(&self, topics: &[Uuid]) -> impl Future<Output = Result<()>> + Send;
}

pub trait UnitRemovalStore: Send + Sync {
    type Pending: PendingUnitRemoval;

    fn lock_unit_for_removal(
        &self,
        unit: UnitId,
    ) -> impl Future<Output = Result<Option<Self::Pending>>> + Send;
}

pub trait PendingUnitRemoval: Send {
    fn creator(&self) -> UserId;
    fn stage_delete(&mut self) -> impl Future<Output = Result<Vec<Uuid>>> + Send;
    fn commit(self) -> impl Future<Output = Result<()>> + Send;
}

#[derive(Clone)]
pub struct ReadSelectedManifest<W, M> {
    pub tags: W,
    pub documents: M,
}

pub struct CreateUnit<R, W, M, I, V, P> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub images: I,
    pub vault: V,
    pub notifier: P,
}

pub struct RemoveUnit<R, H, P> {
    pub store: R,
    pub history: H,
    pub notifier: P,
}

pub struct ListUnitTopics<R, W, M> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub domain: String,
}

pub struct ReadUnitDocumentation<R, W, M> {
    pub unit: ReadUnit<R>,
    pub selected: ReadSelectedManifest<W, M>,
}

impl<R: UnitCatalog, W: RepositoryTags, M: TaggedManifestReader> ReadUnitDocumentation<R, W, M> {
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<Option<(FirmwareTag, ManifestDocs)>, ApplicationError> {
        let unit = self.unit.execute(agent, uuid).await?;
        if !matches!(agent,Agent::Unit(id) if *id==uuid) {
            Authorization(agent).check_creator(Some(unit.creator_uuid), "Unit")?;
        }
        if unit.selected_repository_tag_uuid.is_none() {
            return Ok(None);
        }
        let (tag, manifest) = self.selected.for_unit(&unit).await?;
        Ok(Some((tag, manifest.docs().clone())))
    }
}

impl<W: RepositoryTags, M: TaggedManifestReader> ReadSelectedManifest<W, M> {
    pub(crate) async fn for_uuid(
        &self,
        store: &impl UnitCatalog,
        uuid: Uuid,
    ) -> Result<(FirmwareTag, Manifest), ApplicationError> {
        let unit = store.unit(uuid).await?.ok_or_else(unit_not_found)?;
        self.for_unit(&unit).await
    }

    pub(crate) async fn field_for_io(
        &self,
        store: &impl UnitCatalog,
        io: &UnitIo,
    ) -> Result<Arc<Declaration>, ApplicationError> {
        let (version, manifest) = self.for_uuid(store, io.unit_uuid).await?;
        Ok(Arc::clone(manifest_field(io, &version, &manifest)?))
    }

    pub(crate) async fn for_unit(
        &self,
        unit: &Unit,
    ) -> Result<(FirmwareTag, Manifest), ApplicationError> {
        let tag = selected_tag(&self.tags, unit).await?;
        let manifest = self.read(&tag).await?;
        Ok((FirmwareTag::from(&tag), manifest))
    }

    pub(super) async fn read(&self, tag: &RepositoryTag) -> Result<Manifest, ApplicationError> {
        self.documents.parse(tag.unit_yml_file.clone()).await
    }
}

pub(crate) fn manifest_field<'a>(
    io: &UnitIo,
    version: &FirmwareTag,
    manifest: &'a Manifest,
) -> Result<&'a Arc<Declaration>, Fault> {
    manifest
        .topics(io.direction)
        .get(&io.topic_name)
        .ok_or_else(|| {
            Fault::unit_io_invalid(
                ErrorCode::UnitIoNotFound,
                format!(
                    "UnitIO {} '{}' is missing for tag {}",
                    io.direction.as_wire(),
                    io.topic_name,
                    version.tag_name
                ),
            )
        })
}

impl<R, W, M, I, V, P> CreateUnit<R, W, M, I, V, P>
where
    R: UnitManagementStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    I: IconImages,
    V: RepositoryCredentialVault,
    P: ProcessorNotifier,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        mut data: NewUnitCommand,
    ) -> Result<Unit, ApplicationError> {
        let creator = UserId(Authorization(agent).user(UserRole::User)?.uuid);
        validate_name(&data.name)?;
        let row = self
            .store
            .find(data.repository.0)
            .await?
            .ok_or_else(repository_not_found)?;
        if row.repository.is_creation_blocked {
            return Err(Fault::forbidden(
                crate::entities::shared::error_code::ErrorCode::RepoCreationBlocked,
                "Unit creation from this repository is disabled",
            )
            .into());
        }
        require_repository_credentials(&self.vault, &row.repository, creator.0)?;
        let created = Utc::now().naive_utc();
        if data.is_auto_update_unit {
            data.repository_tag_uuid = None;
        }
        let selection = FirmwareRevision {
            branch: &data.target_branch,
            automatic: data.is_auto_update_unit,
            target_repository_tag_uuid: data.repository_tag_uuid,
            asset_name: data.target_firmware_asset.as_deref(),
        };
        let tag = select_tag(&self.selected.tags, &row.repository, &selection).await?;
        if !data.is_auto_update_unit {
            validate_tag_branch(&row.repository, &data.target_branch, &tag)?;
        }
        if let Some(asset_name) = &data.target_firmware_asset {
            find_asset(&tag, asset_name)?;
        }
        let manifest = self.selected.read(&tag).await?;
        let unit = UnitId(Uuid::new_v4());
        let icon = self.images.generate(unit.0.to_string()).await?;
        let topics = new_topics(&manifest);
        let unit = self
            .store
            .create_unit(
                CreateUnitRecord {
                    unit,
                    creator,
                    data,
                    selected_tag: FirmwareTag::from(&tag),
                    created,
                    topics,
                },
                icon,
            )
            .await?
            .ok_or_else(|| {
                Fault::unit_invalid(ErrorCode::UnitNameNotUnique, "Name is not unique")
            })?;
        self.notifier.reload().await;
        Ok(unit)
    }
}

impl<R: UnitRemovalStore, H: UnitHistory, P: ProcessorNotifier> RemoveUnit<R, H, P> {
    pub async fn execute(&self, agent: &Agent, unit: UnitId) -> Result<(), ApplicationError> {
        let authorization = Authorization(agent);
        authorization.user(UserRole::User)?;
        let mut removal = self
            .store
            .lock_unit_for_removal(unit)
            .await?
            .ok_or_else(unit_not_found)?;
        authorization.check_creator(Some(removal.creator().0), "Unit")?;
        let topics = removal.stage_delete().await?;
        self.history.clear(&topics).await?;
        removal.commit().await?;
        self.notifier.reload().await;
        Ok(())
    }
}

impl<R: UnitManagementStore, W: RepositoryTags, M: TaggedManifestReader> ListUnitTopics<R, W, M> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<UnitTopics, ApplicationError> {
        let unit = owned_unit(
            &self.store,
            agent,
            uuid,
            &[AgentType::User, AgentType::Unit],
        )
        .await?;
        let (version, manifest) = self.selected.for_unit(&unit).await?;
        let addresses = self.store.topic_uuids(uuid).await?;
        let [input, output] = Direction::ALL.map(|direction| {
            manifest
                .topics(direction)
                .iter()
                .map(|(name, declaration)| {
                    let uuid = addresses.get(&(direction, name.clone())).ok_or_else(|| {
                        Fault::unit_io_invalid(
                            ErrorCode::UnitIoNotFound,
                            format!(
                                "UnitIO {} '{name}' is missing for tag {}",
                                direction.as_wire(),
                                version.tag_name
                            ),
                        )
                    })?;
                    Ok((
                        name.clone(),
                        UnitTopic {
                            uuid: *uuid,
                            topic: format!("{}/{uuid}", self.domain),
                            qos: declaration.qos.unwrap_or_default(),
                        },
                    ))
                })
                .collect::<Result<BTreeMap<_, _>, Fault>>()
        });
        Ok(UnitTopics {
            input: input?,
            output: output?,
        })
    }
}

pub(super) fn validate_name(name: &str) -> Result<(), Fault> {
    if NamePolicy::allows(name) {
        return Ok(());
    }
    Err(Fault::unit_invalid(
        ErrorCode::UnitNameInvalid,
        "Name is not correct",
    ))
}

pub(crate) fn new_topics(manifest: &Manifest) -> Vec<NewTopic> {
    let mut topics = Vec::new();
    for direction in Direction::ALL {
        let declarations = manifest.topics(direction);
        let mut names: Vec<_> = declarations.keys().collect();
        names.sort_unstable();
        topics.extend(names.into_iter().map(|name| {
            let reserved = manifest.is_reserved(direction, name);
            NewTopic {
                name: name.clone(),
                direction,
                reserved,
                default_pipe: DefaultPipe::for_topic(
                    direction,
                    reserved,
                    Some(&declarations[name]),
                ),
            }
        }));
    }
    topics
}
