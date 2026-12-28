use std::{future::Future, sync::Arc};

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use num_bigint::BigUint;
use serde_json::{Map, Value};
use uuid::Uuid;

use super::firmware::selected_tag;
use super::unit::{UnitCatalog, UnitOwners, UnitStateCipher, owned_unit, unit_not_found};
use super::unit_management::ReadSelectedManifest;
use crate::entities::devices::{
    environment::{DeviceEnvironment, EnvironmentSize, RuntimeVariable as Variable},
    firmware::FirmwareTag,
    literal::{JsonLiteralError, LiteralError, LiteralProblem, ManifestLiteral},
    manifest::Manifest,
    unit::Unit,
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault, FaultKind};
use crate::use_cases::repositories::mutation::TaggedManifestReader;
use crate::use_cases::repositories::{RepositoryCatalog, RepositoryTags};

#[derive(Clone)]
pub struct FirmwareEnvironment {
    pub domain: String,
    pub http_type: &'static str,
    pub mqtt_host: String,
    pub mqtt_port: u16,
}

pub struct FirmwareIntervals {
    pub mqtt_keepalive: i32,
    pub state_send_interval: i32,
}

pub trait FirmwareCredentials: Send + Sync {
    fn unit_token(&self, uuid: Uuid) -> Result<String>;
    fn random_unit_key(&self) -> Result<String>;
}

pub trait EnvironmentStore: UnitCatalog + UnitOwners + RepositoryCatalog {
    fn put_override(
        &self,
        uuid: Uuid,
        creator: Uuid,
        ciphertext: Option<String>,
    ) -> impl Future<Output = Result<()>> + Send;
    fn take_override(&self, uuid: Uuid) -> impl Future<Output = Result<Option<String>>> + Send;
    fn override_limit(&self) -> impl Future<Output = Result<i32>> + Send;
    fn firmware_intervals(&self) -> impl Future<Output = Result<FirmwareIntervals>> + Send;
    fn save_environment(
        &self,
        unit: &Unit,
        ciphertext: String,
        updated_at: NaiveDateTime,
    ) -> impl Future<Output = Result<bool>> + Send;
    fn reset_environment(
        &self,
        uuid: Uuid,
        updated_at: NaiveDateTime,
    ) -> impl Future<Output = Result<bool>> + Send;
}

pub struct UnitEnvironments<R, W, M, C, T> {
    pub store: R,
    pub selected: ReadSelectedManifest<W, M>,
    pub instance: FirmwareEnvironment,
    pub cipher: C,
    pub credentials: T,
}

struct SelectedUnit {
    pub unit: Unit,
    pub version: FirmwareTag,
    pub manifest: Manifest,
}

pub struct ReadUnitEnvironment<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct MeasureUnitEnvironment<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct SaveUnitEnvironment<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct ResetUnitEnvironment<R>(pub R);

enum EnvironmentEdits<'a> {
    Json(&'a str),
    Dotenv(&'a [u8]),
}

pub trait EnvironmentSchemaDocuments: Send + Sync {
    fn read_environment_schema(
        &self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<String, ApplicationError>> + Send;
}

pub struct ReadUnitEnvironmentSchema<R, W, M> {
    pub store: R,
    pub tags: W,
    pub documents: M,
}

impl<R, W, M> ReadUnitEnvironmentSchema<R, W, M>
where
    R: UnitCatalog + UnitOwners,
    W: RepositoryTags,
    M: EnvironmentSchemaDocuments,
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<String, ApplicationError> {
        let unit = owned_unit(&self.store, agent, uuid, &[AgentType::User]).await?;
        let tag = selected_tag(&self.tags, &unit).await?;
        self.documents
            .read_environment_schema(tag.unit_yml_file)
            .await
    }
}

impl<R, W, M, C, T> UnitEnvironments<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    async fn select_unit(
        &self,
        agent: &Agent,
        uuid: Uuid,
        allowed: &[AgentType],
    ) -> Result<SelectedUnit, ApplicationError> {
        let unit = owned_unit(&self.store, agent, uuid, allowed).await?;
        let (version, manifest) = self.selected.for_unit(&unit).await?;
        Ok(SelectedUnit {
            unit,
            version,
            manifest,
        })
    }

    pub async fn assemble(
        &self,
        unit: &Unit,
        manifest: &Manifest,
        tag_name: &str,
        edits: Map<String, Value>,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        let intervals = self.store.firmware_intervals().await?;
        self.assemble_with_intervals(unit, manifest, tag_name, edits, &intervals)
    }

    pub(super) fn assemble_with_intervals(
        &self,
        unit: &Unit,
        manifest: &Manifest,
        tag_name: &str,
        edits: Map<String, Value>,
        intervals: &FirmwareIntervals,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        let fields = manifest.environment();
        let mut environment = DeviceEnvironment::defaults(manifest);
        if let Some(ciphertext) = unit.cipher_env_dict.as_deref() {
            let saved = self.cipher.decrypt(ciphertext)?;
            environment.0.extend(Self::settings_json(&saved, true)?);
        }
        environment
            .apply_edits(manifest, edits)
            .map_err(Self::invalid_value)?;
        let mut values = environment.0;
        for key in [Variable::SigningKey, Variable::EncryptionKey] {
            let name = key.name();
            if !values.contains_key(name) {
                values.insert(
                    name.into(),
                    Value::from(self.credentials.random_unit_key()?),
                );
            }
        }
        values.extend(self.runtime(unit.uuid, tag_name, intervals)?);
        let values = fields
            .keys()
            .filter_map(|name| values.swap_remove(name).map(|value| (name.clone(), value)))
            .collect();
        Ok(DeviceEnvironment(values))
    }

    pub fn validate(environment: &DeviceEnvironment, manifest: &Manifest) -> Result<(), Fault> {
        let missing = environment.missing(manifest);
        if !missing.is_empty() {
            return Err(Fault::environment_invalid(
                FaultKind::UnitInvalid,
                ErrorCode::GitRepoEnvUnresolved,
                LiteralError::new(LiteralProblem::MissingFields {
                    fields: missing.into_iter().map(str::to_owned).collect(),
                }),
            ));
        }
        Self::validate_values(environment, manifest)
    }

    pub fn encode(
        &self,
        mut environment: DeviceEnvironment,
        manifest: &Manifest,
    ) -> Result<String, ApplicationError> {
        Self::validate(&environment, manifest)?;
        environment.0.shift_remove(Variable::TagVersion.name());
        Ok(self
            .cipher
            .encrypt(&Value::Object(environment.0).to_string())?)
    }

    pub(crate) fn runtime(
        &self,
        uuid: Uuid,
        tag_name: &str,
        intervals: &FirmwareIntervals,
    ) -> Result<Map<String, Value>> {
        Ok([
            (Variable::Domain, Value::from(self.instance.domain.as_str())),
            (Variable::HttpType, Value::from(self.instance.http_type)),
            (
                Variable::MqttHost,
                Value::from(self.instance.mqtt_host.as_str()),
            ),
            (Variable::MqttPort, Value::from(self.instance.mqtt_port)),
            (
                Variable::AuthToken,
                Value::from(self.credentials.unit_token(uuid)?),
            ),
            (
                Variable::MqttKeepalive,
                Value::from(intervals.mqtt_keepalive),
            ),
            (
                Variable::StateSendInterval,
                Value::from(intervals.state_send_interval),
            ),
            (Variable::TagVersion, Value::from(tag_name)),
        ]
        .into_iter()
        .map(|(key, value)| (key.name().into(), value))
        .collect())
    }

    fn validate_values(environment: &DeviceEnvironment, manifest: &Manifest) -> Result<(), Fault> {
        environment.validate(manifest).map_err(Self::invalid_value)
    }

    fn invalid_value(error: LiteralError) -> Fault {
        Fault::environment_invalid(
            FaultKind::UnitInvalid,
            ErrorCode::GitRepoEnvJsonInvalid,
            error,
        )
    }

    fn settings_json(text: &str, encrypted: bool) -> Result<Map<String, Value>, Fault> {
        let value = ManifestLiteral::parse_json(text).map_err(|error| match error {
            JsonLiteralError::Syntax { .. } if encrypted => Fault::json_invalid(
                ErrorCode::CipherEnvJsonInvalid,
                "Data Cipher env is invalid",
            ),
            JsonLiteralError::Syntax { line, column } => Fault::environment_invalid(
                FaultKind::JsonInvalid,
                ErrorCode::GitRepoEnvJsonInvalid,
                LiteralError::new(LiteralProblem::Syntax {
                    line,
                    column,
                    format: "JSON",
                }),
            ),
            JsonLiteralError::InvalidValue => {
                Self::invalid_value(LiteralError::new(LiteralProblem::InvalidValue))
            }
        })?;
        match value {
            Value::Object(fields) => Ok(fields),
            value => Err(Self::invalid_value(LiteralError::new(
                LiteralProblem::Type {
                    actual: ManifestLiteral::kind(&value).map_or("null", |kind| kind.name()),
                    expected: "object",
                },
            ))),
        }
    }
}

impl<R, W, M, C, T> ReadUnitEnvironment<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        self.read(agent, uuid, matches!(agent, Agent::Unit(_)))
            .await
    }

    pub async fn download(&self, agent: &Agent, uuid: Uuid) -> Result<String, ApplicationError> {
        if let Agent::Unit(requester) = agent
            && *requester == uuid
            && let Some(ciphertext) = self.0.store.take_override(uuid).await?
        {
            return Ok(self.0.cipher.decrypt(&ciphertext)?);
        }
        Ok(self.execute_file(agent, uuid).await?.to_string())
    }

    pub async fn execute_file(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        self.read(agent, uuid, true).await
    }

    async fn read(
        &self,
        agent: &Agent,
        uuid: Uuid,
        validate: bool,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        let SelectedUnit {
            unit,
            version,
            manifest,
        } = self
            .0
            .select_unit(agent, uuid, &[AgentType::User, AgentType::Unit])
            .await?;
        let environment = self
            .0
            .assemble(&unit, &manifest, &version.tag_name, Map::new())
            .await?;
        if validate {
            UnitEnvironments::<R, W, M, C, T>::validate(&environment, &manifest)?;
            Ok(environment)
        } else {
            Ok(environment.for_editor(&manifest))
        }
    }
}

impl<R, W, M, C, T> MeasureUnitEnvironment<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<BigUint, ApplicationError> {
        let SelectedUnit {
            unit,
            version,
            manifest,
        } = self
            .0
            .select_unit(agent, uuid, &[AgentType::User, AgentType::Unit])
            .await?;
        let intervals = self.0.store.firmware_intervals().await?;
        let mut runtime = self.0.runtime(unit.uuid, &version.tag_name, &intervals)?;
        let fixed = DeviceEnvironment(
            manifest
                .environment()
                .keys()
                .filter_map(|name| runtime.swap_remove(name).map(|value| (name.clone(), value)))
                .collect(),
        );
        UnitEnvironments::<R, W, M, C, T>::validate_values(&fixed, &manifest)?;
        let mut size = BigUint::from(fixed.to_string().chars().count());
        for (name, field) in manifest.environment() {
            if fixed.0.contains_key(name) {
                continue;
            }
            match EnvironmentSize::value(field) {
                Some(value) => size += value + name.chars().count() + 2_usize,
                None if !field.optional => {
                    return Err(Fault::git_invalid(
                        ErrorCode::GitRepoUnitManifestInvalid,
                        format!("Required environment variable env.{name} has no valid value"),
                    )
                    .into());
                }
                None => {}
            }
        }
        Ok(size)
    }
}

impl<R, W, M, C, T> SaveUnitEnvironment<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        settings: &str,
    ) -> Result<(), ApplicationError> {
        self.save(agent, uuid, EnvironmentEdits::Json(settings))
            .await
    }

    pub async fn execute_text(
        &self,
        agent: &Agent,
        uuid: Uuid,
        text: &[u8],
    ) -> Result<(), ApplicationError> {
        self.save(agent, uuid, EnvironmentEdits::Dotenv(text)).await
    }

    async fn save(
        &self,
        agent: &Agent,
        uuid: Uuid,
        settings: EnvironmentEdits<'_>,
    ) -> Result<(), ApplicationError> {
        loop {
            let SelectedUnit {
                unit,
                version,
                manifest,
            } = self.0.select_unit(agent, uuid, &[AgentType::User]).await?;
            let edits = match settings {
                EnvironmentEdits::Json(text) => {
                    UnitEnvironments::<R, W, M, C, T>::settings_json(text, false)?
                }
                EnvironmentEdits::Dotenv(text) => DeviceEnvironment::editor_edits(&manifest, text)
                    .map_err(UnitEnvironments::<R, W, M, C, T>::invalid_value)?,
            };
            let environment = self
                .0
                .assemble(&unit, &manifest, &version.tag_name, edits)
                .await?;
            let ciphertext = self.0.encode(environment, &manifest)?;
            if self
                .0
                .store
                .save_environment(&unit, ciphertext, Utc::now().naive_utc())
                .await?
            {
                return Ok(());
            }
        }
    }
}

impl<R: EnvironmentStore> ResetUnitEnvironment<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        owned_unit(&self.0, agent, uuid, &[AgentType::User]).await?;
        if !self
            .0
            .reset_environment(uuid, Utc::now().naive_utc())
            .await?
        {
            return Err(unit_not_found().into());
        }
        Ok(())
    }
}

pub struct SaveEnvironmentOverride<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct ClearEnvironmentOverride<R>(pub R);

impl<
    R: EnvironmentStore,
    W: RepositoryTags,
    M: TaggedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
> SaveEnvironmentOverride<R, W, M, C, T>
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        bytes: Vec<u8>,
    ) -> Result<(), ApplicationError> {
        let selected = self.0.select_unit(agent, uuid, &[AgentType::User]).await?;
        let invalid = || {
            Fault::unit_invalid(
                ErrorCode::UnitEnvOverrideInvalid,
                "Expected a complete target .env file matching the selected Git tag and Unit manifest",
            )
        };
        let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
        if text.chars().count() > self.0.store.override_limit().await?.max(0) as usize {
            return Err(Fault::unit_invalid(
                ErrorCode::CipherContentTooLong,
                "Target .env exceeds the instance limit",
            )
            .into());
        }
        let env = DeviceEnvironment::from_file(text).ok_or_else(invalid)?;
        if env
            .0
            .get(Variable::TagVersion.name())
            .and_then(Value::as_str)
            != Some(selected.version.tag_name.as_str())
            || env
                .0
                .keys()
                .any(|key| !selected.manifest.environment().contains_key(key))
            || UnitEnvironments::<R, W, M, C, T>::validate(&env, &selected.manifest).is_err()
        {
            return Err(invalid().into());
        }
        let encrypted = self.0.cipher.encrypt(text)?;
        self.0
            .store
            .put_override(uuid, selected.unit.creator_uuid, Some(encrypted))
            .await?;
        Ok(())
    }
}

impl<R: EnvironmentStore> ClearEnvironmentOverride<R> {
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<(), ApplicationError> {
        let unit = owned_unit(&self.0, agent, uuid, &[AgentType::User]).await?;
        self.0.put_override(uuid, unit.creator_uuid, None).await?;
        Ok(())
    }
}
