use std::{future::Future, sync::Arc};

use anyhow::Result;
use chrono::{NaiveDateTime, Utc};
use num_bigint::BigUint;
use serde_json::{Map, Value};
use uuid::Uuid;

use super::unit::{UnitCatalog, UnitOwners, UnitStateCipher, owned_unit, unit_not_found};
use super::unit_management::ReadSelectedManifest;
use crate::entities::devices::{
    environment::{DeviceEnvironment, EnvironmentSize, RuntimeVariable as Variable},
    firmware::FirmwareVersion,
    literal::{JsonLiteralError, ManifestLiteral},
    manifest::Manifest,
    unit::Unit,
};
use crate::entities::identity::{Agent, AgentType};
use crate::entities::repositories::Repository;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::mutation::{CommittedManifestReader, RepositoryFiles};
use crate::use_cases::repositories::{
    RepositoryCatalog, RepositoryWorktrees, repository_not_found,
};

#[derive(Clone)]
pub struct FirmwareEnvironment {
    pub domain: String,
    pub http_type: &'static str,
    pub app_prefix: String,
    pub api_prefix: String,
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

pub struct UnitSources {
    pub unit: Unit,
    pub repository: Repository,
    pub version: FirmwareVersion,
    pub manifest: Manifest,
}

pub struct ReadUnitEnvironment<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct MeasureUnitEnvironment<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct SaveUnitEnvironment<R, W, M, C, T>(pub Arc<UnitEnvironments<R, W, M, C, T>>);
pub struct ResetUnitEnvironment<R>(pub R);

impl<R, W, M, C, T> UnitEnvironments<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn owned_sources(
        &self,
        agent: &Agent,
        uuid: Uuid,
        allowed: &[AgentType],
    ) -> Result<UnitSources, ApplicationError> {
        let unit = owned_unit(&self.store, agent, uuid, allowed).await?;
        let repository = self
            .store
            .find(unit.repo_uuid)
            .await?
            .ok_or_else(repository_not_found)?
            .repository;
        let (version, manifest) = self.selected.execute(&repository, &unit.revision()).await?;
        Ok(UnitSources {
            unit,
            repository,
            version,
            manifest,
        })
    }

    pub async fn assemble(
        &self,
        unit: &Unit,
        manifest: &Manifest,
        commit: &str,
        edits: Map<String, Value>,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        let fields = manifest.environment();
        let mut values: Map<_, _> = fields
            .iter()
            .filter_map(|(name, field)| {
                field
                    .default
                    .as_ref()
                    .map(|value| (name.clone(), value.clone()))
            })
            .collect();
        if let Some(ciphertext) = unit
            .cipher_env_dict
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            let saved = self.cipher.decrypt(ciphertext)?;
            values.extend(Self::settings_json(&saved, true)?);
        }
        values.extend(edits);
        for key in [Variable::SigningKey, Variable::EncryptionKey] {
            let name = key.name();
            if !values.contains_key(name) {
                values.insert(
                    name.into(),
                    Value::from(self.credentials.random_unit_key()?),
                );
            }
        }
        values.extend(self.runtime(unit.uuid, commit).await?);
        let values = fields
            .keys()
            .filter_map(|name| values.swap_remove(name).map(|value| (name.clone(), value)))
            .collect();
        Ok(DeviceEnvironment(values))
    }

    pub fn validate(environment: &DeviceEnvironment, manifest: &Manifest) -> Result<(), Fault> {
        let missing = environment.missing(manifest);
        if !missing.is_empty() {
            return Err(Fault::unit_invalid(
                ErrorCode::GitRepoEnvUnresolved,
                format!("Required Unit settings are missing: {}", missing.join(", ")),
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
        environment.0.shift_remove(Variable::CommitVersion.name());
        Ok(self
            .cipher
            .encrypt(&Value::Object(environment.0).to_string())?)
    }

    async fn runtime(&self, uuid: Uuid, commit: &str) -> Result<Map<String, Value>> {
        let intervals = self.store.firmware_intervals().await?;
        Ok([
            (Variable::Domain, Value::from(self.instance.domain.as_str())),
            (Variable::HttpType, Value::from(self.instance.http_type)),
            (
                Variable::AppPrefix,
                Value::from(self.instance.app_prefix.as_str()),
            ),
            (
                Variable::ApiPrefix,
                Value::from(self.instance.api_prefix.as_str()),
            ),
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
            (Variable::CommitVersion, Value::from(commit)),
        ]
        .into_iter()
        .map(|(key, value)| (key.name().into(), value))
        .collect())
    }

    fn validate_values(environment: &DeviceEnvironment, manifest: &Manifest) -> Result<(), Fault> {
        environment.validate(manifest).map_err(|error| {
            Fault::unit_invalid(ErrorCode::GitRepoEnvJsonInvalid, error.to_string())
        })
    }

    fn settings_json(text: &str, encrypted: bool) -> Result<Map<String, Value>, Fault> {
        let value = ManifestLiteral::parse_json(text).map_err(|error| match error {
            JsonLiteralError::Syntax if encrypted => Fault::json_invalid(
                ErrorCode::CipherEnvJsonInvalid,
                "Data Cipher env is invalid",
            ),
            JsonLiteralError::Syntax => Fault::json_invalid(
                ErrorCode::GitRepoEnvJsonInvalid,
                "Data Unit settings is invalid",
            ),
            JsonLiteralError::InvalidValue => Fault::unit_invalid(
                ErrorCode::GitRepoEnvJsonInvalid,
                "Unit settings must contain finite UTF-8 JSON values",
            ),
        })?;
        match value {
            Value::Object(fields) => Ok(fields),
            _ => Err(Fault::unit_invalid(
                ErrorCode::GitRepoEnvJsonInvalid,
                "Unit settings must be a JSON object",
            )),
        }
    }
}

impl<R, W, M, C, T> ReadUnitEnvironment<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
    ) -> Result<DeviceEnvironment, ApplicationError> {
        let UnitSources {
            unit,
            version,
            manifest,
            ..
        } = self
            .0
            .owned_sources(agent, uuid, &[AgentType::User, AgentType::Unit])
            .await?;
        let environment = self
            .0
            .assemble(&unit, &manifest, &version.commit, Map::new())
            .await?;
        if matches!(agent, Agent::Unit(_)) {
            UnitEnvironments::<R, W, M, C, T>::validate(&environment, &manifest)?;
        }
        Ok(environment)
    }
}

impl<R, W, M, C, T> MeasureUnitEnvironment<R, W, M, C, T>
where
    R: EnvironmentStore,
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn execute(&self, agent: &Agent, uuid: Uuid) -> Result<BigUint, ApplicationError> {
        let UnitSources {
            unit,
            version,
            manifest,
            ..
        } = self
            .0
            .owned_sources(agent, uuid, &[AgentType::User, AgentType::Unit])
            .await?;
        let mut runtime = self.0.runtime(unit.uuid, &version.commit).await?;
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
    W: RepositoryFiles + RepositoryWorktrees,
    M: CommittedManifestReader,
    C: UnitStateCipher,
    T: FirmwareCredentials,
{
    pub async fn execute(
        &self,
        agent: &Agent,
        uuid: Uuid,
        settings: &str,
    ) -> Result<(), ApplicationError> {
        loop {
            let UnitSources {
                unit,
                version,
                manifest,
                ..
            } = self
                .0
                .owned_sources(agent, uuid, &[AgentType::User])
                .await?;
            let edits = UnitEnvironments::<R, W, M, C, T>::settings_json(settings, false)?;
            let environment = self
                .0
                .assemble(&unit, &manifest, &version.commit, edits)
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
