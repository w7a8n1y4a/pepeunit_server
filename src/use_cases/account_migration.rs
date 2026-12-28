mod restore;

use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};

use super::{
    devices::unit::UnitStateCipher,
    errors::{ApplicationError, Fault},
    identity::authorization::Authorization,
    notifications::NotificationRuntime,
    operations::OperationJournal,
    repositories::{
        RepositoryCredentialVault,
        mutation::{RepositorySnapshot, SyncedTag},
    },
};
use crate::entities::{
    account_migration::{AccountArchive, ArchiveLink, ArchiveRepo, ArchiveUnit},
    dashboards::Dashboard,
    devices::{
        environment::RuntimeVariable,
        manifest::{Manifest, ManifestSearch},
    },
    identity::{Agent, UserRole, icons::IconContent},
    instances::http_limits::HttpLimits,
    operations::{OperationKind, OperationStatus},
    repositories::{FirmwareAsset, RepositoryAddress, RepositoryReleaseSummary},
    shared::error_code::ErrorCode,
};
use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::{Map, Value};
use uuid::Uuid;

#[derive(Default)]
pub struct ReserveMigration(Arc<Mutex<HashSet<Uuid>>>);

pub struct MigrationSlot {
    active: Arc<Mutex<HashSet<Uuid>>>,
    pub creator: Uuid,
}

impl ReserveMigration {
    const CAPACITY: usize = 10;
    pub fn execute(&self, agent: &Agent) -> Result<MigrationSlot, Fault> {
        let creator = Authorization(agent).user(UserRole::User)?.uuid;
        let mut active = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if active.contains(&creator) {
            return Err(Fault::operation_task_invalid(
                ErrorCode::AccountMigrationAlreadyRunning,
                "An export or import is already in progress for this account",
            ));
        }
        if active.len() >= Self::CAPACITY {
            return Err(Fault::operation_task_invalid(
                ErrorCode::InstanceMigrationLimitExceeded,
                "The instance is processing ten account transfers",
            ));
        }
        active.insert(creator);
        Ok(MigrationSlot {
            active: self.0.clone(),
            creator,
        })
    }
}

impl Drop for MigrationSlot {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.creator);
    }
}

pub const TRANSFER_TIMEOUT: Duration = Duration::from_secs(HttpLimits::JOB_TIMEOUT_SECONDS);

pub struct EncryptedArchive {
    pub file: Vec<u8>,
    pub key: String,
}

pub trait ArchiveCodec: Send + Sync {
    fn pack(
        &self,
        data: AccountArchive,
    ) -> impl Future<Output = Result<EncryptedArchive, ApplicationError>> + Send;
    fn unpack(
        &self,
        file: Vec<u8>,
        key: String,
    ) -> impl Future<Output = Result<AccountArchive, ApplicationError>> + Send;
}

pub trait ArchiveGit: Send + Sync {
    fn read_repo(
        &self,
        repo: &ArchiveRepo,
    ) -> impl Future<Output = Result<RepositorySnapshot, ApplicationError>> + Send;
    fn check_asset(
        &self,
        repo: &ArchiveRepo,
        asset: &FirmwareAsset,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}

pub struct ExportSnapshot {
    pub archive: AccountArchive,
    pub encrypted_credentials: HashMap<Uuid, String>,
}

pub struct RestoreRepo {
    pub data: ArchiveRepo,
    pub previous: Option<ExistingRepo>,
    pub encrypted_credentials: Option<String>,
    pub tags: Vec<RestoreTag>,
    pub icon: IconContent,
    pub branches: Vec<String>,
    pub search: Option<ManifestSearch>,
    pub latest_release: Option<RepositoryReleaseSummary>,
}
pub struct RestoreTag {
    pub uuid: Uuid,
    pub tag: SyncedTag,
    pub branches: Arc<[String]>,
    pub manifest: Arc<Vec<u8>>,
}
pub struct ExistingRepo {
    pub uuid: Uuid,
    pub encrypted_credentials: Option<String>,
    pub public: bool,
    pub platform: String,
    pub blocked: bool,
}
pub struct RestoreUnit {
    pub data: ArchiveUnit,
    pub icon: IconContent,
}
pub struct RestorePlan {
    pub profile: crate::entities::account_migration::Profile,
    pub icon: IconContent,
    pub repositories: Vec<RestoreRepo>,
    pub units: Vec<RestoreUnit>,
    pub links: Vec<ArchiveLink>,
    pub dashboards: Vec<Dashboard>,
    pub identifiers: HashMap<Uuid, Uuid>,
}
pub struct RestoreLimits {
    pub state: usize,
    pub secret: usize,
    pub sources: usize,
}

pub trait MigrationStore: OperationJournal + NotificationRuntime {
    fn snapshot_account(
        &self,
        creator: Uuid,
    ) -> impl Future<Output = Result<ExportSnapshot, ApplicationError>> + Send;
    fn save_export_key(&self, creator: Uuid, key: &str) -> impl Future<Output = Result<()>> + Send;
    fn restore_limits(&self) -> impl Future<Output = Result<RestoreLimits>> + Send;
    fn existing_repo(&self, url: &str)
    -> impl Future<Output = Result<Option<ExistingRepo>>> + Send;
    fn restore_account(
        &self,
        creator: Uuid,
        task: Uuid,
        plan: RestorePlan,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}

pub trait RestoreEnvironment: Send + Sync {
    fn restore(
        &self,
        unit: &mut ArchiveUnit,
        definition: &Manifest,
        tag: &str,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}

pub struct StartTransfer<R>(pub R);

impl<R: MigrationStore> StartTransfer<R> {
    pub async fn execute(
        &self,
        slot: &MigrationSlot,
        operation: OperationKind,
    ) -> Result<Uuid, ApplicationError> {
        if matches!(operation, OperationKind::ExportAccount)
            && !self.0.notifications_enabled().await?
        {
            return Err(Fault::feature_disabled().into());
        }
        Ok(self
            .0
            .start_operation(slot.creator, operation, Utc::now().naive_utc())
            .await?)
    }
}

pub struct FinishTransfer<R>(pub R);
impl<R: OperationJournal> FinishTransfer<R> {
    pub async fn execute(&self, task: Uuid, failure: Option<&str>) -> Result<()> {
        let status = if failure.is_some() {
            OperationStatus::Error
        } else {
            OperationStatus::Success
        };
        self.0
            .finish_operation(
                task,
                status,
                failure.map(str::to_owned),
                Utc::now().naive_utc(),
            )
            .await
    }
}

pub trait Export: Send + Sync {
    fn execute(
        &self,
        slot: &MigrationSlot,
    ) -> impl Future<Output = Result<Vec<u8>, ApplicationError>> + Send;
}

pub struct ExportAccount<R, A, C, V> {
    pub store: R,
    pub archive: A,
    pub cipher: C,
    pub vault: V,
}

fn clear_runtime(settings: &mut Map<String, Value>) {
    use RuntimeVariable::*;
    for field in [
        Domain,
        HttpType,
        MqttHost,
        MqttPort,
        AuthToken,
        MqttKeepalive,
        StateSendInterval,
        TagVersion,
    ] {
        settings.shift_remove(field.name());
    }
}

impl<R: MigrationStore, A: ArchiveCodec, C: UnitStateCipher, V: RepositoryCredentialVault> Export
    for ExportAccount<R, A, C, V>
{
    async fn execute(&self, slot: &MigrationSlot) -> Result<Vec<u8>, ApplicationError> {
        let ExportSnapshot {
            mut archive,
            encrypted_credentials,
        } = self.store.snapshot_account(slot.creator).await?;
        for repo in &mut archive.repositories {
            if !repo.public {
                let credentials = self
                    .vault
                    .open(encrypted_credentials.get(&repo.uuid).map(String::as_str))?
                    .for_user(slot.creator)
                    .ok_or_else(|| invalid("Private repository credentials are missing"))?;
                repo.credentials = Some(credentials.credentials);
            }
        }
        for unit in &mut archive.units {
            if let Some(cipher) = unit.environment.take() {
                let mut env: Map<String, Value> =
                    serde_json::from_str(&self.cipher.decrypt(&cipher)?)
                        .context("Invalid stored environment")?;
                clear_runtime(&mut env);
                unit.environment = Some(Value::Object(env).to_string());
            }
            unit.storage = unit
                .storage
                .as_deref()
                .map(|text| self.cipher.decrypt(text))
                .transpose()?;
        }
        archive.detach_external_sources();
        let EncryptedArchive { file, key } = self.archive.pack(archive).await?;
        self.store
            .save_export_key(slot.creator, &key)
            .await
            .map_err(|_| {
                Fault::invalid(
                    ErrorCode::AccountArchiveUnavailable,
                    "Unable to store a private export notification",
                )
            })?;
        Ok(file)
    }
}

pub struct ImportAccount<R, A, V, G, M, E, I, D, N> {
    pub store: R,
    pub archive: A,
    pub vault: V,
    pub git: G,
    pub manifests: M,
    pub environments: E,
    pub images: I,
    pub definitions: D,
    pub notifier: N,
}
pub trait Import: Send + Sync {
    fn execute(
        &self,
        slot: &MigrationSlot,
        task: Uuid,
        file: Vec<u8>,
        key: String,
    ) -> impl Future<Output = Result<(), ApplicationError>> + Send;
}

pub fn validate_upload(file: &[u8], key: &str) -> Result<(), Fault> {
    if file.len() > AccountArchive::MAX_BYTES {
        return Err(too_large());
    }
    if file.is_empty() || key.len() != 64 || !key.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid(
            "Supply an encrypted account file and its 64-digit hexadecimal key",
        ));
    }
    Ok(())
}

pub fn too_large() -> Fault {
    Fault::invalid(
        ErrorCode::AccountArchiveTooLarge,
        "Account archive exceeds 10 MiB",
    )
}
pub fn invalid(message: &'static str) -> Fault {
    Fault::invalid(ErrorCode::AccountArchiveInvalid, message)
}

pub(crate) fn repository_name(repo: &ArchiveRepo) -> String {
    if RepositoryAddress::is_valid(&repo.url)
        && repo.url.len() <= 256
        && !repo.url.contains(['|', '\\'])
        && !repo.url.contains(char::is_control)
    {
        repo.url.clone()
    } else {
        format!("Repository {}", repo.uuid)
    }
}

pub(crate) fn repository_issue(
    name: &str,
    tag: Option<&str>,
    asset: Option<&str>,
    reason: &'static str,
) -> String {
    let mut location = name.to_owned();
    for (field, value) in [("tag", tag), ("asset", asset)] {
        if let Some(value) = value
            && !value.is_empty()
            && value.len() <= 128
            && !value.contains(char::is_control)
            && !value.contains(['|', '?', '#', '@', ':'])
        {
            location.push_str(&format!(", {field} {value}"));
        }
    }
    format!("{location} — {reason}")
}
