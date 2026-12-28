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
    operations::OperationKind,
    repositories::{FirmwareAsset, RepositoryAddress, RepositoryReleaseSummary},
    shared::{error_code::ErrorCode, name::NamePolicy},
};
use anyhow::Result;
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

pub trait MigrationStore: OperationJournal {
    fn snapshot_account(
        &self,
        creator: Uuid,
    ) -> impl Future<Output = Result<ExportSnapshot, ApplicationError>> + Send;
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

impl<R: OperationJournal> StartTransfer<R> {
    pub async fn execute(
        &self,
        slot: &MigrationSlot,
        operation: OperationKind,
    ) -> Result<Uuid, ApplicationError> {
        self.0
            .start_operation(slot.creator, operation, Utc::now().naive_utc())
            .await
            .map_err(|_| {
                Fault::invalid(
                    ErrorCode::AccountArchiveUnavailable,
                    "Could not start the account transfer. Try again",
                )
                .into()
            })
    }
}

pub struct FinishTransfer<R>(pub R);
impl<R: OperationJournal> FinishTransfer<R> {
    pub async fn execute(&self, task: Uuid, outcome: Result<String, String>) -> Result<()> {
        self.0
            .finish_operation(task, outcome, Utc::now().naive_utc())
            .await
    }
}

pub trait Export: Send + Sync {
    fn execute(
        &self,
        slot: &MigrationSlot,
    ) -> impl Future<Output = Result<EncryptedArchive, ApplicationError>> + Send;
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
    async fn execute(&self, slot: &MigrationSlot) -> Result<EncryptedArchive, ApplicationError> {
        let ExportSnapshot {
            mut archive,
            encrypted_credentials,
        } = self
            .store
            .snapshot_account(slot.creator)
            .await
            .map_err(|error| {
                transfer_failure(error, "Could not read the account data for export")
            })?;
        for repo in &mut archive.repositories {
            if !repo.public {
                let issue = |reason| invalid_at(&repository_name(repo), reason);
                let credentials = self
                    .vault
                    .open(encrypted_credentials.get(&repo.uuid).map(String::as_str))
                    .map_err(|_| {
                        issue("Cannot open saved Git credentials. Update them before exporting")
                    })?
                    .for_user(slot.creator)
                    .ok_or_else(|| issue("Private repository credentials are missing"))?;
                repo.credentials = Some(credentials.credentials);
            }
        }
        for unit in &mut archive.units {
            let issue = |reason| unit_issue(&unit.name, unit.uuid, reason);
            if let Some(cipher) = unit.environment.take() {
                let clear = self
                    .cipher
                    .decrypt(&cipher)
                    .map_err(|_| issue("Could not decrypt the saved environment"))?;
                let mut env: Map<String, Value> = serde_json::from_str(&clear)
                    .map_err(|_| issue("Invalid stored environment"))?;
                clear_runtime(&mut env);
                unit.environment = Some(Value::Object(env).to_string());
            }
            unit.storage = unit
                .storage
                .as_deref()
                .map(|text| self.cipher.decrypt(text))
                .transpose()
                .map_err(|_| issue("Could not decrypt the saved storage"))?;
        }
        archive.detach_external_sources();
        self.archive.pack(archive).await.map_err(|error| {
            transfer_failure(error, "Could not create the encrypted archive").into()
        })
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
    if file.is_empty() {
        return Err(invalid("Select a non-empty account archive"));
    }
    if !AccountArchive::valid_key(key) {
        return Err(invalid(
            "Enter the 64 hexadecimal characters from the export notification",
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

pub(crate) fn transfer_failure(error: ApplicationError, fallback: &'static str) -> Fault {
    match error {
        ApplicationError::Fault(fault)
            if matches!(
                fault.code,
                ErrorCode::AccountArchiveInvalid
                    | ErrorCode::AccountArchiveTooLarge
                    | ErrorCode::AccountArchiveUnavailable
            ) =>
        {
            fault
        }
        _ => Fault::invalid(ErrorCode::AccountArchiveUnavailable, fallback),
    }
}

fn invalid_at(location: &str, reason: &str) -> Fault {
    Fault::invalid(
        ErrorCode::AccountArchiveInvalid,
        format!("{location} — {reason}"),
    )
}

pub(crate) fn unit_issue(name: &str, id: Uuid, reason: &str) -> Fault {
    let label = if NamePolicy::allows(name) {
        name.to_owned()
    } else {
        id.to_string()
    };
    invalid_at(&format!("Unit {label}"), reason)
}

pub(crate) fn dashboard_issue(name: &str, id: Uuid, reason: &str) -> Fault {
    let label = if Dashboard::permitted_name(name)
        && !name.contains(['|', '@', '?', '\\'])
        && !name.contains("://")
        && !AccountArchive::valid_key(name)
    {
        name.to_owned()
    } else {
        id.to_string()
    };
    invalid_at(&format!("Dashboard {label}"), reason)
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
            && !AccountArchive::valid_key(value)
            && !value.contains(char::is_control)
            && !value.contains(['|', '?', '#', '@', ':'])
        {
            location.push_str(&format!(", {field} {value}"));
        }
    }
    format!("{location} — {reason}")
}
