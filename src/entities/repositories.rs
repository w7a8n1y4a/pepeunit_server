use chrono::NaiveDateTime;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::entities::devices::manifest::ManifestSearch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RepositoryId(pub Uuid);

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum GitPlatform {
    Gitlab,
    Github,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum RepoStatus {
    Updated,
    Processing,
    Error,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, strum::AsRefStr)]
pub enum CredentialStatus {
    Valid,
    NotVerified,
    Error,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct GitCredentials {
    pub username: String,
    pub pat_token: String,
}

#[derive(Deserialize, Serialize)]
pub struct RepositoryCredential {
    pub credentials: GitCredentials,
    pub status: CredentialStatus,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(transparent)]
pub struct RepositoryCredentials(IndexMap<String, RepositoryCredential>);

impl RepositoryCredentials {
    pub fn for_user(mut self, uuid: Uuid) -> Option<RepositoryCredential> {
        self.0.shift_remove(&uuid.to_string())
    }

    pub fn first_valid(&self) -> Option<&GitCredentials> {
        self.0
            .values()
            .find(|entry| matches!(entry.status, CredentialStatus::Valid))
            .map(|entry| &entry.credentials)
    }

    pub fn get(&self, uuid: Uuid) -> Option<&RepositoryCredential> {
        self.0.get(&uuid.to_string())
    }

    pub fn set(&mut self, uuid: Uuid, credential: RepositoryCredential) {
        self.0.insert(uuid.to_string(), credential);
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl GitPlatform {
    pub const ALL: [Self; 2] = [Self::Gitlab, Self::Github];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Gitlab => "Gitlab",
            Self::Github => "Github",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|platform| platform.as_wire() == value)
    }
}

impl RepoStatus {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Updated => "Updated",
            Self::Processing => "Processing",
            Self::Error => "Error",
        }
    }
}

pub struct Repository {
    pub uuid: Uuid,
    pub icon_uuid: Uuid,
    pub platform: GitPlatform,
    pub repository_url: String,
    pub is_public_repository: bool,
    pub cipher_credentials_private_repository: Option<String>,
    pub local_repository_size: i32,
    pub is_have_front_unit_yml: bool,
    pub front_unit_yml_search: Option<ManifestSearch>,
    pub sync_status: Option<RepoStatus>,
    pub sync_error: Option<String>,
    pub sync_last_datetime: Option<NaiveDateTime>,
    pub create_datetime: NaiveDateTime,
    pub last_update_datetime: NaiveDateTime,
    pub creator_uuid: Option<Uuid>,
}
#[derive(Serialize)]
pub struct FirmwarePlatform {
    pub name: String,
    pub link: String,
}

pub type FirmwareReleases = IndexMap<String, Vec<FirmwarePlatform>>;
