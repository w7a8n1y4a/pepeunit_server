use chrono::{DateTime, NaiveDateTime, Utc};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use url::Url;
use uuid::Uuid;

use crate::entities::devices::manifest::ManifestSearch;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RepositoryId(pub Uuid);

pub struct RepositoryAddress;

impl RepositoryAddress {
    pub fn is_valid(input: &str) -> bool {
        (input.starts_with("https://") || input.starts_with("http://"))
            && input.ends_with(".git")
            && Self::parse(input).is_some_and(|url| !Self::has_private_parts(&url))
    }

    pub fn published(input: String) -> Option<String> {
        let mut url = Self::parse(&input)?;
        if !Self::has_private_parts(&url) {
            return Some(input);
        }
        url.set_username("").ok()?;
        url.set_password(None).ok()?;
        url.set_query(None);
        url.set_fragment(None);
        Some(url.into())
    }

    fn parse(input: &str) -> Option<Url> {
        let url = Url::parse(input).ok()?;
        (matches!(url.scheme(), "http" | "https")
            && url.host().is_some()
            && url.path().ends_with(".git"))
        .then_some(url)
    }

    fn has_private_parts(url: &Url) -> bool {
        !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
    }
}

#[cfg(test)]
mod address_tests {
    use super::RepositoryAddress;

    #[test]
    fn accepts_clean_urls_and_publishes_no_url_credentials() {
        let normal = "https://code.example/team/repo.git";
        assert!(RepositoryAddress::is_valid(normal));
        assert!(!RepositoryAddress::is_valid(
            "https://person:example@code.example/team/repo.git"
        ));
        assert!(!RepositoryAddress::is_valid(
            "https://code.example/team/repo.git?ref=dev.git"
        ));
        assert_eq!(
            RepositoryAddress::published(
                "https://person:example@code.example/team/repo.git?ref=dev#read".into()
            )
            .as_deref(),
            Some(normal)
        );
    }
}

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
    pub is_creation_blocked: bool,
    pub cipher_credentials_private_repository: Option<String>,
    pub branches: Vec<String>,
    pub is_have_front_unit_yml: bool,
    pub front_unit_yml_search: Option<ManifestSearch>,
    pub latest_release: Option<RepositoryReleaseSummary>,
    pub sync_status: Option<RepoStatus>,
    pub sync_error: Option<String>,
    pub sync_last_datetime: Option<NaiveDateTime>,
    pub create_datetime: NaiveDateTime,
    pub last_update_datetime: NaiveDateTime,
    pub creator_uuid: Option<Uuid>,
}
#[derive(Clone, Deserialize, Serialize)]
pub struct FirmwareAsset {
    pub name: String,
    pub url: String,
}

pub struct RepositoryTag {
    pub uuid: Uuid,
    pub tag_name: String,
    pub available_branches: Vec<String>,
    pub unit_yml_file: Vec<u8>,
    pub release_publish_datetime: Option<DateTime<Utc>>,
    pub assets: Vec<FirmwareAsset>,
    pub revision: String,
}

#[derive(Deserialize, Serialize)]
pub struct RepositoryReleaseSummary {
    pub tag_name: String,
    pub asset_count: usize,
}

#[derive(Deserialize, Serialize)]
pub struct TagSummary {
    pub uuid: Uuid,
    pub tag_name: String,
    pub release_publish_datetime: Option<DateTime<Utc>>,
    pub available_branches: Vec<String>,
    pub has_release: bool,
    pub asset_count: usize,
}
