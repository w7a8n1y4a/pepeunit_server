use std::future::Future;

use anyhow::Result;
use indexmap::IndexMap;
use serde::Serialize;
use serde_json::{Map, Value};

use crate::entities::{
    devices::{
        manifest::{ManifestDocs, ManifestPath, ManifestSearch, ManifestVersion},
        topics::Direction,
    },
    identity::{Agent, UserRole},
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    errors::{ApplicationError, Fault},
    identity::authorization::Authorization,
};

#[derive(Clone, Debug, Serialize)]
pub struct ManifestIssue {
    pub path: Vec<ManifestPath>,
    pub message: String,
    pub error_code: u32,
}

impl ManifestIssue {
    pub fn new(path: Vec<ManifestPath>, message: impl Into<String>, code: ErrorCode) -> Self {
        Self {
            path,
            message: message.into(),
            error_code: code.number(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{summary}")]
pub struct InvalidManifest {
    pub summary: String,
    pub issues: Vec<ManifestIssue>,
}

impl InvalidManifest {
    pub fn fault(self) -> Fault {
        Fault::git_invalid(ErrorCode::GitRepoUnitManifestInvalid, self.summary)
    }
}

pub struct ManifestDocumentation {
    pub version: ManifestVersion,
    pub search: ManifestSearch,
    pub docs: ManifestDocs,
    pub env: Map<String, Value>,
    pub input: Map<String, Value>,
    pub output: Map<String, Value>,
}

pub trait ManifestDocuments: Send + Sync {
    fn validate_manifest(
        &self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Vec<ManifestIssue>>> + Send;

    fn read_documentation(
        &self,
        bytes: Vec<u8>,
    ) -> impl Future<Output = Result<Result<ManifestDocumentation, InvalidManifest>>> + Send;
}

pub struct TopicSchema {
    pub yaml: String,
    pub value_type_yaml: String,
    pub value_type: Value,
    pub example_payloads: IndexMap<String, String>,
}

pub trait TopicSchemaDocuments: Send + Sync {
    fn read_topic_schema(
        &self,
        bytes: Vec<u8>,
        direction: Direction,
        name: String,
    ) -> impl Future<Output = Result<Option<TopicSchema>, ApplicationError>> + Send;
}

pub struct ManifestFile;
pub struct PreviewManifest<D>(pub D);
pub struct ReadManifestDocumentation<D>(pub D);

impl ManifestFile {
    pub const NAME: &str = "unit.yml";
    pub const MAX_BYTES: usize = 1024 * 1024;

    pub fn validate_size(size: usize) -> Result<(), Fault> {
        if size > Self::MAX_BYTES {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoUnitManifestTooLarge,
                format!("Unit manifest exceeds {} bytes", Self::MAX_BYTES),
            ));
        }
        Ok(())
    }
}

impl<D: ManifestDocuments> PreviewManifest<D> {
    pub async fn execute(&self, bytes: Vec<u8>) -> Result<Vec<ManifestIssue>> {
        if let Err(fault) = ManifestFile::validate_size(bytes.len()) {
            return Ok(vec![ManifestIssue::new(
                Vec::new(),
                fault.message,
                fault.code,
            )]);
        }
        self.0.validate_manifest(bytes).await
    }
}

impl<D: ManifestDocuments> ReadManifestDocumentation<D> {
    pub async fn execute(
        &self,
        agent: &Agent,
        bytes: Vec<u8>,
    ) -> Result<ManifestDocumentation, ApplicationError> {
        Authorization(agent).user(UserRole::User)?;
        ManifestFile::validate_size(bytes.len())?;
        Ok(self
            .0
            .read_documentation(bytes)
            .await?
            .map_err(InvalidManifest::fault)?)
    }
}
