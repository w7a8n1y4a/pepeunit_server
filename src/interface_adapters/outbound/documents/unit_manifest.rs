mod presentation;
mod structure;

use std::sync::Arc;

use anyhow::{Context, Result};
use indexmap::IndexMap;
use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value};
use serde_path_to_error::Segment;

use crate::entities::devices::manifest::{
    Manifest, ManifestContract, ManifestKey as Key, ManifestPath, ManifestRuleError,
    ManifestVersion, UnitDefinition,
};
use crate::entities::devices::topics::Direction;
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::environment::EnvironmentSchemaDocuments;
use crate::use_cases::devices::manifest::{
    InvalidManifest, ManifestDocumentation, ManifestDocuments, ManifestIssue, TopicSchema,
    TopicSchemaDocuments,
};
use crate::use_cases::errors::ApplicationError;
use crate::use_cases::repositories::mutation::TaggedManifestReader;

use self::presentation::DocumentationFields;
use self::structure::StructureErrors;
use super::cache::DocumentCache;
use super::yaml::YamlDocument;

pub struct UnitManifestRepository {
    yaml: YamlDocument,
    version_format: Regex,
    v1: ManifestContract,
    v1_declarations: DocumentationFields,
    preview: DocumentCache<Vec<ManifestIssue>>,
}

struct ParsedManifest {
    version: ManifestVersion,
    source: Map<String, Value>,
    manifest: Manifest,
}

enum ManifestOrigin {
    Upload,
    RepositoryTag,
}

impl UnitManifestRepository {
    const VERSION_PATTERN: &str = r"^v[0-9]+(?:\.[0-9]+)?$";
    const V1_DICTIONARY: &[u8] = include_bytes!("unit_manifest/v1/dictionary.yml");
    const LEGACY_EXECUTION_TYPE: &str = "execution_type";

    pub fn new() -> Result<Self> {
        let yaml = YamlDocument::new()?;
        let document = yaml
            .read(Self::V1_DICTIONARY)
            .context("Read the v1 manifest dictionary")?;
        let dictionary =
            Deserialize::deserialize(&document).context("Decode the v1 manifest dictionary")?;
        Ok(Self {
            yaml,
            version_format: Regex::new(Self::VERSION_PATTERN)?,
            v1: ManifestContract::new(ManifestVersion::V1, dictionary)?,
            v1_declarations: DocumentationFields::from_document(document)?,
            preview: DocumentCache::new(),
        })
    }

    pub fn reserved_inputs(&self) -> impl Iterator<Item = &str> {
        self.v1.reserved_inputs()
    }

    pub fn read(&self, content: &[u8]) -> Result<Manifest> {
        Ok(self
            .read_validated(content, ManifestOrigin::Upload)?
            .manifest)
    }

    pub(crate) fn read_tagged(&self, content: &[u8]) -> Result<Manifest, InvalidManifest> {
        Ok(self
            .read_validated(content, ManifestOrigin::RepositoryTag)?
            .manifest)
    }

    pub(crate) fn environment_schema(&self, content: &[u8]) -> Result<String, ApplicationError> {
        let mut parsed = self
            .read_validated(content, ManifestOrigin::RepositoryTag)
            .map_err(InvalidManifest::fault)?;
        let env_key = Key::Env.as_wire();
        let mut environment = parsed
            .source
            .shift_remove(env_key)
            .unwrap_or_else(|| Value::Object(Map::new()));
        if let Some(fields) = environment.as_object_mut() {
            Self::redact_environment_fields(fields, false);
        }
        Ok(self.yaml.render(Value::Object(Map::from_iter([(
            env_key.into(),
            environment,
        )])))?)
    }

    fn redact_environment_fields(fields: &mut Map<String, Value>, secret: bool) -> bool {
        let mut contains_secret = false;
        for field in fields.values_mut() {
            contains_secret |= Self::redact_environment_field(field, secret);
        }
        contains_secret
    }

    fn redact_environment_field(field: &mut Value, secret: bool) -> bool {
        let Some(field) = field.as_object_mut() else {
            return false;
        };
        let secret =
            secret || field.get(Key::Secret.as_wire()).and_then(Value::as_bool) == Some(true);
        let mut contains_secret = secret;
        if let Some(fields) = field
            .get_mut(Key::Fields.as_wire())
            .and_then(Value::as_object_mut)
        {
            contains_secret |= Self::redact_environment_fields(fields, secret);
        }
        if let Some(items) = field.get_mut(Key::Items.as_wire()) {
            contains_secret |= Self::redact_environment_field(items, secret);
        }
        if let Some(variants) = field
            .get_mut(Key::Variants.as_wire())
            .and_then(Value::as_object_mut)
        {
            for fields in variants.values_mut().filter_map(Value::as_object_mut) {
                contains_secret |= Self::redact_environment_fields(fields, secret);
            }
        }
        if contains_secret {
            field.shift_remove(Key::Default.as_wire());
            field.shift_remove(Key::Example.as_wire());
            field.shift_remove(Key::Examples.as_wire());
        }
        if secret {
            field.shift_remove(Key::Enum.as_wire());
        }
        contains_secret
    }

    fn read_validated(
        &self,
        content: &[u8],
        origin: ManifestOrigin,
    ) -> Result<ParsedManifest, InvalidManifest> {
        let mut document = self.yaml.read(content).map_err(|error| {
            let message = YamlDocument::validation_error(&error);
            Self::invalid(
                Vec::new(),
                format!("Value error, {message}"),
                format!("UnitManifestDocument: {message}"),
            )
        })?;
        let version = self.read_version(&document)?;
        let contract = match version {
            ManifestVersion::V1 => {
                if matches!(origin, ManifestOrigin::RepositoryTag)
                    && let Some(search) = document
                        .get_mut(Key::Search.as_wire())
                        .and_then(Value::as_object_mut)
                    && matches!(
                        search
                            .get(Self::LEGACY_EXECUTION_TYPE)
                            .and_then(Value::as_str),
                        Some("interpreted" | "compiled")
                    )
                {
                    search.remove(Self::LEGACY_EXECUTION_TYPE);
                }
                &self.v1
            }
        };
        StructureErrors::validate_unit(&document)?;
        let definition: UnitDefinition =
            serde_path_to_error::deserialize(&document).map_err(|error| {
                let path = error
                    .path()
                    .iter()
                    .filter_map(|segment| match segment {
                        Segment::Map { key } => Some(ManifestPath::Key(key.clone())),
                        Segment::Seq { index } => Some(ManifestPath::Index(*index)),
                        Segment::Enum { variant } => Some(ManifestPath::Key(variant.clone())),
                        Segment::Unknown => None,
                    })
                    .collect();
                let message = error.into_inner().to_string();
                Self::invalid(path, message.clone(), message)
            })?;
        let manifest = contract.resolve(definition).map_err(|error| {
            match error.downcast::<ManifestRuleError>() {
                Ok(rule) => Self::invalid(rule.path, rule.message.clone(), rule.message),
                Err(error) => Self::invalid(Vec::new(), error.to_string(), error.to_string()),
            }
        })?;
        let Value::Object(source) = document else {
            unreachable!("The Unit manifest schema requires a mapping");
        };
        Ok(ParsedManifest {
            version,
            source,
            manifest,
        })
    }

    fn read_version(&self, document: &Value) -> Result<ManifestVersion, InvalidManifest> {
        const HEADER: &str = "ManifestContractHeader";
        let mut errors = StructureErrors::default();
        let Some(source) = document.as_object() else {
            errors.record(
                "model_type",
                "Input should be a valid dictionary or instance of ManifestContractHeader",
            );
            return Err(errors.finish(HEADER));
        };
        let key = Key::ContractVersion;
        let value = source.get(key.as_wire());
        match value.and_then(Value::as_str) {
            Some(value) if self.version_format.is_match(value) => {
                return ManifestVersion::ALL
                    .into_iter()
                    .find(|version| version.as_wire() == value)
                    .ok_or_else(|| {
                        let allowed = ManifestVersion::ALL
                            .map(ManifestVersion::as_wire)
                            .join(", ");
                        let message = format!("Input should be {allowed}");
                        Self::invalid(vec![key.into()], message.clone(), message)
                    });
            }
            version => errors.at(key.into(), |errors| match (value, version) {
                (None, _) => errors.record("missing", "Field required"),
                (_, None) => errors.record("string_type", "Input should be a valid string"),
                (_, Some(_)) => errors.record(
                    "string_pattern_mismatch",
                    format!("String should match pattern '{}'", Self::VERSION_PATTERN),
                ),
            }),
        }
        Err(errors.finish(HEADER))
    }

    fn invalid(path: Vec<ManifestPath>, message: String, summary: String) -> InvalidManifest {
        InvalidManifest {
            summary,
            issues: vec![ManifestIssue::new(
                path,
                message,
                ErrorCode::GitRepoUnitManifestInvalid,
            )],
        }
    }
}

impl ManifestDocuments for Arc<UnitManifestRepository> {
    async fn validate_manifest(&self, bytes: Vec<u8>) -> Result<Vec<ManifestIssue>> {
        let result = self
            .preview
            .read(bytes, |bytes| {
                let repository = self.clone();
                async move {
                    tokio::task::spawn_blocking(move || {
                        repository
                            .read_validated(&bytes, ManifestOrigin::Upload)
                            .err()
                            .map_or_else(Vec::new, |error| error.issues)
                    })
                    .await
                    .context("Join Unit manifest validation")
                }
            })
            .await?;
        Ok(result.as_ref().clone())
    }

    async fn read_documentation(
        &self,
        bytes: Vec<u8>,
    ) -> Result<Result<ManifestDocumentation, InvalidManifest>> {
        let repository = self.clone();
        tokio::task::spawn_blocking(move || {
            let parsed = match repository.read_validated(&bytes, ManifestOrigin::Upload) {
                Ok(parsed) => parsed,
                Err(error) => return Ok(Err(error)),
            };
            let search = parsed
                .manifest
                .search()
                .cloned()
                .context("Missing validated manifest search")?;
            let reserved = match parsed.version {
                ManifestVersion::V1 => &repository.v1_declarations,
            };
            let mut fields = DocumentationFields::from_document(Value::Object(parsed.source))?
                .resolve(reserved, &parsed.manifest)?;
            UnitManifestRepository::redact_environment_fields(&mut fields.env, false);
            Ok(Ok(ManifestDocumentation {
                version: parsed.version,
                search,
                docs: parsed.manifest.docs().clone(),
                env: fields.env,
                input: fields.input,
                output: fields.output,
            }))
        })
        .await
        .context("Join Unit manifest documentation parser")?
    }
}

impl TopicSchemaDocuments for Arc<UnitManifestRepository> {
    async fn read_topic_schema(
        &self,
        bytes: Vec<u8>,
        direction: Direction,
        name: String,
    ) -> Result<Option<TopicSchema>, ApplicationError> {
        let repository = self.clone();
        tokio::task::spawn_blocking(move || {
            let parsed = repository
                .read_validated(&bytes, ManifestOrigin::RepositoryTag)
                .map_err(InvalidManifest::fault)?;
            let Some(declaration) = parsed.manifest.topics(direction).get(&name) else {
                return Ok(None);
            };
            let source = DocumentationFields::from_document(Value::Object(parsed.source))?;
            let reserved = match parsed.version {
                ManifestVersion::V1 => &repository.v1_declarations,
            };
            let raw = reserved
                .topic(direction, &name)
                .or_else(|| source.topic(direction, &name))
                .context("Missing source for a validated topic")?;
            let mut value_type = raw.clone();
            DocumentationFields::complete(&mut value_type, &declaration.field, false, None)?;
            let fields = value_type
                .as_object_mut()
                .context("Topic declaration must be a mapping")?;
            for key in [Key::Codec, Key::Qos, Key::Routing] {
                fields.remove(key.as_wire());
            }
            let example_payloads = if direction == Direction::Input {
                fields
                    .get(Key::Examples.as_wire())
                    .and_then(Value::as_object)
                    .into_iter()
                    .flatten()
                    .map(|(name, value)| {
                        Ok((name.clone(), declaration.encode_example(value.clone())?))
                    })
                    .collect::<Result<_>>()?
            } else {
                IndexMap::new()
            };
            Ok(Some(TopicSchema {
                yaml: repository
                    .yaml
                    .render(Value::Object(Map::from_iter([(name, raw.clone())])))?,
                value_type_yaml: repository.yaml.render(value_type.clone())?,
                value_type,
                example_payloads,
            }))
        })
        .await
        .context("Join Unit I/O schema parser")?
    }
}

impl TaggedManifestReader for Arc<UnitManifestRepository> {
    async fn parse(&self, bytes: Vec<u8>) -> Result<Manifest, ApplicationError> {
        let repository = self.clone();
        let manifest = tokio::task::spawn_blocking(move || repository.read_tagged(&bytes))
            .await
            .context("Join Unit manifest parser")?;
        Ok(manifest.map_err(InvalidManifest::fault)?)
    }
}

impl EnvironmentSchemaDocuments for Arc<UnitManifestRepository> {
    async fn read_environment_schema(&self, bytes: Vec<u8>) -> Result<String, ApplicationError> {
        let repository = self.clone();
        tokio::task::spawn_blocking(move || repository.environment_schema(&bytes))
            .await
            .context("Join Unit environment schema parser")?
    }
}
