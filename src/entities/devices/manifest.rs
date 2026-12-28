mod fields;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use indexmap::IndexMap;
use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Number;

use self::fields::{DefinitionField, Section};
use super::payload::{Codec, Declaration, Field, FieldKind, Routing};
use super::topics::Direction;

type Declarations = IndexMap<String, DefinitionField>;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
pub enum ManifestVersion {
    #[serde(rename = "v1")]
    V1,
}

impl ManifestVersion {
    pub const ALL: [Self; 1] = [Self::V1];

    pub fn as_wire(self) -> &'static str {
        match self {
            Self::V1 => "v1",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum ManifestPath {
    Key(String),
    Index(usize),
}

impl From<&str> for ManifestPath {
    fn from(key: &str) -> Self {
        Self::Key(key.to_owned())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct ManifestRuleError {
    pub path: Vec<ManifestPath>,
    pub message: String,
}

impl ManifestRuleError {
    fn invalid(message: impl std::fmt::Display) -> Self {
        Self {
            path: Vec::new(),
            message: format!("Value error, {message}"),
        }
    }

    fn choice(allowed: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        let choices: Vec<_> = allowed
            .into_iter()
            .map(|name| name.as_ref().to_owned())
            .collect();
        Self {
            path: Vec::new(),
            message: format!("Input should be {}", choices.join(", ")),
        }
    }

    fn at(mut self, key: impl Into<ManifestPath>) -> Self {
        self.path.insert(0, key.into());
        self
    }
}

#[derive(Clone, Copy)]
pub enum ManifestKey {
    ContractVersion,
    Search,
    Docs,
    Env,
    Input,
    Output,
    Type,
    Name,
    Platforms,
    Description,
    Optional,
    Nullable,
    Extra,
    Codec,
    Qos,
    Routing,
    Fields,
    Items,
    Variants,
    Min,
    Max,
    Unit,
    MaxBytes,
    MaxLength,
    MinItems,
    MaxItems,
    Format,
    Enum,
    Default,
    Example,
    Examples,
    Secret,
}

impl ManifestKey {
    pub const fn as_wire(self) -> &'static str {
        match self {
            Self::ContractVersion => "contract_version",
            Self::Search => "search",
            Self::Docs => "docs",
            Self::Env => "env",
            Self::Input => "input",
            Self::Output => "output",
            Self::Type => "type",
            Self::Name => "name",
            Self::Platforms => "platforms",
            Self::Description => "description",
            Self::Optional => "optional",
            Self::Nullable => "nullable",
            Self::Extra => "extra",
            Self::Codec => "codec",
            Self::Qos => "qos",
            Self::Routing => "routing",
            Self::Fields => "fields",
            Self::Items => "items",
            Self::Variants => "variants",
            Self::Min => "min",
            Self::Max => "max",
            Self::Unit => "unit",
            Self::MaxBytes => "max_bytes",
            Self::MaxLength => "max_length",
            Self::MinItems => "min_items",
            Self::MaxItems => "max_items",
            Self::Format => "format",
            Self::Enum => "enum",
            Self::Default => "default",
            Self::Example => "example",
            Self::Examples => "examples",
            Self::Secret => "secret",
        }
    }
}

impl From<ManifestKey> for ManifestPath {
    fn from(key: ManifestKey) -> Self {
        Self::from(key.as_wire())
    }
}

#[derive(Deserialize)]
pub struct Manifest {
    #[serde(default)]
    search: Option<ManifestSearch>,
    #[serde(default)]
    docs: ManifestDocs,
    #[serde(default)]
    environment: IndexMap<String, Field>,
    input: HashMap<String, Arc<Declaration>>,
    output: HashMap<String, Arc<Declaration>>,
    reserved_inputs: HashSet<String>,
    #[serde(default)]
    reserved_outputs: HashSet<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnitDefinition {
    contract_version: ManifestVersion,
    search: ManifestSearch,
    #[serde(default)]
    pub docs: ManifestDocs,
    #[serde(default)]
    env: Declarations,
    #[serde(default)]
    input: Declarations,
    #[serde(default)]
    output: Declarations,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestSearch {
    #[serde(rename = "type")]
    pub unit_type: String,
    pub name: String,
    pub platforms: Vec<String>,
    pub description: String,
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ManifestDocs {
    #[serde(deserialize_with = "present")]
    pub video: Option<ManifestVideo>,
    #[serde(deserialize_with = "present")]
    pub schema: Option<ManifestLink>,
    #[serde(deserialize_with = "present")]
    pub images: Option<IndexMap<String, String>>,
    #[serde(deserialize_with = "present")]
    pub models: Option<IndexMap<String, String>>,
    #[serde(deserialize_with = "present")]
    pub algorithm: Option<String>,
    #[serde(deserialize_with = "present")]
    pub installation: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestVideo {
    pub link: String,
    #[serde(default, deserialize_with = "present")]
    pub preview: Option<String>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestLink {
    pub link: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ManifestDictionary {
    contract_version: ManifestVersion,
    unit_types: Vec<String>,
    types: Vec<FieldKind>,
    pub(super) formats: Vec<String>,
    pub(super) routing: Vec<Routing>,
    platform_examples: IndexMap<String, Vec<String>>,
    name_patterns: NamePatterns,
    type_limits: TypeLimits,
    #[serde(rename = "units_of_measurement")]
    _measurement: MeasurementStandard,
    env: Declarations,
    input: Declarations,
    output: Declarations,
    defaults: Defaults,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamePatterns {
    io: String,
    env: String,
    platform: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TypeLimits {
    int: NumericLimits,
    float: NumericLimits,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NumericLimits {
    min: Number,
    max: Number,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MeasurementStandard {
    #[serde(rename = "standard")]
    _standard: String,
    #[serde(rename = "version")]
    _version: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Defaults {
    codec: HashMap<String, Codec>,
    optional: bool,
    nullable: bool,
    extra: bool,
    routing: Routing,
    qos: u8,
}

pub struct ManifestContract {
    dictionary: ManifestDictionary,
    io_name: Regex,
    env_name: Regex,
    platform_name: Regex,
}

impl Manifest {
    pub fn search(&self) -> Option<&ManifestSearch> {
        self.search.as_ref()
    }

    pub fn docs(&self) -> &ManifestDocs {
        &self.docs
    }

    pub fn environment(&self) -> &IndexMap<String, Field> {
        &self.environment
    }

    pub fn topics(&self, direction: Direction) -> &HashMap<String, Arc<Declaration>> {
        match direction {
            Direction::Input => &self.input,
            Direction::Output => &self.output,
        }
    }

    pub fn is_reserved_input(&self, name: &str) -> bool {
        self.reserved_inputs.contains(name)
    }

    pub fn is_reserved(&self, direction: Direction, name: &str) -> bool {
        match direction {
            Direction::Input => self.is_reserved_input(name),
            Direction::Output => self.reserved_outputs.contains(name),
        }
    }

    pub fn topic_count(&self) -> usize {
        self.input.len() + self.output.len()
    }
}

impl ManifestContract {
    pub fn is_reserved(&self, direction: Direction, name: &str) -> bool {
        match direction {
            Direction::Input => self.dictionary.input.contains_key(name),
            Direction::Output => self.dictionary.output.contains_key(name),
        }
    }
    pub fn reserved_inputs(&self) -> impl Iterator<Item = &str> {
        self.dictionary.input.keys().map(String::as_str)
    }

    const DEFAULT_CODEC: &str = "default";

    pub fn new(version: ManifestVersion, dictionary: ManifestDictionary) -> Result<Self> {
        ensure!(
            version == dictionary.contract_version,
            "Invalid manifest dictionary version"
        );
        let contract = Self {
            io_name: Regex::new(&format!(r"\A(?:{})\z", dictionary.name_patterns.io))?,
            env_name: Regex::new(&format!(r"\A(?:{})\z", dictionary.name_patterns.env))?,
            platform_name: Regex::new(&format!(r"\A(?:{})\z", dictionary.name_patterns.platform))?,
            dictionary,
        };
        for name in contract.dictionary.platform_examples.values().flatten() {
            ensure!(
                contract.platform_name.is_match(name),
                "Invalid platform example {name:?}"
            );
        }
        for (name, field) in &contract.dictionary.env {
            ensure!(
                contract.env_name.is_match(name),
                "Invalid reserved env name {name:?}"
            );
            field
                .clone()
                .resolve(Section::Env, true, &contract.dictionary)
                .with_context(|| format!("Validate dictionary env {name:?}"))?;
        }
        Ok(contract)
    }

    pub fn resolve(&self, mut unit: UnitDefinition) -> Result<Manifest> {
        let dictionary = &self.dictionary;
        ensure!(
            unit.contract_version == dictionary.contract_version,
            "Manifest contract version differs from its dictionary"
        );
        let search = unit.search;
        if search.name.is_empty() {
            return Err(
                ManifestRuleError::invalid("String should have at least 1 character")
                    .at(ManifestKey::Name)
                    .at(ManifestKey::Search)
                    .into(),
            );
        }
        if !dictionary.unit_types.contains(&search.unit_type) {
            return Err(ManifestRuleError::choice(&dictionary.unit_types)
                .at(ManifestKey::Type)
                .at(ManifestKey::Search)
                .into());
        }
        for (index, platform) in search.platforms.iter().enumerate() {
            if !self.platform_name.is_match(platform) {
                return Err(ManifestRuleError::invalid(format!(
                    "Name must match {}",
                    dictionary.name_patterns.platform
                ))
                .at(ManifestPath::Index(index))
                .at(ManifestKey::Platforms)
                .at(ManifestKey::Search)
                .into());
            }
        }
        self.add_reserved(
            &mut unit.input,
            &dictionary.input,
            &dictionary.output,
            ManifestKey::Input,
        )?;
        self.add_reserved(
            &mut unit.output,
            &dictionary.output,
            &dictionary.input,
            ManifestKey::Output,
        )?;
        if let Some(name) = unit
            .output
            .keys()
            .find(|name| unit.input.contains_key(*name))
        {
            return Err(ManifestRuleError::invalid(
                "IO names must be unique across Input and Output",
            )
            .at(name.as_str())
            .at(ManifestKey::Output)
            .into());
        }
        let environment = self.environment(unit.env)?;
        Ok(Manifest {
            search: Some(search),
            docs: unit.docs,
            environment,
            input: self.topics(unit.input, Section::Input)?,
            output: self.topics(unit.output, Section::Output)?,
            reserved_inputs: dictionary.input.keys().cloned().collect(),
            reserved_outputs: dictionary.output.keys().cloned().collect(),
        })
    }

    fn environment(&self, declared: Declarations) -> Result<IndexMap<String, Field>> {
        let mut environment = IndexMap::new();
        for (name, field) in declared {
            self.validate_name(
                &self.env_name,
                &self.dictionary.name_patterns.env,
                &name,
                Section::Env,
            )?;
            let declaration = field
                .resolve(Section::Env, true, &self.dictionary)
                .map_err(|error| Section::Env.field_error(&name, error))?;
            environment.insert(name, declaration.field);
        }
        for (name, field) in &self.dictionary.env {
            let declaration = field
                .clone()
                .resolve(Section::Env, true, &self.dictionary)
                .with_context(|| format!("Validate reserved env {name:?}"))?;
            environment.insert(name.clone(), declaration.field);
        }
        Ok(environment)
    }

    fn add_reserved(
        &self,
        declared: &mut Declarations,
        own: &Declarations,
        opposite: &Declarations,
        section: ManifestKey,
    ) -> Result<()> {
        for (name, field) in declared.iter() {
            if opposite.contains_key(name) {
                return Err(ManifestRuleError::invalid(
                    "Reserved IO name is not allowed in this direction",
                )
                .at(name.as_str())
                .at(section)
                .into());
            }
            if own.contains_key(name) && !field.is_empty() {
                return Err(
                    ManifestRuleError::invalid("Reserved IO declarations must be empty")
                        .at(name.as_str())
                        .at(section)
                        .into(),
                );
            }
        }
        declared.extend(own.clone());
        Ok(())
    }

    fn topics(
        &self,
        declared: Declarations,
        section: Section,
    ) -> Result<HashMap<String, Arc<Declaration>>> {
        declared
            .into_iter()
            .map(|(name, field)| {
                self.validate_name(
                    &self.io_name,
                    &self.dictionary.name_patterns.io,
                    &name,
                    section,
                )?;
                let declaration = field
                    .resolve(section, true, &self.dictionary)
                    .map_err(|error| section.field_error(&name, error))?;
                Ok((name, Arc::new(declaration)))
            })
            .collect()
    }

    fn validate_name(
        &self,
        pattern: &Regex,
        rule: &str,
        name: &str,
        section: Section,
    ) -> Result<()> {
        if !pattern.is_match(name) {
            return Err(
                ManifestRuleError::invalid(format!("Name must match {rule}"))
                    .at(name)
                    .at(section.key())
                    .into(),
            );
        }
        Ok(())
    }
}

fn present<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}
