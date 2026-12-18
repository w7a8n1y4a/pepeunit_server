use std::collections::BTreeMap;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Map, Number, Value};

use super::{
    Declarations, ManifestContract, ManifestDictionary, ManifestKey as Key, ManifestPath,
    ManifestRuleError, present,
};
use crate::entities::devices::payload::{
    Codec, Declaration, Field, FieldKind, Fields, Routing, StringFormat,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Section {
    Env,
    Input,
    Output,
}

impl Section {
    pub(super) fn key(self) -> Key {
        match self {
            Self::Env => Key::Env,
            Self::Input => Key::Input,
            Self::Output => Key::Output,
        }
    }

    pub(super) fn field_error(self, name: &str, error: anyhow::Error) -> ManifestRuleError {
        rule(error).at(name).at(self.key())
    }
}

fn rule(error: anyhow::Error) -> ManifestRuleError {
    match error.downcast::<ManifestRuleError>() {
        Ok(rule) => rule,
        Err(error) => ManifestRuleError::invalid(error),
    }
}

#[derive(Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(super) struct DefinitionField {
    #[serde(rename = "type", deserialize_with = "present")]
    kind: Option<FieldKind>,
    #[serde(deserialize_with = "present")]
    min: Option<Number>,
    #[serde(deserialize_with = "present")]
    max: Option<Number>,
    #[serde(deserialize_with = "present")]
    max_bytes: Option<u64>,
    #[serde(deserialize_with = "present")]
    max_length: Option<u64>,
    #[serde(deserialize_with = "present")]
    min_items: Option<u64>,
    #[serde(deserialize_with = "present")]
    max_items: Option<u64>,
    #[serde(rename = "enum", deserialize_with = "present")]
    choices: Option<Vec<Value>>,
    #[serde(deserialize_with = "present")]
    unit: Option<String>,
    #[serde(deserialize_with = "present")]
    format: Option<String>,
    #[serde(deserialize_with = "present")]
    codec: Option<Codec>,
    #[serde(deserialize_with = "present")]
    qos: Option<u8>,
    #[serde(deserialize_with = "present")]
    optional: Option<bool>,
    #[serde(deserialize_with = "present")]
    nullable: Option<bool>,
    #[serde(deserialize_with = "present")]
    extra: Option<bool>,
    #[serde(deserialize_with = "present")]
    secret: Option<bool>,
    #[serde(rename = "description", deserialize_with = "present")]
    _description: Option<String>,
    #[serde(deserialize_with = "present")]
    example: Option<Value>,
    #[serde(deserialize_with = "present")]
    examples: Option<Map<String, Value>>,
    #[serde(deserialize_with = "present")]
    default: Option<Value>,
    #[serde(deserialize_with = "present")]
    fields: Option<Declarations>,
    #[serde(deserialize_with = "present")]
    items: Option<Box<Self>>,
    #[serde(deserialize_with = "present")]
    variants: Option<BTreeMap<String, Declarations>>,
    #[serde(deserialize_with = "present")]
    routing: Option<Routing>,
}

impl DefinitionField {
    const UUID_FORMAT: &str = "uuid";
    const MAX_QOS: u8 = 1;
    const EXAMPLE_NAME_LIMIT: usize = 120;

    pub(super) fn is_empty(&self) -> bool {
        self == &Self::default()
    }

    pub(super) fn resolve(
        mut self,
        section: Section,
        top: bool,
        dictionary: &ManifestDictionary,
    ) -> Result<Declaration> {
        use FieldKind as Kind;

        let kind = self
            .kind
            .ok_or_else(|| ManifestRuleError::invalid("Type is required").at(Key::Type))?;
        if !dictionary.types.contains(&kind) {
            return Err(
                ManifestRuleError::choice(dictionary.types.iter().map(|kind| kind.name()))
                    .at(Key::Type)
                    .into(),
            );
        }
        if !top && kind == Kind::Bytes {
            return Err(
                ManifestRuleError::invalid("Raw bytes cannot be nested in a JSON value")
                    .at(Key::Type)
                    .into(),
            );
        }
        self.validate_keys(kind, section)?;
        self.validate_limits(kind, section, dictionary)?;
        let optional = self.optional.unwrap_or(dictionary.defaults.optional);
        let nullable = self.nullable.unwrap_or(dictionary.defaults.nullable);
        let extra = self.extra.unwrap_or(dictionary.defaults.extra);
        let (codec, qos, routing) = self.transport(kind, section, top, dictionary, nullable)?;
        if self
            .unit
            .as_ref()
            .is_some_and(|unit| unit.trim().is_empty())
        {
            return Err(ManifestRuleError::invalid("Unit is empty")
                .at(Key::Unit)
                .into());
        }
        let format = self
            .format
            .take()
            .map(|format| {
                if !dictionary.formats.contains(&format) {
                    return Err(ManifestRuleError::choice(&dictionary.formats)
                        .at(Key::Format)
                        .into());
                }
                ensure!(format == Self::UUID_FORMAT, "Unsupported field format");
                Ok(StringFormat::Uuid)
            })
            .transpose()?;
        if self.variants.is_some() && extra {
            return Err(ManifestRuleError::invalid("variants forbid extra fields")
                .at(Key::Extra)
                .into());
        }
        let fields = self
            .fields
            .take()
            .map(|fields| Self::nested(fields, section, dictionary))
            .transpose()
            .map_err(|error| rule(error).at(Key::Fields))?;
        let items = self
            .items
            .take()
            .map(|item| {
                Ok::<_, anyhow::Error>(Box::new(item.resolve(section, false, dictionary)?.field))
            })
            .transpose()
            .map_err(|error| rule(error).at(Key::Items))?;
        let variants = self
            .variants
            .take()
            .map(|variants| {
                ensure!(!variants.is_empty(), "Variants must not be empty");
                variants
                    .into_iter()
                    .map(|(name, fields)| {
                        if fields.contains_key(Field::ACTION) {
                            return Err(ManifestRuleError::invalid(
                                "The action field is defined by variants",
                            )
                            .at(Field::ACTION)
                            .at(name.as_str())
                            .into());
                        }
                        let fields = Self::nested(fields, section, dictionary)
                            .map_err(|error| rule(error).at(name.as_str()))?;
                        Ok((name, fields))
                    })
                    .collect::<Result<BTreeMap<_, _>>>()
            })
            .transpose()
            .map_err(|error| rule(error).at(Key::Variants))?;
        let field = Field {
            kind,
            nullable,
            optional,
            extra,
            secret: self.secret.unwrap_or(false),
            unit: self.unit.take(),
            format,
            min: self.min.take(),
            max: self.max.take(),
            min_items: self.min_items,
            max_items: self.max_items,
            max_bytes: self.max_bytes,
            max_length: self.max_length,
            choices: self.choices.take(),
            default: self.default.clone(),
            fields,
            variants,
            items,
        };
        Self::validate_literals(&field, self.default, self.example)?;
        let mut declaration = Declaration {
            field,
            codec,
            routing,
            qos,
            example_payloads: Default::default(),
        };
        for (name, value) in self.examples.into_iter().flatten() {
            let payload = Self::encode_named_example(&declaration, &name, value)
                .map_err(|error| rule(error).at(name.as_str()).at(Key::Examples))?;
            declaration.example_payloads.insert(name, payload);
        }
        Ok(declaration)
    }

    fn validate_keys(&self, kind: FieldKind, section: Section) -> Result<()> {
        use FieldKind as Kind;

        for (key, present, allowed) in [
            (Key::Min, self.min.is_some(), kind.numeric()),
            (Key::Max, self.max.is_some(), kind.numeric()),
            (Key::Unit, self.unit.is_some(), kind.numeric()),
            (
                Key::MaxBytes,
                self.max_bytes.is_some(),
                matches!(kind, Kind::Bytes | Kind::String | Kind::Any),
            ),
            (
                Key::MaxLength,
                self.max_length.is_some(),
                kind == Kind::String,
            ),
            (Key::MinItems, self.min_items.is_some(), kind == Kind::Array),
            (Key::MaxItems, self.max_items.is_some(), kind == Kind::Array),
            (Key::Items, self.items.is_some(), kind == Kind::Array),
            (Key::Fields, self.fields.is_some(), kind == Kind::Object),
            (Key::Variants, self.variants.is_some(), kind == Kind::Object),
            (Key::Extra, self.extra.is_some(), kind == Kind::Object),
            (Key::Format, self.format.is_some(), kind == Kind::String),
            (
                Key::Enum,
                self.choices.is_some(),
                matches!(kind, Kind::Bool | Kind::Int | Kind::Float | Kind::String),
            ),
        ] {
            if present && !allowed {
                return Err(ManifestRuleError::invalid(format!(
                    "Not allowed for type {}",
                    kind.name()
                ))
                .at(key)
                .into());
            }
        }
        if section == Section::Env {
            self.validate_env_limits(kind)?;
        } else if self.max_length.is_some() {
            return Err(ManifestRuleError::invalid("max_length is env-only")
                .at(Key::MaxLength)
                .into());
        }
        Ok(())
    }

    fn validate_env_limits(&self, kind: FieldKind) -> Result<()> {
        use FieldKind as Kind;

        if self.max_bytes.is_some() {
            return Err(ManifestRuleError::invalid("Use max_length for env strings")
                .at(Key::MaxBytes)
                .into());
        }
        let missing = match kind {
            Kind::Bool => self.choices.is_none().then_some(Key::Enum),
            Kind::Int | Kind::Float if self.choices.is_none() => {
                if self.min.is_none() {
                    Some(Key::Min)
                } else {
                    self.max.is_none().then_some(Key::Max)
                }
            }
            Kind::String => self.max_length.is_none().then_some(Key::MaxLength),
            Kind::Array => self.max_items.is_none().then_some(Key::MaxItems),
            Kind::Object => self.extra.is_none().then_some(Key::Extra),
            Kind::Any | Kind::Bytes => {
                return Err(ManifestRuleError::choice(
                    [
                        Kind::Bool,
                        Kind::Int,
                        Kind::Float,
                        Kind::String,
                        Kind::Array,
                        Kind::Object,
                    ]
                    .map(FieldKind::name),
                )
                .at(Key::Type)
                .into());
            }
            Kind::Int | Kind::Float => None,
        };
        if let Some(key) = missing {
            return Err(ManifestRuleError::invalid("Required in env").at(key).into());
        }
        if kind == Kind::Object && self.extra == Some(true) {
            return Err(
                ManifestRuleError::invalid("Environment objects require extra: false")
                    .at(Key::Extra)
                    .into(),
            );
        }
        if kind == Kind::Bool
            && self
                .choices
                .as_ref()
                .is_some_and(|choices| !choices.iter().all(Value::is_boolean))
        {
            return Err(
                ManifestRuleError::invalid("Boolean enum values must be true or false")
                    .at(Key::Enum)
                    .into(),
            );
        }
        Ok(())
    }

    fn validate_limits(
        &mut self,
        kind: FieldKind,
        section: Section,
        dictionary: &ManifestDictionary,
    ) -> Result<()> {
        if let (Some(min), Some(max)) = (self.min_items, self.max_items) {
            ensure!(min <= max, "Invalid array limits");
        }
        let limits = match kind {
            FieldKind::Int => &dictionary.type_limits.int,
            FieldKind::Float => &dictionary.type_limits.float,
            _ => return Ok(()),
        };
        if section != Section::Env {
            self.min.get_or_insert_with(|| limits.min.clone());
            self.max.get_or_insert_with(|| limits.max.clone());
        }
        for bound in [&self.min, &self.max].into_iter().flatten() {
            ensure!(
                kind.compare_numbers(bound, bound).is_some(),
                "Invalid numeric bound"
            );
            if section != Section::Env {
                ensure!(
                    kind.compare_numbers(bound, &limits.min)
                        .is_some_and(|ord| !ord.is_lt())
                        && kind
                            .compare_numbers(bound, &limits.max)
                            .is_some_and(|ord| !ord.is_gt()),
                    "Numeric bound is outside the type limits"
                );
            }
        }
        if let (Some(min), Some(max)) = (&self.min, &self.max) {
            ensure!(
                kind.compare_numbers(min, max)
                    .is_some_and(|ord| !ord.is_gt()),
                "Invalid numeric limits"
            );
        }
        Ok(())
    }

    fn transport(
        &self,
        kind: FieldKind,
        section: Section,
        top: bool,
        dictionary: &ManifestDictionary,
        nullable: bool,
    ) -> Result<(Codec, Option<u8>, Option<Routing>)> {
        let mut codec = Codec::Json;
        let mut qos = None;
        let mut routing = None;
        if top && section != Section::Env {
            let codecs = &dictionary.defaults.codec;
            let default = *codecs
                .get(ManifestContract::DEFAULT_CODEC)
                .context("Missing default payload codec")?;
            let default = if kind == FieldKind::String && nullable {
                default
            } else {
                codecs.get(kind.name()).copied().unwrap_or(default)
            };
            codec = self.codec.unwrap_or(default);
            qos = Some(self.qos.unwrap_or(dictionary.defaults.qos));
            ensure!(
                qos.is_some_and(|qos| qos <= Self::MAX_QOS),
                "QoS must be 0 or 1"
            );
            if section == Section::Output {
                routing = Some(self.routing.unwrap_or(dictionary.defaults.routing));
            } else {
                ensure!(self.routing.is_none(), "Routing is Output-only");
            }
        } else {
            ensure!(
                self.codec.is_none() && self.qos.is_none() && self.routing.is_none(),
                "Transport options require top-level IO"
            );
        }
        ensure!(
            match codec {
                Codec::Json => kind != FieldKind::Bytes,
                Codec::Utf8 => kind == FieldKind::String && !nullable,
                Codec::Raw => kind == FieldKind::Bytes && !nullable,
            },
            "Codec does not support this field type"
        );
        if let Some(routing) = routing {
            ensure!(
                dictionary.routing.contains(&routing),
                "Unknown Output routing"
            );
            ensure!(
                routing != Routing::SelectedLink
                    || (kind == FieldKind::Object && codec == Codec::Json),
                "selected-link requires a JSON object"
            );
        }
        Ok((codec, qos, routing))
    }

    fn nested(
        fields: Declarations,
        section: Section,
        dictionary: &ManifestDictionary,
    ) -> Result<Fields> {
        fields
            .into_iter()
            .map(|(name, child)| {
                let definition = child
                    .resolve(section, false, dictionary)
                    .map_err(|error| rule(error).at(name.as_str()))?;
                Ok((name, definition.field))
            })
            .collect()
    }

    fn validate_literals(
        field: &Field,
        default: Option<Value>,
        example: Option<Value>,
    ) -> Result<()> {
        if let Some(choices) = &field.choices {
            ensure!(!choices.is_empty(), "Enum must not be empty");
            for (index, value) in choices.iter().enumerate() {
                field.validate_json(value).map_err(|error| {
                    ManifestRuleError::invalid(error)
                        .at(ManifestPath::Index(index))
                        .at(Key::Enum)
                })?;
                if choices[..index].iter().any(|other| {
                    if let (Some(left), Some(right)) = (value.as_number(), other.as_number()) {
                        field
                            .kind
                            .compare_numbers(left, right)
                            .is_some_and(|ord| ord.is_eq())
                    } else {
                        value == other
                    }
                }) {
                    return Err(ManifestRuleError::invalid("Enum values must be unique")
                        .at(ManifestPath::Index(index))
                        .at(Key::Enum)
                        .into());
                }
            }
        }
        for (key, value) in [(Key::Default, default), (Key::Example, example)] {
            if let Some(value) = value {
                field
                    .validate_json(&value)
                    .map_err(|error| ManifestRuleError::invalid(error).at(key))?;
            }
        }
        Ok(())
    }

    fn encode_named_example(declaration: &Declaration, name: &str, value: Value) -> Result<String> {
        ensure!(
            !name.trim().is_empty()
                && name.chars().count() <= Self::EXAMPLE_NAME_LIMIT
                && !name.chars().any(char::is_control),
            "Example names must contain 1–{} characters without control characters",
            Self::EXAMPLE_NAME_LIMIT
        );
        Ok(declaration.encode_example(value)?)
    }
}
