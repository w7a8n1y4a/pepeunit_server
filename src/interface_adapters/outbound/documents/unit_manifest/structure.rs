use std::fmt::Write;

use serde_json::Value;

use crate::entities::devices::{
    manifest::{ManifestKey as Key, ManifestPath},
    payload::Payload,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::devices::manifest::{InvalidManifest, ManifestIssue};

#[derive(Clone, Copy)]
enum Shape {
    Text,
    NonEmptyText,
    Number,
    Integer,
    Boolean,
    Json,
    List(&'static Self),
    Mapping(&'static Self),
    Record(Schema),
    Field,
}

#[derive(Clone, Copy)]
struct Schema {
    name: &'static str,
    fields: &'static [Member],
}

struct Member {
    key: &'static str,
    shape: Shape,
    required: bool,
}

impl Member {
    const fn required(key: Key, shape: Shape) -> Self {
        Self {
            key: key.as_wire(),
            shape,
            required: true,
        }
    }

    const fn optional(key: Key, shape: Shape) -> Self {
        Self {
            key: key.as_wire(),
            shape,
            required: false,
        }
    }

    const fn named(key: &'static str, shape: Shape, required: bool) -> Self {
        Self {
            key,
            shape,
            required,
        }
    }
}

impl Schema {
    const SEARCH: Self = Self {
        name: "ManifestSearch",
        fields: &[
            Member::required(Key::Type, Shape::Text),
            Member::required(Key::Name, Shape::NonEmptyText),
            Member::required(Key::Platforms, Shape::List(&Shape::Text)),
            Member::required(Key::Description, Shape::Text),
        ],
    };
    const VIDEO: Self = Self {
        name: "ManifestVideo",
        fields: &[
            Member::named("link", Shape::Text, true),
            Member::named("preview", Shape::Text, false),
        ],
    };
    const LINK: Self = Self {
        name: "ManifestLink",
        fields: &[Member::named("link", Shape::Text, true)],
    };
    const DOCS: Self = Self {
        name: "ManifestDocs",
        fields: &[
            Member::named("video", Shape::Record(Self::VIDEO), false),
            Member::named("schema", Shape::Record(Self::LINK), false),
            Member::named("images", Shape::Mapping(&Shape::Text), false),
            Member::named("models", Shape::Mapping(&Shape::Text), false),
            Member::named("algorithm", Shape::Text, false),
            Member::named("installation", Shape::Text, false),
        ],
    };
    const DEFINITION: Self = Self {
        name: "FieldDeclaration",
        fields: &[
            Member::optional(Key::Type, Shape::Text),
            Member::optional(Key::Min, Shape::Number),
            Member::optional(Key::Max, Shape::Number),
            Member::optional(Key::MaxBytes, Shape::Integer),
            Member::optional(Key::MaxLength, Shape::Integer),
            Member::optional(Key::MinItems, Shape::Integer),
            Member::optional(Key::MaxItems, Shape::Integer),
            Member::optional(Key::Enum, Shape::List(&Shape::Json)),
            Member::optional(Key::Unit, Shape::Text),
            Member::optional(Key::Format, Shape::Text),
            Member::optional(Key::Codec, Shape::Text),
            Member::optional(Key::Qos, Shape::Integer),
            Member::optional(Key::Optional, Shape::Boolean),
            Member::optional(Key::Nullable, Shape::Boolean),
            Member::optional(Key::Extra, Shape::Boolean),
            Member::optional(Key::Secret, Shape::Boolean),
            Member::optional(Key::Description, Shape::Text),
            Member::optional(Key::Example, Shape::Json),
            Member::optional(Key::Examples, Shape::Mapping(&Shape::Json)),
            Member::optional(Key::Default, Shape::Json),
            Member::optional(Key::Fields, Shape::Mapping(&Shape::Field)),
            Member::optional(Key::Items, Shape::Field),
            Member::optional(
                Key::Variants,
                Shape::Mapping(&Shape::Mapping(&Shape::Field)),
            ),
            Member::optional(Key::Routing, Shape::Text),
        ],
    };
    const UNIT: Self = Self {
        name: "UnitManifestDocument",
        fields: &[
            Member::required(Key::ContractVersion, Shape::Text),
            Member::required(Key::Search, Shape::Record(Self::SEARCH)),
            Member::optional(Key::Docs, Shape::Record(Self::DOCS)),
            Member::optional(Key::Env, Shape::Mapping(&Shape::Field)),
            Member::optional(Key::Input, Shape::Mapping(&Shape::Field)),
            Member::optional(Key::Output, Shape::Mapping(&Shape::Field)),
        ],
    };

    fn check(self, value: &Value, errors: &mut StructureErrors) {
        let Some(document) = value.as_object() else {
            if matches!(self.name, "ManifestSearch" | "UnitManifestDocument") {
                errors.record(
                    "model_type",
                    format!(
                        "Input should be a valid dictionary or instance of {}",
                        self.name
                    ),
                );
            } else {
                errors.record("dict_type", "Input should be a valid dictionary");
            }
            return;
        };
        for member in self.fields {
            let key = member.key;
            errors.at(key.into(), |errors| match document.get(key) {
                Some(value) => member.shape.check(value, errors),
                None if member.required => errors.record("missing", "Field required"),
                None => {}
            });
        }
        for key in document
            .keys()
            .filter(|key| !self.fields.iter().any(|member| member.key == *key))
        {
            errors.at(key.as_str().into(), |errors| {
                errors.record("extra_forbidden", "Extra inputs are not permitted")
            });
        }
    }
}

impl Shape {
    fn check(self, value: &Value, errors: &mut StructureErrors) {
        match self {
            Self::Text | Self::NonEmptyText => match value.as_str() {
                None => errors.record("string_type", "Input should be a valid string"),
                Some("") if matches!(self, Self::NonEmptyText) => {
                    errors.record(
                        "string_too_short",
                        "String should have at least 1 character",
                    );
                }
                _ => {}
            },
            Self::Integer
                if !value
                    .as_number()
                    .is_some_and(|number| !Payload::float_number(number)) =>
            {
                errors.record("int_type", "Input should be a valid integer");
            }
            Self::Number if !value.is_number() => {
                errors.at("int".into(), |errors| {
                    errors.record("int_type", "Input should be a valid integer")
                });
                errors.at("float".into(), |errors| {
                    errors.record("float_type", "Input should be a valid number")
                });
            }
            Self::Boolean if !value.is_boolean() => {
                errors.record("bool_type", "Input should be a valid boolean");
            }
            Self::List(shape) => {
                let Some(values) = value.as_array() else {
                    errors.record("list_type", "Input should be a valid list");
                    return;
                };
                for (index, value) in values.iter().enumerate() {
                    errors.at(ManifestPath::Index(index), |errors| {
                        shape.check(value, errors)
                    });
                }
            }
            Self::Mapping(shape) => {
                let Some(values) = value.as_object() else {
                    errors.record("dict_type", "Input should be a valid dictionary");
                    return;
                };
                for (key, value) in values {
                    errors.at(key.as_str().into(), |errors| shape.check(value, errors));
                }
            }
            Self::Field => Schema::DEFINITION.check(value, errors),
            Self::Record(schema) => schema.check(value, errors),
            _ => {}
        }
    }
}

#[derive(Default)]
pub(super) struct StructureErrors {
    path: Vec<ManifestPath>,
    issues: Vec<ManifestIssue>,
    details: String,
}

impl StructureErrors {
    pub fn validate_unit(value: &Value) -> Result<(), InvalidManifest> {
        let mut errors = Self::default();
        Schema::UNIT.check(value, &mut errors);
        if errors.issues.is_empty() {
            Ok(())
        } else {
            Err(errors.finish(Schema::UNIT.name))
        }
    }

    pub fn at(&mut self, key: ManifestPath, f: impl FnOnce(&mut Self)) {
        self.path.push(key);
        f(self);
        self.path.pop();
    }

    pub fn record(&mut self, kind: &'static str, message: impl Into<String>) {
        let message = message.into();
        self.details.push('\n');
        for (index, step) in self.path.iter().enumerate() {
            if index != 0 {
                self.details.push('.');
            }
            match step {
                ManifestPath::Key(key) => self.details.push_str(key),
                ManifestPath::Index(index) => {
                    write!(&mut self.details, "{index}").expect("Write into a string")
                }
            }
        }
        write!(&mut self.details, "\n  {message} [type={kind}]").expect("Write into a string");
        self.issues.push(ManifestIssue::new(
            self.path.clone(),
            message,
            ErrorCode::GitRepoUnitManifestInvalid,
        ));
    }

    pub fn finish(self, model: &str) -> InvalidManifest {
        let count = self.issues.len();
        let plural = if count == 1 { "" } else { "s" };
        InvalidManifest {
            summary: format!(
                "{count} validation error{plural} for {model}{}",
                self.details
            ),
            issues: self.issues,
        }
    }
}
