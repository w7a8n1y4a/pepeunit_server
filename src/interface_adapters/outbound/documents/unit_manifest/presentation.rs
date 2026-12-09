use anyhow::{Context, Result};
use serde_json::{Map, Value};

use crate::entities::devices::{
    manifest::{Manifest, ManifestKey as Key},
    payload::{Declaration, Field, FieldKind, Fields},
    topics::Direction,
};

pub(super) struct DocumentationFields {
    pub env: Map<String, Value>,
    pub input: Map<String, Value>,
    pub output: Map<String, Value>,
}

impl DocumentationFields {
    pub fn from_document(document: Value) -> Result<Self> {
        let Value::Object(mut document) = document else {
            anyhow::bail!("Manifest must be a mapping");
        };
        Ok(Self {
            env: take_mapping(&mut document, Key::Env)?,
            input: take_mapping(&mut document, Key::Input)?,
            output: take_mapping(&mut document, Key::Output)?,
        })
    }

    pub fn resolve(mut self, reserved: &Self, manifest: &Manifest) -> Result<Self> {
        for (name, raw) in &mut self.env {
            let field = manifest
                .environment()
                .get(name)
                .context("Missing resolved environment field")?;
            Self::complete(raw, field, true, None)?;
        }
        for (direction, declared, reserved) in [
            (Direction::Input, &mut self.input, &reserved.input),
            (Direction::Output, &mut self.output, &reserved.output),
        ] {
            declared.extend(reserved.clone());
            for (name, raw) in declared {
                let field = manifest
                    .topics(direction)
                    .get(name)
                    .context("Missing resolved topic")?;
                Self::complete(raw, &field.field, false, Some(field))?;
            }
        }
        Ok(self)
    }

    pub fn topic(&self, direction: Direction, name: &str) -> Option<&Value> {
        match direction {
            Direction::Input => self.input.get(name),
            Direction::Output => self.output.get(name),
        }
    }

    pub(super) fn complete(
        raw: &mut Value,
        field: &Field,
        env: bool,
        topic: Option<&Declaration>,
    ) -> Result<()> {
        let raw = raw
            .as_object_mut()
            .context("Manifest declaration must be a mapping")?;
        set_default(raw, Key::Optional, Value::Bool(field.optional));
        set_default(raw, Key::Nullable, Value::Bool(field.nullable));
        if field.kind == FieldKind::Object && !env {
            set_default(raw, Key::Extra, Value::Bool(field.extra));
        }
        if let Some(topic) = topic {
            set_default(raw, Key::Codec, serde_json::to_value(topic.codec)?);
            if let Some(qos) = topic.qos {
                set_default(raw, Key::Qos, Value::from(qos));
            }
            if let Some(routing) = topic.routing {
                set_default(raw, Key::Routing, serde_json::to_value(routing)?);
            }
        }
        if let (Some(declarations), Some(fields)) = (mapping(raw, Key::Fields), &field.fields) {
            Self::nested(declarations, fields, env)?;
        }
        if let (Some(declaration), Some(items)) = (raw.get_mut(Key::Items.as_wire()), &field.items)
        {
            Self::complete(declaration, items, env, None)?;
        }
        if let (Some(declarations), Some(variants)) = (mapping(raw, Key::Variants), &field.variants)
        {
            for (name, declaration) in declarations {
                let fields = variants.get(name).context("Missing resolved variant")?;
                let declaration = declaration
                    .as_object_mut()
                    .context("Manifest variant must be a mapping")?;
                Self::nested(declaration, fields, env)?;
            }
        }
        if !env {
            for (key, limit) in [(Key::Min, &field.min), (Key::Max, &field.max)] {
                if let Some(limit) = limit {
                    set_default(raw, key, Value::Number(limit.clone()));
                }
            }
        }
        Ok(())
    }

    fn nested(declarations: &mut Map<String, Value>, fields: &Fields, env: bool) -> Result<()> {
        for (name, declaration) in declarations {
            let field = fields.get(name).context("Missing resolved nested field")?;
            Self::complete(declaration, field, env, None)?;
        }
        Ok(())
    }
}

fn take_mapping(document: &mut Map<String, Value>, key: Key) -> Result<Map<String, Value>> {
    match document.remove(key.as_wire()) {
        Some(Value::Object(values)) => Ok(values),
        None => Ok(Map::new()),
        _ => anyhow::bail!("Manifest section must be a mapping"),
    }
}

fn set_default(fields: &mut Map<String, Value>, key: Key, value: Value) {
    fields.entry(key.as_wire()).or_insert(value);
}

fn mapping(fields: &mut Map<String, Value>, key: Key) -> Option<&mut Map<String, Value>> {
    fields.get_mut(key.as_wire())?.as_object_mut()
}
