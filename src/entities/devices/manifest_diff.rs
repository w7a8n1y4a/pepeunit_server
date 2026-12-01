use std::collections::BTreeSet;

use serde::Serialize;
use serde_json::Value;

use super::{
    literal::ManifestLiteral,
    manifest::Manifest,
    payload::{Declaration, Field, FieldKind, Fields},
    topics::Direction,
};

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SchemaWarningKind {
    Added,
    Removed,
    Changed,
    TypeChanged,
}

#[derive(Serialize)]
pub struct SchemaWarning {
    pub kind: SchemaWarningKind,
    pub path: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub before_type: Option<FieldKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub after_type: Option<FieldKind>,
}

#[derive(Clone, Copy)]
struct ContractField<'a> {
    field: &'a Field,
    transport: Option<&'a Declaration>,
}

struct ManifestDiff(Vec<SchemaWarning>);

impl SchemaWarning {
    pub fn compare(before: &Manifest, after: &Manifest) -> Vec<Self> {
        let mut diff = ManifestDiff(Vec::new());
        for (direction, key) in [(Direction::Input, "input"), (Direction::Output, "output")] {
            let before_topics = before.topics(direction);
            let after_topics = after.topics(direction);
            let names: BTreeSet<_> = before_topics.keys().chain(after_topics.keys()).collect();
            for name in names {
                let path = vec![key.into(), name.clone()];
                match (before_topics.get(name), after_topics.get(name)) {
                    (Some(old), Some(new)) => {
                        diff.field(ContractField::topic(old), ContractField::topic(new), &path)
                    }
                    (Some(_), None) => diff.push(SchemaWarningKind::Removed, path),
                    _ => {}
                }
            }
        }
        let names = before
            .environment()
            .keys()
            .chain(after.environment().keys())
            .collect::<BTreeSet<_>>();
        for name in names {
            let path = vec!["env".into(), name.clone()];
            match (
                before.environment().get(name),
                after.environment().get(name),
            ) {
                (Some(old), Some(new)) => diff.field(
                    ContractField::nested(old),
                    ContractField::nested(new),
                    &path,
                ),
                (Some(_), None) => diff.push(SchemaWarningKind::Removed, path),
                _ => {}
            }
        }
        let required = after
            .environment()
            .iter()
            .filter(|(name, field)| {
                !before.environment().contains_key(*name)
                    && !field.optional
                    && field.default.is_none()
            })
            .map(|(name, _)| name)
            .collect::<BTreeSet<_>>();
        for name in required {
            diff.push(SchemaWarningKind::Added, vec!["env".into(), name.clone()]);
        }
        diff.0
    }
}

impl<'a> ContractField<'a> {
    fn topic(declaration: &'a Declaration) -> Self {
        Self {
            field: &declaration.field,
            transport: Some(declaration),
        }
    }

    fn nested(field: &'a Field) -> Self {
        Self {
            field,
            transport: None,
        }
    }
}

impl ManifestDiff {
    fn push(&mut self, kind: SchemaWarningKind, path: Vec<String>) {
        self.0.push(SchemaWarning {
            kind,
            path,
            before_type: None,
            after_type: None,
        });
    }

    fn field(&mut self, before: ContractField<'_>, after: ContractField<'_>, path: &[String]) {
        let (old, new) = (before.field, after.field);
        if old.kind != new.kind {
            self.0.push(SchemaWarning {
                kind: SchemaWarningKind::TypeChanged,
                path: child(path, "type"),
                before_type: Some(old.kind),
                after_type: Some(new.kind),
            });
            return;
        }
        let old_wire = before.transport;
        let new_wire = after.transport;
        for (key, changed) in [
            ("optional", old.optional != new.optional),
            ("nullable", old.nullable != new.nullable),
            ("extra", old.extra != new.extra),
            (
                "codec",
                old_wire.map(|decl| decl.codec) != new_wire.map(|decl| decl.codec),
            ),
            (
                "qos",
                old_wire.and_then(|decl| decl.qos) != new_wire.and_then(|decl| decl.qos),
            ),
            (
                "routing",
                old_wire.and_then(|decl| decl.routing) != new_wire.and_then(|decl| decl.routing),
            ),
            ("unit", old.unit != new.unit),
            ("min", !same_number(old.min.as_ref(), new.min.as_ref())),
            ("max", !same_number(old.max.as_ref(), new.max.as_ref())),
            (
                "min_items",
                old.min_items.unwrap_or_default() != new.min_items.unwrap_or_default(),
            ),
            ("max_items", old.max_items != new.max_items),
            ("max_bytes", old.max_bytes != new.max_bytes),
            ("max_length", old.max_length != new.max_length),
            ("format", old.format != new.format),
            (
                "enum",
                !same_choices(old.choices.as_deref(), new.choices.as_deref()),
            ),
            (
                "default",
                !same_literal(old.default.as_ref(), new.default.as_ref()),
            ),
        ] {
            if changed {
                self.push(SchemaWarningKind::Changed, child(path, key));
            }
        }
        if let (Some(old), Some(new)) = (&old.items, &new.items) {
            self.field(
                ContractField::nested(old),
                ContractField::nested(new),
                &child(path, "items"),
            );
        }
        if old.kind == FieldKind::Object {
            self.fields(
                old.fields.as_ref(),
                new.fields.as_ref(),
                &child(path, "fields"),
            );
            let old_variants = old.variants.as_ref();
            let new_variants = new.variants.as_ref();
            let names = old_variants
                .into_iter()
                .chain(new_variants)
                .flat_map(|variants| variants.keys())
                .collect::<BTreeSet<_>>();
            let variants = child(path, "variants");
            for name in names {
                let path = child(&variants, name);
                match (
                    old_variants.and_then(|fields| fields.get(name)),
                    new_variants.and_then(|fields| fields.get(name)),
                ) {
                    (Some(old), Some(new)) => self.fields(Some(old), Some(new), &path),
                    (Some(_), None) => self.push(SchemaWarningKind::Removed, path),
                    (None, Some(_)) => self.push(SchemaWarningKind::Added, path),
                    (None, None) => {}
                }
            }
        }
    }

    fn fields(&mut self, before: Option<&Fields>, after: Option<&Fields>, path: &[String]) {
        let names = before
            .into_iter()
            .chain(after)
            .flat_map(|fields| fields.keys())
            .collect::<BTreeSet<_>>();
        for name in names {
            let path = child(path, name);
            match (
                before.and_then(|fields| fields.get(name)),
                after.and_then(|fields| fields.get(name)),
            ) {
                (Some(old), Some(new)) => self.field(
                    ContractField::nested(old),
                    ContractField::nested(new),
                    &path,
                ),
                (Some(_), None) => self.push(SchemaWarningKind::Removed, path),
                (None, Some(_)) => self.push(SchemaWarningKind::Added, path),
                (None, None) => {}
            }
        }
    }
}

fn child(path: &[String], key: &str) -> Vec<String> {
    path.iter().cloned().chain([key.into()]).collect()
}

fn same_literal(before: Option<&Value>, after: Option<&Value>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => ManifestLiteral::equivalent(before, after),
        (None, None) => true,
        _ => false,
    }
}

fn same_number(before: Option<&serde_json::Number>, after: Option<&serde_json::Number>) -> bool {
    let before = before.cloned().map(Value::Number);
    let after = after.cloned().map(Value::Number);
    same_literal(before.as_ref(), after.as_ref())
}

fn same_choices(before: Option<&[Value]>, after: Option<&[Value]>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => {
            [(before, after), (after, before)]
                .into_iter()
                .all(|(source, target)| {
                    source.iter().all(|item| {
                        target
                            .iter()
                            .any(|other| ManifestLiteral::equivalent(item, other))
                    })
                })
        }
        (None, None) => true,
        _ => false,
    }
}
