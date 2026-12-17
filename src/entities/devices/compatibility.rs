use std::collections::{BTreeMap, BTreeSet, HashSet};

use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{One, Signed, ToPrimitive, Zero};
use serde::Serialize;
use serde_json::Value;

use super::payload::{Declaration, Field, FieldKind, Fields, Routing};
use super::routing::{AffineConversion, UnitConversions, UnitPair};

type FieldMap<'a> = BTreeMap<&'a str, &'a Field>;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompatibilityIssue {
    Type,
    Nullable,
    Unit,
    Range,
    Length,
    RequiredField,
    ExtraField,
    Variant,
    Enum,
}

#[derive(Serialize)]
pub struct LinkCompatibility {
    pub compatible: bool,
    pub depends_on_value: bool,
    pub issue: Option<CompatibilityIssue>,
    pub path: Vec<String>,
}

struct Comparison<'a>(&'a UnitConversions);

impl CompatibilityIssue {
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Type => "type",
            Self::Nullable => "nullable",
            Self::Unit => "unit",
            Self::Range => "range",
            Self::Length => "length",
            Self::RequiredField => "required_field",
            Self::ExtraField => "extra_field",
            Self::Variant => "variant",
            Self::Enum => "enum",
        }
    }
}

impl LinkCompatibility {
    const VARIANTS: &str = "variants";
    const DATA: &str = "data";

    pub fn required_conversions(output: &Declaration, input: &Declaration) -> HashSet<UnitPair> {
        let mut pairs = HashSet::new();
        if output.routing == Some(Routing::SelectedLink) {
            if let Some(variants) = &output.field.variants {
                for fields in variants.values() {
                    if let Some(data) = fields.get(Self::DATA) {
                        UnitConversions::collect_pairs(Some(data), &input.field, &mut pairs);
                    }
                }
            } else if let Some(data) = output
                .field
                .fields
                .as_ref()
                .and_then(|fields| fields.get(Self::DATA))
            {
                UnitConversions::collect_pairs(Some(data), &input.field, &mut pairs);
            }
        } else {
            UnitConversions::collect_pairs(Some(&output.field), &input.field, &mut pairs);
        }
        pairs
    }

    pub fn compare(output: &Declaration, input: &Declaration, units: &UnitConversions) -> Self {
        let check = Comparison(units);
        if output.routing != Some(Routing::SelectedLink) {
            return check.field(&output.field, &input.field, Vec::new());
        }
        if let Some(variants) = &output.field.variants {
            return Self::combine(variants.iter().map(|(name, fields)| {
                check.routed(
                    Some(fields),
                    &input.field,
                    vec![Self::VARIANTS.into(), name.clone(), Self::DATA.into()],
                )
            }));
        }
        check.routed(
            output.field.fields.as_ref(),
            &input.field,
            vec![Self::DATA.into()],
        )
    }

    fn accepted() -> Self {
        Self {
            compatible: true,
            depends_on_value: false,
            issue: None,
            path: Vec::new(),
        }
    }

    fn contingent(path: Vec<String>) -> Self {
        Self {
            depends_on_value: true,
            path,
            ..Self::accepted()
        }
    }

    fn rejected(issue: CompatibilityIssue, path: Vec<String>) -> Self {
        Self {
            compatible: false,
            depends_on_value: false,
            issue: Some(issue),
            path,
        }
    }

    fn combine(results: impl IntoIterator<Item = Self>) -> Self {
        let mut first_contingent = None;
        for result in results {
            if !result.compatible {
                return result;
            }
            if result.depends_on_value && first_contingent.is_none() {
                first_contingent = Some(result);
            }
        }
        first_contingent.unwrap_or_else(Self::accepted)
    }
}

impl Comparison<'_> {
    fn routed(
        &self,
        fields: Option<&Fields>,
        input: &Field,
        path: Vec<String>,
    ) -> LinkCompatibility {
        let Some(data) = fields
            .and_then(|fields| fields.get(LinkCompatibility::DATA))
            .filter(|field| !field.optional)
        else {
            return LinkCompatibility::rejected(CompatibilityIssue::RequiredField, path);
        };
        self.field(data, input, path)
    }

    fn field(&self, source: &Field, target: &Field, path: Vec<String>) -> LinkCompatibility {
        use FieldKind as Kind;
        let (from, to) = (source.kind, target.kind);
        if from == Kind::Any || to == Kind::Any {
            if from == Kind::Bytes || to == Kind::Bytes {
                return LinkCompatibility::rejected(CompatibilityIssue::Type, path);
            }
            return if from == Kind::Any && to != Kind::Any {
                LinkCompatibility::contingent(path)
            } else {
                LinkCompatibility::accepted()
            };
        }
        if from != to || !matches!(from, Kind::Array | Kind::Object) {
            return match self.scalar(source, target) {
                Some(issue) => LinkCompatibility::rejected(issue, path),
                None => LinkCompatibility::accepted(),
            };
        }
        if source.nullable && !target.nullable {
            return LinkCompatibility::rejected(CompatibilityIssue::Nullable, path);
        }
        match from {
            Kind::Array => self.array(source, target, path),
            _ => self.object(source, target, path),
        }
    }

    fn array(&self, source: &Field, target: &Field, path: Vec<String>) -> LinkCompatibility {
        if source.min_items.unwrap_or(0) < target.min_items.unwrap_or(0) {
            return LinkCompatibility::rejected(
                CompatibilityIssue::Length,
                child(&path, "min_items"),
            );
        }
        if target
            .max_items
            .is_some_and(|max| source.max_items.is_none_or(|size| size > max))
        {
            return LinkCompatibility::rejected(
                CompatibilityIssue::Length,
                child(&path, "max_items"),
            );
        }
        if source.max_items == Some(0) {
            return LinkCompatibility::accepted();
        }
        match (&source.items, &target.items) {
            (Some(from), Some(to)) => self.field(from, to, child(&path, "items")),
            _ => LinkCompatibility::rejected(CompatibilityIssue::Type, child(&path, "items")),
        }
    }

    fn object(&self, source: &Field, target: &Field, path: Vec<String>) -> LinkCompatibility {
        if let Some(variants) = &source.variants {
            return LinkCompatibility::combine(
                variants
                    .keys()
                    .map(|name| self.variant(source, target, name, &path)),
            );
        }
        let Some(variants) = &target.variants else {
            return self.fields(
                fields(source.fields.as_ref()),
                fields(target.fields.as_ref()),
                source.extra,
                target.extra,
                &path,
            );
        };
        let selector_path = child(&path, Field::ACTION);
        let Some(selector) = source
            .fields
            .as_ref()
            .and_then(|fields| fields.get(Field::ACTION))
            .filter(|field| !field.optional)
        else {
            return LinkCompatibility::rejected(CompatibilityIssue::RequiredField, selector_path);
        };
        if selector.kind == FieldKind::Any {
            return if variants
                .keys()
                .any(|name| self.variant(source, target, name, &path).compatible)
            {
                LinkCompatibility::contingent(selector_path)
            } else {
                LinkCompatibility::rejected(CompatibilityIssue::Variant, selector_path)
            };
        }
        if selector.kind != FieldKind::String {
            return LinkCompatibility::rejected(CompatibilityIssue::Type, selector_path);
        }
        if selector.nullable {
            return LinkCompatibility::rejected(CompatibilityIssue::Nullable, selector_path);
        }
        let Some(names) = &selector.choices else {
            return LinkCompatibility::rejected(CompatibilityIssue::Variant, selector_path);
        };
        LinkCompatibility::combine(
            names
                .iter()
                .filter_map(Value::as_str)
                .map(|name| self.variant(source, target, name, &path)),
        )
    }

    fn variant(
        &self,
        source: &Field,
        target: &Field,
        action: &str,
        path: &[String],
    ) -> LinkCompatibility {
        let path = child(&child(path, LinkCompatibility::VARIANTS), action);
        let selector = Field {
            choices: Some(vec![Value::from(action)]),
            ..unrestricted(FieldKind::String)
        };
        let mut from = fields(source.object_fields(Some(action)));
        from.insert(Field::ACTION, &selector);
        let mut to = fields(target.fields.as_ref());
        if let Some(variants) = &target.variants {
            let Some(variant) = variants.get(action) else {
                return LinkCompatibility::rejected(CompatibilityIssue::Variant, path);
            };
            to = fields(Some(variant));
            to.insert(Field::ACTION, &selector);
        }
        self.fields(from, to, source.extra, target.extra, &path)
    }

    fn fields(
        &self,
        source: FieldMap<'_>,
        target: FieldMap<'_>,
        source_extra: bool,
        target_extra: bool,
        path: &[String],
    ) -> LinkCompatibility {
        if !target_extra {
            if let Some(name) = source.keys().find(|name| !target.contains_key(*name)) {
                return LinkCompatibility::rejected(
                    CompatibilityIssue::ExtraField,
                    child(path, name),
                );
            }
            if source_extra {
                return LinkCompatibility::rejected(
                    CompatibilityIssue::ExtraField,
                    child(path, "extra"),
                );
            }
        }
        let wildcard = unrestricted(FieldKind::Any);
        LinkCompatibility::combine(target.into_iter().map(|(name, target)| {
            let output = source.get(name).copied();
            let path = child(path, name);
            if !target.optional && output.is_none_or(|field| field.optional) {
                return LinkCompatibility::rejected(CompatibilityIssue::RequiredField, path);
            }
            match output {
                Some(output) => self.field(output, target, path),
                None if source_extra => self.field(&wildcard, target, path),
                None => LinkCompatibility::accepted(),
            }
        }))
    }

    fn scalar(&self, source: &Field, target: &Field) -> Option<CompatibilityIssue> {
        use FieldKind as Kind;
        let supported = match source.kind {
            Kind::Bool => matches!(target.kind, Kind::Bool | Kind::Int | Kind::Float),
            Kind::Int | Kind::Float => matches!(
                target.kind,
                Kind::Bool | Kind::Int | Kind::Float | Kind::String
            ),
            Kind::String => target.kind == Kind::String,
            Kind::Bytes => target.kind == Kind::Bytes,
            _ => false,
        };
        if !supported {
            return Some(CompatibilityIssue::Type);
        }
        if source.nullable && !target.nullable {
            return Some(CompatibilityIssue::Nullable);
        }
        if target.kind.numeric() {
            return self.numeric(source, target);
        }
        if let Some(allowed) = &target.choices {
            if target.kind == Kind::Bool
                && !bool_values(source)
                    .iter()
                    .all(|value| allowed.contains(&Value::Bool(*value)))
            {
                return Some(CompatibilityIssue::Enum);
            }
            if source.kind == Kind::String
                && target.kind == Kind::String
                && source.choices.as_ref().is_none_or(|choices| {
                    choices
                        .iter()
                        .any(|value| !value.is_null() && !allowed.contains(value))
                })
            {
                return Some(CompatibilityIssue::Enum);
            }
        }
        None
    }

    fn numeric(&self, source: &Field, target: &Field) -> Option<CompatibilityIssue> {
        let source_unit = if source.kind == FieldKind::Bool {
            target.unit.as_deref()
        } else {
            source.unit.as_deref()
        };
        let identity = AffineConversion {
            scale: BigRational::one(),
            offset: BigRational::zero(),
        };
        let conversion = match (source_unit, target.unit.as_deref()) {
            (None, None) => &identity,
            (Some(from), Some(to)) => match self.0.get(from, to) {
                Some(item) => item,
                None => return Some(CompatibilityIssue::Unit),
            },
            _ => return Some(CompatibilityIssue::Unit),
        };
        let (mut low, mut high) = bounds(source)?;
        if conversion.scale.is_negative() {
            std::mem::swap(&mut low, &mut high);
        }
        let convert = |value: BigRational| {
            let value = value * &conversion.scale + &conversion.offset;
            if target.kind != FieldKind::Int {
                return value;
            }
            let half = BigRational::new(1.into(), 2.into());
            let value = if value.is_negative() {
                value - half
            } else {
                value + half
            };
            BigRational::from_integer(value.to_integer())
        };
        let (lower, upper) = (low.map(convert), high.map(convert));
        let min = target
            .min
            .as_ref()
            .and_then(|value| UnitConversions::decimal(value).ok());
        let max = target
            .max
            .as_ref()
            .and_then(|value| UnitConversions::decimal(value).ok());
        if min.is_some_and(|min| lower.as_ref().is_none_or(|bound| *bound < min))
            || max.is_some_and(|max| upper.as_ref().is_none_or(|bound| *bound > max))
        {
            return Some(CompatibilityIssue::Range);
        }
        let Some(choices) = &target.choices else {
            return None;
        };
        let choices = choices
            .iter()
            .filter_map(|value| UnitConversions::rational(value).ok())
            .collect::<BTreeSet<_>>();
        let covered = numeric_enum_covers(source, target.kind, (lower, upper), &choices, convert);
        (!covered).then_some(CompatibilityIssue::Enum)
    }
}

fn child(path: &[String], field: &str) -> Vec<String> {
    let mut result = path.to_vec();
    result.push(field.into());
    result
}

fn fields(fields: Option<&Fields>) -> FieldMap<'_> {
    fields
        .into_iter()
        .flat_map(|fields| fields.iter())
        .map(|(name, field)| (name.as_str(), field))
        .collect()
}

fn unrestricted(kind: FieldKind) -> Field {
    Field {
        kind,
        nullable: false,
        optional: false,
        extra: false,
        secret: false,
        unit: None,
        format: None,
        min: None,
        max: None,
        min_items: None,
        max_items: None,
        max_bytes: None,
        max_length: None,
        choices: None,
        default: None,
        fields: None,
        variants: None,
        items: None,
    }
}

fn bounds(field: &Field) -> Option<(Option<BigRational>, Option<BigRational>)> {
    if let Some(choices) = &field.choices {
        let values = choices
            .iter()
            .filter_map(|value| UnitConversions::rational(value).ok())
            .collect::<BTreeSet<_>>();
        return Some((Some(values.first()?.clone()), Some(values.last()?.clone())));
    }
    if field.kind == FieldKind::Bool {
        return Some((Some(BigRational::zero()), Some(BigRational::one())));
    }
    Some((
        field
            .min
            .as_ref()
            .and_then(|number| UnitConversions::decimal(number).ok()),
        field
            .max
            .as_ref()
            .and_then(|number| UnitConversions::decimal(number).ok()),
    ))
}

fn bool_values(field: &Field) -> Vec<bool> {
    if let Some(choices) = &field.choices {
        return choices
            .iter()
            .filter_map(|value| UnitConversions::rational(value).ok())
            .map(|value| !value.is_zero())
            .collect();
    }
    let (min, max) = bounds(field).unwrap_or_default();
    let zero = min.as_ref().is_none_or(|value| !value.is_positive())
        && max.as_ref().is_none_or(|value| !value.is_negative());
    let nonzero =
        min.is_none_or(|value| !value.is_zero()) || max.is_none_or(|value| !value.is_zero());
    [(zero, false), (nonzero, true)]
        .into_iter()
        .filter_map(|(exists, value)| exists.then_some(value))
        .collect()
}

fn numeric_enum_covers(
    source: &Field,
    target: FieldKind,
    (lower, upper): (Option<BigRational>, Option<BigRational>),
    allowed: &BTreeSet<BigRational>,
    convert: impl Fn(BigRational) -> BigRational,
) -> bool {
    if let Some(choices) = &source.choices {
        return choices
            .iter()
            .filter_map(|value| UnitConversions::rational(value).ok())
            .map(&convert)
            .all(|value| allowed.contains(&value));
    }
    let (Some(lower), Some(upper)) = (lower, upper) else {
        return false;
    };
    if source.kind == FieldKind::Bool {
        return allowed.contains(&lower) && allowed.contains(&upper);
    }
    if lower == upper {
        return allowed.contains(&lower);
    }
    if target == FieldKind::Int {
        let covered = allowed
            .iter()
            .filter(|value| lower <= **value && **value <= upper)
            .count();
        if BigInt::from(covered) == (&upper - &lower).to_integer() + 1 {
            return true;
        }
    }
    let (Some(low), Some(high)) = bounds(source).unwrap_or_default() else {
        return false;
    };
    if source.kind != FieldKind::Int {
        return false;
    }
    let (Some(low), Some(high)) = (low.to_i64(), high.to_i64()) else {
        return false;
    };
    if i128::from(high) - i128::from(low) + 1 > allowed.len() as i128 {
        return false;
    }
    (low..=high).all(|value| allowed.contains(&convert(BigRational::from_integer(value.into()))))
}
