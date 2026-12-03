use std::collections::{HashMap, HashSet};

use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{ToPrimitive, Zero};
use serde_json::{Number, Value};

use super::payload::{Field, FieldKind, Fields, Payload, Rejection};

pub type UnitPair = (String, String);

pub struct AffineConversion {
    pub scale: BigRational,
    pub offset: BigRational,
}

#[derive(Default)]
pub struct UnitConversions {
    coefficients: HashMap<String, HashMap<String, AffineConversion>>,
}

impl UnitConversions {
    pub(super) fn get(&self, source: &str, target: &str) -> Option<&AffineConversion> {
        self.coefficients.get(source)?.get(target)
    }

    pub fn new(conversions: impl IntoIterator<Item = (UnitPair, AffineConversion)>) -> Self {
        let mut coefficients = HashMap::<_, HashMap<_, _>>::new();
        for ((source, target), conversion) in conversions {
            coefficients
                .entry(source)
                .or_default()
                .insert(target, conversion);
        }
        Self { coefficients }
    }

    pub fn collect_pairs(source: Option<&Field>, target: &Field, pairs: &mut HashSet<UnitPair>) {
        let from = source.map_or(FieldKind::Any, |field| field.kind);
        let dynamic = from == FieldKind::Any;
        if target.kind.numeric() {
            if dynamic || from == FieldKind::Bool || from.numeric() {
                let (from, to) = Self::numeric_unit_pair(source, target);
                if let (Some(from), Some(to)) = (from, to) {
                    pairs.insert((from.to_owned(), to.to_owned()));
                }
            }
            return;
        }
        if !dynamic && from != target.kind {
            return;
        }
        match target.kind {
            FieldKind::Array => {
                if let Some(target) = target.items.as_deref() {
                    Self::collect_pairs(
                        source.and_then(|field| field.items.as_deref()),
                        target,
                        pairs,
                    );
                }
            }
            FieldKind::Object => {
                let variants = source
                    .and_then(|source| source.variants.as_ref())
                    .or(target.variants.as_ref());
                match variants {
                    Some(variants) => {
                        for action in variants.keys() {
                            Self::collect_field_pairs(source, target, Some(action), pairs);
                        }
                    }
                    None => Self::collect_field_pairs(source, target, None, pairs),
                }
            }
            _ => {}
        }
    }

    fn collect_field_pairs(
        source: Option<&Field>,
        target: &Field,
        action: Option<&str>,
        pairs: &mut HashSet<UnitPair>,
    ) {
        let source = source.and_then(|field| field.object_fields(action));
        for (name, declaration) in target.object_fields(action).into_iter().flatten() {
            Self::collect_pairs(
                source.and_then(|fields| fields.get(name)),
                declaration,
                pairs,
            );
        }
    }

    pub fn convert(
        &self,
        value: &Payload,
        source: &Field,
        target: &Field,
    ) -> Result<Payload, Rejection> {
        match value {
            Payload::Json(value) => self
                .convert_json(value, Some(source), target)
                .map(Payload::Json),
            Payload::Text(text) if matches!(target.kind, FieldKind::String | FieldKind::Any) => {
                Ok(Payload::Text(text.clone()))
            }
            Payload::Raw(bytes) if target.kind == FieldKind::Bytes => {
                Ok(Payload::Raw(bytes.clone()))
            }
            _ => Err(Self::unsupported(source.kind, target.kind)),
        }
    }

    pub fn convert_json(
        &self,
        value: &Value,
        source: Option<&Field>,
        target: &Field,
    ) -> Result<Value, Rejection> {
        if value.is_null() {
            return Ok(Value::Null);
        }
        let from = match source.map(|field| field.kind) {
            None | Some(FieldKind::Any) => Self::kind_of(value),
            Some(kind) => kind,
        };
        let to = target.kind;
        match (from, to, value) {
            (_, FieldKind::Any, _) => Ok(value.clone()),
            (_, to, _) if to.numeric() && (from.numeric() || from == FieldKind::Bool) => self
                .convert_number(value, source, target)
                .map(Value::Number),
            (from, FieldKind::Bool, _) if from.numeric() => {
                Ok(Value::Bool(!Self::rational(value)?.is_zero()))
            }
            (from, FieldKind::String, Value::Number(number)) if from.numeric() => {
                let raw = number.as_str();
                let text = if raw.contains(['e', 'E']) {
                    number
                        .as_f64()
                        .ok_or_else(|| Rejection("number overflows float64".into()))?
                        .to_string()
                } else {
                    raw.to_owned()
                };
                Ok(Value::String(text))
            }
            (FieldKind::Object, FieldKind::Object, Value::Object(object)) => {
                let action = object.get(Field::ACTION).and_then(Value::as_str);
                let from = source.and_then(|field| field.object_fields(action));
                let mut converted = object.clone();
                for (name, declaration) in target.object_fields(action).into_iter().flatten() {
                    if let Some(child) = object.get(name) {
                        let child = self
                            .convert_json(
                                child,
                                from.and_then(|fields| fields.get(name)),
                                declaration,
                            )
                            .map_err(|reason| Rejection::field(name, reason))?;
                        converted.insert(name.clone(), child);
                    }
                }
                Ok(Value::Object(converted))
            }
            (FieldKind::Array, FieldKind::Array, Value::Array(items)) => {
                let from = source.and_then(|field| field.items.as_deref());
                let target = target
                    .items
                    .as_deref()
                    .ok_or_else(|| Rejection("invalid array items schema".into()))?;
                let converted = items
                    .iter()
                    .enumerate()
                    .map(|(index, value)| {
                        self.convert_json(value, from, target)
                            .map_err(|reason| Rejection::item(index, reason))
                    })
                    .collect::<Result<_, _>>()?;
                Ok(Value::Array(converted))
            }
            _ if from == to => Ok(value.clone()),
            _ => Err(Self::unsupported(from, to)),
        }
    }

    fn convert_number(
        &self,
        value: &Value,
        source: Option<&Field>,
        target: &Field,
    ) -> Result<Number, Rejection> {
        let pair = Self::numeric_unit_pair(source, target);
        if target.kind == FieldKind::Int
            && pair == (None, None)
            && let Some(number) = value.as_i64()
        {
            return Ok(Number::from(number));
        }
        let mut value = Self::rational(value)?;
        if pair != (None, None) {
            let conversion = pair
                .0
                .and_then(|from| self.coefficients.get(from))
                .and_then(|targets| targets.get(pair.1?))
                .ok_or_else(|| {
                    Rejection(format!(
                        "cannot convert UCUM units {:?} to {:?}",
                        pair.0.unwrap_or_default(),
                        pair.1.unwrap_or_default()
                    ))
                })?;
            value = value * &conversion.scale + &conversion.offset;
        }
        if target.kind == FieldKind::Int {
            return value
                .round()
                .to_integer()
                .to_i64()
                .map(Number::from)
                .ok_or_else(|| Rejection("number overflows int64".into()));
        }
        let converted = value
            .to_f64()
            .filter(|value| value.is_finite())
            .ok_or_else(|| Rejection("number overflows float64".into()))?;
        Payload::format_float(converted)
            .parse()
            .map_err(|_| Rejection("number overflows float64".into()))
    }

    fn numeric_unit_pair<'a>(
        source: Option<&'a Field>,
        target: &'a Field,
    ) -> (Option<&'a str>, Option<&'a str>) {
        let to = target.unit.as_deref();
        let from = match source {
            None
            | Some(Field {
                kind: FieldKind::Any | FieldKind::Bool,
                ..
            }) => to,
            Some(field) => field.unit.as_deref(),
        };
        (from, to)
    }

    fn kind_of(value: &Value) -> FieldKind {
        match value {
            Value::Null => FieldKind::Any,
            Value::Bool(_) => FieldKind::Bool,
            Value::Number(number) if Payload::float_number(number) => FieldKind::Float,
            Value::Number(_) => FieldKind::Int,
            Value::String(_) => FieldKind::String,
            Value::Array(_) => FieldKind::Array,
            Value::Object(_) => FieldKind::Object,
        }
    }

    pub(super) fn rational(value: &Value) -> Result<BigRational, Rejection> {
        match value {
            Value::Bool(value) => Ok(BigRational::from_integer(BigInt::from(i32::from(*value)))),
            Value::Number(number) => Self::decimal(number),
            _ => Err(Rejection("invalid numeric value".into())),
        }
    }

    pub(super) fn decimal(number: &Number) -> Result<BigRational, Rejection> {
        let raw = number.as_str();
        let (mantissa, exponent) = raw.split_once(['e', 'E']).unwrap_or((raw, "0"));
        let exponent = exponent
            .parse::<i32>()
            .map_err(|_| Rejection("invalid numeric value".into()))?;
        let (integer, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let numerator = format!("{integer}{fraction}")
            .parse::<BigInt>()
            .map_err(|_| Rejection("invalid numeric value".into()))?;
        let scale = exponent - fraction.len() as i32;
        let factor = BigInt::from(10).pow(scale.unsigned_abs());
        if scale >= 0 {
            Ok(BigRational::from_integer(numerator * factor))
        } else {
            Ok(BigRational::new(numerator, factor))
        }
    }

    fn unsupported(from: FieldKind, to: FieldKind) -> Rejection {
        Rejection(format!("cannot convert {} to {}", from.name(), to.name()))
    }
}

pub struct SelectedLink;

impl SelectedLink {
    pub const INPUT: &str = "input_uuid";
    pub const DATA: &str = "data";

    pub fn data_field<'a>(source: &'a Field, action: Option<&str>) -> Option<&'a Field> {
        source.object_fields(action)?.get(Self::DATA)
    }

    pub fn fields(source: &Field) -> impl Iterator<Item = &Field> {
        let ordinary = source.fields.iter();
        let variant = source
            .variants
            .iter()
            .flat_map(|variants| variants.values());
        ordinary
            .chain(variant)
            .filter_map(|fields: &Fields| fields.get(Self::DATA))
    }
}
