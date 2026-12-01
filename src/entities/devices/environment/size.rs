use num_bigint::BigUint;
use num_rational::BigRational;
use num_traits::{One, Signed, ToPrimitive};
use serde_json::Value;
use uuid::Uuid;

use super::DeviceEnvironment;
use crate::entities::devices::{
    literal::ManifestLiteral,
    payload::{Field, FieldKind, Fields, Payload, StringFormat},
};

pub struct EnvironmentSize;

impl EnvironmentSize {
    pub fn value(field: &Field) -> Option<BigUint> {
        Self::field(field, false)
    }

    fn field(field: &Field, nested: bool) -> Option<BigUint> {
        let size = if let Some(values) = &field.choices {
            Self::choices(field.kind, values, nested)
        } else {
            match field.kind {
                FieldKind::Int | FieldKind::Float => Self::number(field),
                FieldKind::String => Self::string(field, nested),
                FieldKind::Array => Self::array(field, nested),
                FieldKind::Object => Self::object(field, nested),
                _ => None,
            }
        };
        if field.nullable {
            return size
                .into_iter()
                .chain([BigUint::from(Self::literal(&Value::Null, nested))])
                .max();
        }
        size
    }

    fn literal(value: &Value, nested: bool) -> usize {
        if nested {
            DeviceEnvironment::escaped(value)
        } else {
            DeviceEnvironment::value(value)
        }
        .chars()
        .count()
    }

    fn choices(kind: FieldKind, values: &[Value], nested: bool) -> Option<BigUint> {
        let mut largest = values
            .iter()
            .map(|value| Self::literal(value, nested))
            .max()?;
        if kind == FieldKind::Float {
            for value in values {
                let number = ManifestLiteral::number(value)?;
                if let Some(rounded) = number.to_f64()
                    && BigRational::from_float(rounded).as_ref() == Some(&number)
                {
                    largest = largest.max(Payload::format_float(rounded).len());
                }
                if number.is_integer() {
                    largest = largest.max(number.to_integer().to_string().len());
                }
                if !number.is_positive() && !number.is_negative() {
                    largest = largest.max(Payload::format_float(-0.0).len());
                }
            }
        }
        Some(BigUint::from(largest))
    }

    fn number(field: &Field) -> Option<BigUint> {
        let min = ManifestLiteral::number(&Value::Number(field.min.clone()?))?;
        let max = ManifestLiteral::number(&Value::Number(field.max.clone()?))?;
        let low = min.ceil().to_integer();
        let high = max.floor().to_integer();
        let integers = (low <= high).then(|| low.to_string().len().max(high.to_string().len()));
        let float = (field.kind == FieldKind::Float)
            .then(|| FloatSize::maximum(&min, &max))
            .flatten();
        integers.into_iter().chain(float).max().map(BigUint::from)
    }

    fn string(field: &Field, nested: bool) -> Option<BigUint> {
        let limit = field.max_length?;
        if matches!(field.format, Some(StringFormat::Uuid)) {
            let uuid = Uuid::nil();
            return [
                uuid.to_string(),
                uuid.simple().to_string(),
                uuid.urn().to_string(),
                uuid.braced().to_string(),
            ]
            .into_iter()
            .filter(|text| text.len() as u64 <= limit)
            .map(|text| Self::literal(&Value::String(text), nested))
            .max()
            .map(BigUint::from);
        }
        if limit == 0 {
            return Some(BigUint::from(Self::literal(&Value::from(""), nested)));
        }
        let first = Self::literal(&Value::from("\0"), nested);
        let following = Self::literal(&Value::from("\0\0"), nested) - first;
        Some(BigUint::from(limit - 1) * following + first)
    }

    fn array(field: &Field, nested: bool) -> Option<BigUint> {
        let empty = Self::literal(&Value::Array(Vec::new()), nested);
        let count = field.max_items?;
        if count == 0 {
            return Some(BigUint::from(empty));
        }
        match Self::field(field.items.as_deref()?, true) {
            Some(item) => Some(BigUint::from(count) * (item + 1_u8) + empty - 1_u8),
            None if field.min_items.unwrap_or_default() == 0 => Some(BigUint::from(empty)),
            None => None,
        }
    }

    fn object(field: &Field, nested: bool) -> Option<BigUint> {
        let empty = Self::literal(&Value::Object(Default::default()), nested);
        if let Some(variants) = &field.variants {
            variants
                .iter()
                .filter_map(|(action, fields)| {
                    Self::object_fields(Some(fields), empty, Some(action))
                })
                .max()
        } else {
            Self::object_fields(field.fields.as_ref(), empty, None)
        }
    }

    fn object_fields(
        fields: Option<&Fields>,
        empty: usize,
        action: Option<&str>,
    ) -> Option<BigUint> {
        let mut lengths = Vec::new();
        if let Some(action) = action {
            lengths.push(BigUint::from(
                Self::literal(&Value::from(Field::ACTION), true)
                    + 1
                    + Self::literal(&Value::from(action), true),
            ));
        }
        for (name, field) in fields.into_iter().flatten() {
            match Self::field(field, true) {
                Some(size) => {
                    lengths.push(size + Self::literal(&Value::from(name.as_str()), true) + 1_u8)
                }
                None if !field.optional => return None,
                None => {}
            }
        }
        let separators = lengths.len().saturating_sub(1);
        Some(lengths.into_iter().sum::<BigUint>() + empty + separators)
    }
}

struct FloatSize;

impl FloatSize {
    const FRACTION_BITS: u32 = f64::MANTISSA_DIGITS - 1;
    const MAX_SIGNIFICANT_DIGITS: usize = (f64::DIGITS + 2) as usize;
    const MAX_POSITIVE_CHARS: usize = 23;
    const DIRECT_MEASUREMENT_LIMIT: u64 = 16;
    const FIXED_EXPONENTS: std::ops::Range<i32> = -4..16;

    fn maximum(min: &BigRational, max: &BigRational) -> Option<usize> {
        let zero = (!min.is_positive() && !max.is_negative()).then_some(4);
        zero.into_iter()
            .chain(Self::positive(min, max))
            .chain(Self::positive(&-max, &-min).map(|size| size + 1))
            .max()
    }

    fn positive(min: &BigRational, max: &BigRational) -> Option<usize> {
        let smallest = BigRational::from_float(f64::from_bits(1))?;
        let largest = BigRational::from_float(f64::MAX)?;
        let min = min.max(&smallest);
        let max = max.min(&largest);
        if min > max {
            return None;
        }
        let mut first = min.to_f64()?;
        let mut last = max.to_f64()?;
        if BigRational::from_float(first).as_ref()? < min {
            first = first.next_up();
        }
        if BigRational::from_float(last).as_ref()? > max {
            last = last.next_down();
        }
        let mut start = first.to_bits();
        let stop = last.to_bits();
        if start > stop {
            return None;
        }
        let mut maximum = 0;
        while start <= stop {
            let value = f64::from_bits(start);
            let rendered = Payload::format_float(value);
            let exponent = Self::exponent(&rendered);
            let next_decimal = Self::decimal_boundary(exponent + 1).to_bits();
            let next_binary = ((start >> Self::FRACTION_BITS) + 1) << Self::FRACTION_BITS;
            let end = stop.min(next_decimal - 1).min(next_binary - 1);
            if start == Self::decimal_boundary(exponent).to_bits()
                || start.is_multiple_of(1 << Self::FRACTION_BITS)
                || start > end
            {
                maximum = maximum.max(rendered.len());
                start += 1;
                continue;
            }
            let measured = if end - start < Self::DIRECT_MEASUREMENT_LIMIT {
                (start..=end)
                    .map(|bits| Payload::format_float(f64::from_bits(bits)).len())
                    .max()
                    .unwrap_or_default()
            } else {
                Self::representation_length(exponent, Self::maximum_digits(start, end, exponent)?)
            };
            maximum = maximum.max(measured);
            if maximum == Self::MAX_POSITIVE_CHARS {
                break;
            }
            start = end + 1;
        }
        Some(maximum)
    }

    fn exponent(text: &str) -> i32 {
        if let Some((_, exponent)) = text.split_once('e') {
            return exponent.parse().unwrap_or_default();
        }
        let (integer, fraction) = text.split_once('.').unwrap_or((text, ""));
        if integer == "0" {
            -(fraction.bytes().take_while(|digit| *digit == b'0').count() as i32) - 1
        } else {
            integer.len() as i32 - 1
        }
    }

    fn decimal_boundary(exponent: i32) -> f64 {
        format!("1e{exponent}").parse().unwrap_or(f64::INFINITY)
    }

    fn maximum_digits(start: u64, end: u64, exponent: i32) -> Option<usize> {
        let first = f64::from_bits(start);
        let last = f64::from_bits(end);
        let spacing = BigRational::from_float(first.next_up() - first)?;
        let left_edge = (BigRational::from_float(first.next_down())?
            + BigRational::from_float(first)?)
            / num_bigint::BigInt::from(2);
        let right_edge = BigRational::from_float(last)? + &spacing / num_bigint::BigInt::from(2);
        let ten = BigRational::from_integer(10.into());
        let population = num_bigint::BigInt::from(end - start + 1);
        for digits in (1..Self::MAX_SIGNIFICANT_DIGITS).rev() {
            let grid = ten.pow(exponent - digits as i32 + 1);
            if grid <= spacing {
                continue;
            }
            let left = &left_edge / &grid;
            let right = &right_edge / &grid;
            let first_point =
                left.ceil().to_integer() + u8::from(left.is_integer() && !start.is_multiple_of(2));
            let last_point =
                right.floor().to_integer() - u8::from(right.is_integer() && !end.is_multiple_of(2));
            if last_point - first_point + num_bigint::BigInt::one() < population {
                return Some(digits + 1);
            }
        }
        Some(1)
    }

    fn representation_length(exponent: i32, digits: usize) -> usize {
        if !Self::FIXED_EXPONENTS.contains(&exponent) {
            digits + usize::from(digits > 1) + 2 + exponent.unsigned_abs().to_string().len().max(2)
        } else if exponent < 0 {
            digits + 1 + exponent.unsigned_abs() as usize
        } else {
            (exponent as usize + 3).max(digits + 1)
        }
    }
}
