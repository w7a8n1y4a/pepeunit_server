use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{One, Zero};

use super::{AtomicUnit, UcumRegistry};

pub(super) struct Expression<'a> {
    registry: &'a UcumRegistry,
    remaining: &'a str,
    syntax_only: bool,
}

pub(super) struct NormalizedUnit {
    pub dimensions: Vec<i32>,
    pub scale: BigRational,
    pub offset: BigRational,
    fractional_magnitude: bool,
}

enum Operand<'a> {
    Unit(NormalizedUnit),
    Annotation(&'a str),
    Syntax,
}

struct Term<'a> {
    value: Option<Operand<'a>>,
    reciprocal: bool,
    divide: bool,
}

impl<'a> Expression<'a> {
    const MAX_EXPONENT: u32 = 1024;

    pub fn eval(registry: &'a UcumRegistry, code: &'a str) -> Option<NormalizedUnit> {
        let mut parser = Self {
            registry,
            remaining: code,
            syntax_only: false,
        };
        match parser.parse()? {
            Operand::Unit(unit) => Some(unit),
            Operand::Annotation(text) => parser.annotated_unit(text),
            Operand::Syntax => None,
        }
    }

    pub fn valid(registry: &'a UcumRegistry, code: &'a str) -> bool {
        Self {
            registry,
            remaining: code,
            syntax_only: true,
        }
        .parse()
        .is_some()
    }

    fn parse(&mut self) -> Option<Operand<'a>> {
        let mut groups = Vec::new();
        let mut term = self.term();
        loop {
            if self.consume('(') {
                groups.push(term);
                term = self.term();
                continue;
            }
            let mut operand = self.component()?;
            loop {
                if self.remaining.starts_with('{') {
                    self.annotation()?;
                }
                if let Some(left) = term.value.take() {
                    operand = self.combine(left, operand, term.divide)?;
                }
                if matches!(self.remaining.as_bytes().first(), Some(b'.' | b'/')) {
                    term.divide = self.consume('/');
                    if !term.divide {
                        self.consume('.');
                    }
                    term.value = Some(operand);
                    break;
                }
                if term.reciprocal {
                    operand = self.reciprocal(operand)?;
                }
                let Some(outer) = groups.pop() else {
                    return self.remaining.is_empty().then_some(operand);
                };
                self.consume(')').then_some(())?;
                term = outer;
            }
        }
    }

    fn term(&mut self) -> Term<'a> {
        Term {
            value: None,
            reciprocal: self.consume('/'),
            divide: false,
        }
    }

    fn component(&mut self) -> Option<Operand<'a>> {
        if self.remaining.starts_with('{') {
            return self.annotation().map(Operand::Annotation);
        }
        let token = self.atom();
        if let Some(value) = self.simple_unit(token) {
            return Some(value);
        }
        let end = token.bytes().rposition(|byte| !byte.is_ascii_digit())?;
        let digits = token.get(end + 1..)?;
        if !Self::positive_integer(digits) {
            return None;
        }
        let signed = matches!(token.as_bytes()[end], b'+' | b'-');
        let (name, power) = token.split_at(end + 1 - usize::from(signed));
        let mut value = self.simple_unit(name)?;
        if let Operand::Unit(value) = &mut value {
            let power: i32 = power.parse().ok()?;
            (power.unsigned_abs() <= Self::MAX_EXPONENT).then_some(())?;
            value.raise(power)?;
        }
        Some(value)
    }

    fn simple_unit(&self, token: &str) -> Option<Operand<'a>> {
        if self.syntax_only {
            return (self.registry.units.contains_key(token)
                || self.registry.unavailable.contains(token)
                || Self::positive_integer(token))
            .then_some(Operand::Syntax);
        }
        if let Some(unit) = self.registry.units.get(token) {
            return self.normalized(unit).map(Operand::Unit);
        }
        if !Self::positive_integer(token) {
            return None;
        }
        let scale = BigRational::from_integer(token.parse::<BigInt>().ok()?);
        self.factor(scale, true).map(Operand::Unit)
    }

    fn normalized(&self, unit: &AtomicUnit) -> Option<NormalizedUnit> {
        Some(NormalizedUnit {
            dimensions: self.registry.dimensions.get(unit.0)?.as_ref()?.clone(),
            scale: unit.1.clone(),
            offset: unit.2.clone(),
            fractional_magnitude: unit.3,
        })
    }

    fn factor(&self, scale: BigRational, fractional_magnitude: bool) -> Option<NormalizedUnit> {
        let dimension_count = self.registry.dimensions.iter().flatten().next()?.len();
        Some(NormalizedUnit {
            dimensions: vec![0; dimension_count],
            scale,
            offset: BigRational::zero(),
            fractional_magnitude,
        })
    }

    fn combine(&self, left: Operand<'a>, right: Operand<'a>, divide: bool) -> Option<Operand<'a>> {
        if self.syntax_only {
            return Some(Operand::Syntax);
        }
        if divide
            && matches!(left, Operand::Annotation(_))
            && matches!(right, Operand::Annotation(_))
        {
            return None;
        }
        let quantity = |operand| match operand {
            Operand::Unit(unit) => Some(unit),
            Operand::Annotation(_) => self.factor(BigRational::one(), false),
            Operand::Syntax => None,
        };
        let mut left = quantity(left)?;
        left.combine(quantity(right)?, divide)?;
        Some(Operand::Unit(left))
    }

    fn reciprocal(&self, operand: Operand<'a>) -> Option<Operand<'a>> {
        if self.syntax_only {
            return Some(Operand::Syntax);
        }
        match operand {
            Operand::Unit(mut unit) => {
                unit.raise(-1)?;
                Some(Operand::Unit(unit))
            }
            Operand::Annotation(_) => self.factor(BigRational::one(), false).map(Operand::Unit),
            Operand::Syntax => None,
        }
    }

    fn annotated_unit(&self, text: &str) -> Option<NormalizedUnit> {
        if let Some(unit) = self.registry.annotations.get(text) {
            return self.normalized(unit);
        }
        if Self::positive_integer(text) {
            return self.factor(BigRational::from_integer(text.parse().ok()?), true);
        }
        None
    }

    fn positive_integer(value: &str) -> bool {
        matches!(value.as_bytes().first(), Some(b'1'..=b'9'))
            && value.bytes().all(|byte| byte.is_ascii_digit())
    }

    fn atom(&mut self) -> &'a str {
        let mut bracket = false;
        let end = self.remaining.bytes().position(|byte| match byte {
            b'[' => {
                bracket = true;
                false
            }
            b']' => {
                bracket = false;
                false
            }
            b'.' | b'/' | b'(' | b')' | b'{' => !bracket,
            _ => false,
        });
        let (token, rest) = self.remaining.split_at(end.unwrap_or(self.remaining.len()));
        self.remaining = rest;
        token
    }

    fn annotation(&mut self) -> Option<&'a str> {
        let (text, remaining) = self.remaining.strip_prefix('{')?.split_once('}')?;
        if !text
            .bytes()
            .all(|byte| matches!(byte, b'!'..=b'z' | b'|' | b'~'))
        {
            return None;
        }
        self.remaining = remaining;
        Some(text)
    }

    fn consume(&mut self, expected: char) -> bool {
        if let Some(remaining) = self.remaining.strip_prefix(expected) {
            self.remaining = remaining;
            true
        } else {
            false
        }
    }
}

impl NormalizedUnit {
    fn combine(&mut self, right: Self, divide: bool) -> Option<()> {
        if !self.offset.is_zero() || !right.offset.is_zero() || right.scale.is_zero() {
            return None;
        }
        for (left, right) in self.dimensions.iter_mut().zip(right.dimensions) {
            *left = if divide {
                left.checked_sub(right)?
            } else {
                left.checked_add(right)?
            };
        }
        if divide {
            self.scale /= right.scale;
        } else {
            self.scale *= right.scale;
        }
        self.fractional_magnitude |= divide || right.fractional_magnitude;
        Some(())
    }

    fn raise(&mut self, exponent: i32) -> Option<()> {
        if exponent == 1 {
            return Some(());
        }
        if !self.offset.is_zero() || (exponent < 0 && !self.fractional_magnitude) {
            return None;
        }
        for power in &mut self.dimensions {
            *power = power.checked_mul(exponent)?;
        }
        self.scale = self.scale.pow(exponent);
        Some(())
    }
}
