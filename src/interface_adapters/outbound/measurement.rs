mod expression;

use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result};
use num_rational::BigRational;
use num_traits::{One, Zero};
use serde::{Deserialize, Deserializer, de::Error};

use self::expression::Expression;
use crate::entities::devices::routing::AffineConversion;

#[derive(Deserialize)]
pub struct UcumRegistry {
    dimensions: Vec<Option<Vec<i32>>>,
    units: HashMap<String, AtomicUnit>,
    unavailable: HashSet<String>,
    #[serde(default)]
    annotations: HashMap<String, AtomicUnit>,
}

#[derive(Deserialize)]
struct AtomicUnit(
    usize,
    #[serde(deserialize_with = "rational")] BigRational,
    #[serde(deserialize_with = "rational")] BigRational,
    bool,
);

impl UcumRegistry {
    const UNITS: &[u8] = include_bytes!("measurement/ucum-registry.json");

    pub fn new() -> Result<Self> {
        serde_json::from_slice(Self::UNITS).context("Load the affine UCUM registry")
    }

    pub fn conversion(&self, source: &str, target: &str) -> Option<AffineConversion> {
        if let (Some(source), Some(target)) = (self.units.get(source), self.units.get(target)) {
            if source.0 != target.0 {
                return None;
            }
            return Self::affine(&source.1, &source.2, &target.1, &target.2);
        }
        if source == target {
            return Expression::valid(self, source).then(|| AffineConversion {
                scale: BigRational::one(),
                offset: BigRational::zero(),
            });
        }
        let source = Expression::eval(self, source)?;
        let target = Expression::eval(self, target)?;
        if source.dimensions != target.dimensions {
            return None;
        }
        Self::affine(&source.scale, &source.offset, &target.scale, &target.offset)
    }

    fn affine(
        source_scale: &BigRational,
        source_offset: &BigRational,
        target_scale: &BigRational,
        target_offset: &BigRational,
    ) -> Option<AffineConversion> {
        if source_scale.is_zero() || target_scale.is_zero() {
            return None;
        }
        Some(AffineConversion {
            scale: source_scale / target_scale,
            offset: (source_offset - target_offset) / target_scale,
        })
    }
}

fn rational<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<BigRational, D::Error> {
    let value = String::deserialize(deserializer)?;
    value.parse().map_err(D::Error::custom)
}
