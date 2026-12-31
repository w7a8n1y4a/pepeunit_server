use arc_swap::ArcSwapOption;
use num_bigint::BigUint;
use num_traits::Zero;
use std::{collections::HashSet, sync::Arc};
use uuid::Uuid;

#[derive(Default)]
pub struct Access {
    pub(crate) stale: std::sync::atomic::AtomicBool,
    pub(crate) allowed: ArcSwapOption<HashSet<Uuid>>,
    pub(crate) refresh: tokio::sync::Mutex<()>,
    probe: ArcSwapOption<Uuid>,
}

impl Access {
    pub fn allows(&self, user: Uuid) -> bool {
        if let Some(probe) = self.calibration_user() {
            return probe == user;
        }
        self.allowed
            .load()
            .as_ref()
            .is_none_or(|users| users.contains(&user))
    }
    pub fn calibration_user(&self) -> Option<Uuid> {
        self.probe.load().as_deref().copied()
    }
    pub fn start_calibration(&self, user: Uuid) -> bool {
        self.probe
            .compare_and_swap(&None::<Arc<Uuid>>, Some(Arc::new(user)))
            .is_none()
    }
    pub fn finish_calibration(&self) {
        self.probe.store(None);
    }
}

pub fn valid_wei(v: &str) -> bool {
    (1..=78).contains(&v.len())
        && (!v.starts_with('0') || v == "0")
        && v.bytes().all(|c| c.is_ascii_digit())
}

pub struct Rate {
    numerator: BigUint,
    denominator: BigUint,
    throughput: BigUint,
    capacity: BigUint,
}

impl Rate {
    pub const PRECISION: u64 = 1_000_000_000_000;

    pub fn new(price: BigUint, ops: u64, bytes: u64, minutes: &[Option<u64>]) -> Option<Self> {
        if price.is_zero() || ops == 0 || bytes == 0 {
            return None;
        }
        let mut count = 0u64;
        let mut sum = 0u64;
        for &k in minutes.iter().flatten() {
            if !(Self::PRECISION..=32 * Self::PRECISION).contains(&k) {
                return None;
            }
            count += 1;
            sum += k;
        }
        Some(Self {
            numerator: price * 100u64 * sum,
            denominator: BigUint::from(24 * count.max(1) * Self::PRECISION),
            throughput: BigUint::from(ops) * 3600u64,
            capacity: bytes.into(),
        })
    }

    pub fn cost(&self, n: u64, b: u64) -> BigUint {
        let numerator = &self.numerator * (&self.capacity * n + &self.throughput * b);
        let denominator = &self.denominator * &self.capacity * &self.throughput;
        let q = &numerator / &denominator;
        if numerator % &denominator * 2u8 > denominator {
            q + 1u8
        } else {
            q
        }
    }
}

pub struct Budget {
    pub bonus: BigUint,
    pub main: BigUint,
    pub limit: BigUint,
    pub spent: BigUint,
    pub bonus_only: bool,
}

impl Budget {
    pub fn debit(&self, cost: BigUint) -> (BigUint, BigUint) {
        let remaining = &self.limit - std::cmp::min(&self.spent, &self.limit);
        let amount = cost.min(remaining);
        let bonus = std::cmp::min(&self.bonus, &amount).clone();
        let main = if self.bonus_only {
            BigUint::ZERO
        } else {
            (amount - &bonus).min(self.main.clone())
        };
        (bonus, main)
    }
}
