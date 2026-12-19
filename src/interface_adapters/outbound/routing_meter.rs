use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use moka::sync::Cache;
use uuid::Uuid;

use crate::use_cases::telemetry::routing_timing::{RoutingTiming, RoutingTimings};

#[derive(Clone)]
pub struct RoutingMeter(Cache<Uuid, Arc<Mutex<RunTimings>>>);

#[derive(Default)]
struct RunTimings {
    total: Histogram,
    queue: Histogram,
    publish: Histogram,
}

#[derive(Default)]
struct Histogram {
    buckets: [u64; Histogram::BOUNDS_MICROS.len() + 1],
    maximum: u64,
}

impl Default for RoutingMeter {
    fn default() -> Self {
        Self(Cache::builder().time_to_live(Self::RUN_LIFETIME).build())
    }
}

impl RoutingMeter {
    const RUN_LIFETIME: Duration = Duration::from_secs(48 * 60 * 60);

    pub fn record(&self, run: Uuid, total: Duration, queue: Duration, publish: Duration) {
        if let Some(timings) = self.0.get(&run) {
            let mut timings = timings.lock().unwrap_or_else(|error| error.into_inner());
            timings.total.record(total);
            timings.queue.record(queue);
            timings.publish.record(publish);
        }
    }
}

impl RoutingTimings for RoutingMeter {
    fn start(&self, run: Uuid) {
        let _ = self.0.get_with(run, Arc::default);
    }

    fn read(&self, run: Uuid) -> Option<RoutingTiming> {
        self.0.get(&run).map(|timings| {
            let timings = timings.lock().unwrap_or_else(|error| error.into_inner());
            let samples = timings.total.buckets.iter().sum();
            let rank = RoutingTiming::p95_rank(samples);
            RoutingTiming {
                samples,
                p95_upper_micros: timings.total.upper_bound(rank),
                queue_p95_upper_micros: timings.queue.upper_bound(rank),
                publish_p95_upper_micros: timings.publish.upper_bound(rank),
            }
        })
    }

    fn remove(&self, run: Uuid) {
        self.0.invalidate(&run);
    }
}

impl Histogram {
    const BOUNDS_MICROS: [u64; 22] = [
        100,
        250,
        500,
        750,
        1_000,
        1_500,
        2_000,
        3_000,
        4_000,
        5_000,
        7_500,
        10_000,
        15_000,
        RoutingTiming::BUDGET_MICROS,
        25_000,
        35_000,
        50_000,
        75_000,
        100_000,
        250_000,
        500_000,
        1_000_000,
    ];

    fn record(&mut self, elapsed: Duration) {
        let micros = u64::try_from(elapsed.as_nanos().div_ceil(1_000)).unwrap_or(u64::MAX);
        let index = Self::BOUNDS_MICROS.partition_point(|&upper| upper < micros);
        self.buckets[index] += 1;
        self.maximum = self.maximum.max(micros);
    }

    fn upper_bound(&self, mut rank: u64) -> Option<u64> {
        self.buckets
            .iter()
            .zip(Self::BOUNDS_MICROS.into_iter().chain([self.maximum]))
            .find_map(|(&count, upper)| {
                let reached = rank > 0 && rank <= count;
                rank = rank.saturating_sub(count);
                reached.then_some(upper)
            })
    }
}
