use std::{collections::BTreeMap, time::Duration};

use anyhow::Result;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use serde::Deserialize;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{PublishWindow, Topic, UnitConnection, UnitReceiver, profile::LinkPlan};

const CELSIUS_OFFSET: f64 = 273.15;
const ROUTED_MARKER: f64 = 25.5;
const DIRECT_MARKER: f64 = 297.65;
const SEQUENCE_SCALE: f64 = 10_000_000.0;
const TIME_SCALE: f64 = 10_000_000_000.0;
const DELIVERY_DRAIN: Duration = Duration::from_secs(15);
const LATENCY_BUCKET_US: u64 = 250;

pub(super) const DIRECT_WARMUP: Bytes = Bytes::from_static(br#"{"readings":[273.15]}"#);

#[derive(Deserialize)]
struct Readings {
    readings: Vec<f64>,
}

#[derive(Default)]
pub(super) struct RoutingReport {
    routed: Measurements,
    sampled: Measurements,
    direct: Measurements,
    invalid: u64,
    gaps: SequenceGaps,
}

#[derive(Default)]
struct Measurements {
    received: u64,
    buckets: BTreeMap<u64, u64>,
    last_sequence: Option<u64>,
}

#[derive(Default)]
struct SequenceGaps {
    buckets: BTreeMap<u64, u64>,
    largest: Option<SequenceGap>,
}

struct SequenceGap {
    count: u64,
    source: usize,
    first: Duration,
    last: Duration,
}

pub(super) fn routed_payload(sequence: u64, elapsed: Duration) -> Bytes {
    payload(ROUTED_MARKER, 0.0, sequence, elapsed)
}

pub(super) fn is_warmup(payload: &Bytes) -> bool {
    serde_json::from_slice::<Readings>(payload)
        .is_ok_and(|packet| packet.readings == [CELSIUS_OFFSET])
}

fn payload(marker: f64, offset: f64, sequence: u64, elapsed: Duration) -> Bytes {
    let sequence = offset + sequence as f64 / SEQUENCE_SCALE;
    let timestamp = offset + elapsed.as_micros() as f64 / TIME_SCALE;
    Bytes::from(format!(
        r#"{{"readings":[{marker},{sequence},{timestamp}]}}"#
    ))
}

pub(super) fn stored_sequence(value: &str) -> Option<u64> {
    let packet: Readings = serde_json::from_str(value).ok()?;
    match packet.readings.as_slice() {
        [marker, sequence, _] if *marker == ROUTED_MARKER => {
            Some((sequence * SEQUENCE_SCALE).round() as u64)
        }
        _ => None,
    }
}

pub(super) async fn send_baseline(
    connection: UnitConnection,
    links: Vec<(LinkPlan, Topic)>,
    window: PublishWindow,
) -> Result<(u64, u64)> {
    let mut sent = stream::iter(links.iter().map(|(link, input)| {
        let connection = &connection;
        async move {
            let mut queued = 0;
            let scheduled = timeout_at(window.end, async {
                for sequence in 0..link.messages {
                    sleep_until(window.slot(sequence, link.messages, link.source)).await;
                    let at = Instant::now();
                    if at >= window.end {
                        break;
                    }
                    connection
                        .enqueue(
                            input,
                            payload(DIRECT_MARKER, CELSIUS_OFFSET, sequence, at - window.start),
                        )
                        .await?;
                    queued += 1;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await;
            if let Ok(result) = scheduled {
                result?;
            }
            Ok::<_, anyhow::Error>(queued)
        }
    }))
    .buffer_unordered(links.len());
    let mut queued = 0;
    while let Some(count) = sent.try_next().await? {
        queued += count;
    }
    drop(sent);
    Ok((queued, connection.disconnect_counted().await?))
}

pub(super) async fn receive(
    incoming: &mut UnitReceiver,
    input: &Topic,
    link: LinkPlan,
    window: PublishWindow,
) -> Result<RoutingReport> {
    let expected_direct = if link.baseline { link.messages } else { 0 };
    let mut report = RoutingReport::default();
    let deadline = window.end + DELIVERY_DRAIN;
    while report.routed.received < link.messages || report.direct.received < expected_direct {
        let Ok(message) = timeout_at(deadline, incoming.recv()).await else {
            break;
        };
        let message = message?;
        if message.topic.as_ref() == input.name.as_bytes() {
            report.record(&message.payload, link, window);
        }
    }
    report.finish(link, window);
    Ok(report)
}

impl RoutingReport {
    pub fn delivered(&self) -> u64 {
        self.routed.received
    }

    pub(super) fn record(&mut self, payload: &[u8], link: LinkPlan, window: PublishWindow) {
        let elapsed = Instant::now()
            .saturating_duration_since(window.start)
            .as_micros() as u64;
        let Ok(packet) = serde_json::from_slice::<Readings>(payload) else {
            self.invalid += 1;
            return;
        };
        let [marker, sequence, timestamp] = packet.readings.as_slice() else {
            self.invalid += u64::from(packet.readings != [CELSIUS_OFFSET]);
            return;
        };
        let serial = ((sequence - CELSIUS_OFFSET) * SEQUENCE_SCALE).round();
        let sent = ((timestamp - CELSIUS_OFFSET) * TIME_SCALE).round();
        if !(0.0..link.messages as f64).contains(&serial) || !(0.0..=elapsed as f64).contains(&sent)
        {
            self.invalid += 1;
            return;
        }
        let latency = elapsed - sent as u64;
        let marker = (marker * 100.0).round() as u64;
        let path = match marker {
            29_865 => &mut self.routed,
            29_765 if link.baseline => &mut self.direct,
            _ => {
                self.invalid += 1;
                return;
            }
        };
        let serial = serial as u64;
        let next = path.next_sequence();
        if serial < next {
            self.invalid += 1;
            return;
        }
        if marker == 29_865 {
            self.gaps.record(next, serial, link, window);
        }
        path.last_sequence = Some(serial);
        path.record(latency);
        if marker == 29_865 && link.baseline {
            self.sampled.record(latency);
        }
    }

    pub(super) fn finish(&mut self, link: LinkPlan, window: PublishWindow) {
        self.gaps
            .record(self.routed.next_sequence(), link.messages, link, window);
    }

    pub fn add(&mut self, rhs: Self) {
        self.routed.add(rhs.routed);
        self.sampled.add(rhs.sampled);
        self.direct.add(rhs.direct);
        self.invalid += rhs.invalid;
        self.gaps.add(rhs.gaps);
    }

    pub fn failures(&self, routed: u64, direct: u64, failures: &mut Vec<String>) {
        for (path, actual, expected) in [
            ("Typed Output → Input", self.routed.received, routed),
            ("Direct baseline", self.direct.received, direct),
        ] {
            if actual != expected {
                failures.push(format!("{path} delivered {actual} of {expected} messages"));
            }
        }
        if self.invalid > 0 {
            failures.push(format!(
                "{} invalid, duplicate or out-of-order MQTT deliveries",
                self.invalid
            ));
        }
    }

    pub fn print(&self, duration: Duration) {
        println!("\nMQTT routing under load");
        println!(
            "{:<24} {:>12} {:>9} {:>9} {:>9}",
            "Path", "Delivered", "p50 ms", "p95 ms", "p99 ms"
        );
        for (name, path) in [
            ("Typed (all links)", &self.routed),
            ("Typed (sampled links)", &self.sampled),
            ("Direct (sampled links)", &self.direct),
        ] {
            println!(
                "{name:<24} {:>12} {:>9.2} {:>9.2} {:>9.2}",
                path.received,
                Self::ms(path.percentile(50)),
                Self::ms(path.percentile(95)),
                Self::ms(path.percentile(99))
            );
        }
        println!(
            "Invalid, duplicate or out-of-order deliveries {}",
            self.invalid
        );
        if let Some([summary, buckets]) = self.gap_summary(duration) {
            println!("{summary}\n{buckets}");
        }
    }

    pub(super) fn gap_summary(&self, duration: Duration) -> Option<[String; 2]> {
        let largest = self.gaps.largest.as_ref()?;
        let total: u64 = self.gaps.buckets.values().sum();
        let width = SequenceGaps::bucket_seconds(duration);
        let buckets = self
            .gaps
            .buckets
            .iter()
            .map(|(start, count)| {
                let end = start.saturating_add(width).min(duration.as_secs());
                format!("{start}–{end}s {count}")
            })
            .collect::<Vec<_>>()
            .join(" | ");
        Some([
            format!(
                "Missing ordered typed sequences {total} | Largest gap {} on source Unit #{} at {:.3}–{:.3}s",
                largest.count,
                largest.source + 1,
                largest.first.as_secs_f64(),
                largest.last.as_secs_f64(),
            ),
            format!("Gaps by scheduled source time | {buckets}"),
        ])
    }

    fn ms(micros: u64) -> f64 {
        micros as f64 / 1000.0
    }
}

impl SequenceGaps {
    const MAX_BUCKETS: u64 = 120;

    fn bucket_seconds(duration: Duration) -> u64 {
        duration.as_secs().div_ceil(Self::MAX_BUCKETS).max(1)
    }

    fn record(&mut self, first: u64, end: u64, link: LinkPlan, window: PublishWindow) {
        if first >= end {
            return;
        }
        let elapsed = |sequence| window.slot(sequence, link.messages, link.source) - window.start;
        let width = Self::bucket_seconds(window.end - window.start);
        for sequence in first..end {
            let seconds = elapsed(sequence).as_secs();
            *self.buckets.entry(seconds / width * width).or_default() += 1;
        }
        self.update_largest(SequenceGap {
            count: end - first,
            source: link.source,
            first: elapsed(first),
            last: elapsed(end - 1),
        });
    }

    fn add(&mut self, other: Self) {
        for (start, count) in other.buckets {
            *self.buckets.entry(start).or_default() += count;
        }
        if let Some(gap) = other.largest {
            self.update_largest(gap);
        }
    }

    fn update_largest(&mut self, gap: SequenceGap) {
        if self.largest.as_ref().is_none_or(|largest| {
            gap.count > largest.count || (gap.count == largest.count && gap.first < largest.first)
        }) {
            self.largest = Some(gap);
        }
    }
}

impl Measurements {
    fn next_sequence(&self) -> u64 {
        self.last_sequence.map_or(0, |sequence| sequence + 1)
    }

    fn record(&mut self, latency: u64) {
        self.received += 1;
        *self.buckets.entry(latency / LATENCY_BUCKET_US).or_default() += 1;
    }

    fn add(&mut self, rhs: Self) {
        self.received += rhs.received;
        for (bucket, count) in rhs.buckets {
            *self.buckets.entry(bucket).or_default() += count;
        }
    }

    fn percentile(&self, percentile: u64) -> u64 {
        let mut rank = (self.received * percentile).div_ceil(100);
        for (bucket, count) in &self.buckets {
            if rank <= *count {
                return (bucket + 1) * LATENCY_BUCKET_US;
            }
            rank -= count;
        }
        0
    }
}
