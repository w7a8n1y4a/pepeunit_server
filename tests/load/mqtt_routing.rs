use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use reqwest::{Method, StatusCode};
use serde::Deserialize;
use serde_json::json;
use tokio::time::{Instant, sleep_until, timeout_at};

use super::{Account, Api, Device, PublishWindow, Repo, Run, Topic, UnitConnection};

pub(super) struct Link {
    source: UnitConnection,
    direct: UnitConnection,
    target: UnitConnection,
    output: Topic,
    input: Topic,
    warmup_writes: u64,
}

#[derive(Default)]
pub(super) struct RoutingProgress {
    received: [AtomicU64; 2],
}

#[derive(Clone, Copy)]
enum Path {
    Direct,
    Routed,
}

#[derive(Deserialize)]
struct Readings {
    readings: Vec<f64>,
}

#[derive(Default)]
pub(super) struct RoutingReport {
    direct: Measurements,
    routed: Measurements,
    invalid: u64,
}

#[derive(Default)]
struct Measurements {
    queued: u64,
    written: u64,
    received: u64,
    duplicates: u64,
    latency: Latency,
}

struct Latency {
    buckets: [u64; Self::BUCKETS],
    maximum: u64,
}

struct Receipts {
    report: RoutingReport,
    seen: [Vec<u64>; 2],
}

impl RoutingProgress {
    pub(super) fn counts(&self) -> [u64; 2] {
        self.received
            .each_ref()
            .map(|count| count.load(Ordering::Relaxed))
    }
}

impl Link {
    const DELIVERY_DRAIN: Duration = Duration::from_secs(2);
    const CELSIUS_OFFSET: f64 = 273.15;
    const SERIAL_SCALE: f64 = 10_000_000.0;
    const TIME_SCALE: f64 = 10_000_000_000.0;

    pub(super) async fn prepare(
        run: &Run,
        user: &Account,
        pairs: usize,
        workers: usize,
    ) -> Result<Vec<Self>> {
        let repo = run.universal(&user.token).await?;
        stream::iter((0..pairs).map(|_| Self::connect(run, user, &repo)))
            .buffer_unordered(workers.min(pairs))
            .try_collect()
            .await
    }

    async fn connect(run: &Run, user: &Account, repo: &Repo) -> Result<Self> {
        let source = run.unit(user, repo, "Private").await?;
        let target = run.unit(user, repo, "Private").await?;
        let source = Device::configure(&run.api, &user.token, &source).await?;
        let target = Device::configure(&run.api, &user.token, &target).await?;
        let output = source.topic("output", "temperature_celsius")?;
        let input = target.topic("input", "temperature_kelvin")?;
        Api::json(
            run.api
                .request(Method::POST, "/unit_ios/create_link", Some(&user.token))
                .json(&json!({"output_uuid": output.uuid, "input_uuid": input.uuid})),
            StatusCode::CREATED,
        )
        .await?;
        let direct = UnitConnection::connect_as(&source.environment, &run.backend).await?;
        let source = UnitConnection::connect(&source.environment).await?;
        let mut target = UnitConnection::connect(&target.environment).await?;
        target.subscribe(&input).await?;
        let mut warmup_writes = 0;
        run.receive_after(
            &mut target,
            &input,
            || {
                warmup_writes += 1;
                source.publish(&output, Bytes::from_static(br#"{"readings":[0]}"#))
            },
            |wire| {
                serde_json::from_slice::<Readings>(wire)
                    .is_ok_and(|packet| packet.readings == [Self::CELSIUS_OFFSET])
            },
        )
        .await
        .context("Warm up the typed MQTT route")?;
        Ok(Self {
            source,
            direct,
            target,
            output,
            input,
            warmup_writes,
        })
    }

    pub(super) async fn measure(
        mut self,
        window: PublishWindow,
        expected: u64,
        phase: f64,
        progress: &RoutingProgress,
    ) -> Result<RoutingReport> {
        let (routed, direct, received) = tokio::join!(
            Self::send(
                self.source,
                &self.output,
                window,
                expected,
                phase,
                Path::Routed
            ),
            Self::send(
                self.direct,
                &self.input,
                window,
                expected,
                phase,
                Path::Direct
            ),
            Self::receive(&mut self.target, &self.input, window, expected, progress),
        );
        let mut received = received?;
        let (queued, written) = routed?;
        received.routed.queued = queued;
        received.routed.written = written
            .checked_sub(self.warmup_writes)
            .context("MQTT wire count is smaller than the setup publishes")?;
        (received.direct.queued, received.direct.written) = direct?;
        self.target.disconnect().await?;
        Ok(received)
    }

    async fn send(
        connection: UnitConnection,
        topic: &Topic,
        window: PublishWindow,
        expected: u64,
        phase: f64,
        path: Path,
    ) -> Result<(u64, u64)> {
        let (tag, offset) = match path {
            Path::Direct => (297.65, Self::CELSIUS_OFFSET),
            Path::Routed => (25.5, 0.0),
        };
        let mut queued = 0;
        let scheduled = timeout_at(window.end, async {
            for serial in 0..expected {
                sleep_until(window.slot(serial, expected, phase)).await;
                let at = Instant::now();
                if at >= window.end {
                    break;
                }
                let sequence = offset + serial as f64 / Self::SERIAL_SCALE;
                let sent =
                    offset + at.duration_since(window.start).as_micros() as f64 / Self::TIME_SCALE;
                let payload = Bytes::from(format!(r#"{{"readings":[{tag},{sequence},{sent}]}}"#));
                connection.enqueue(topic, payload).await?;
                queued += 1;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
        if let Ok(result) = scheduled {
            result?;
        }
        Ok((queued, connection.disconnect_counted().await?))
    }

    async fn receive(
        target: &mut UnitConnection,
        topic: &Topic,
        window: PublishWindow,
        expected: u64,
        progress: &RoutingProgress,
    ) -> Result<RoutingReport> {
        let mut receipts = Receipts {
            report: RoutingReport::default(),
            seen: std::array::from_fn(|_| vec![0; expected.div_ceil(64) as usize]),
        };
        let deadline = window.end + Self::DELIVERY_DRAIN;
        while receipts.report.direct.received < expected
            || receipts.report.routed.received < expected
        {
            let Ok(message) = timeout_at(deadline, target.received.recv()).await else {
                break;
            };
            let message = message.context("The MQTT routing receiver disconnected")?;
            if message.topic.as_ref() == topic.name.as_bytes() {
                receipts.record(&message.payload, window.start, expected, progress);
            }
        }
        Ok(receipts.report)
    }
}

impl Receipts {
    fn record(
        &mut self,
        payload: &[u8],
        start: Instant,
        expected: u64,
        progress: &RoutingProgress,
    ) {
        let arrival = Instant::now();
        let Ok(packet) = serde_json::from_slice::<Readings>(payload) else {
            self.report.invalid += 1;
            return;
        };
        let [tag, sequence, sent] = packet.readings.as_slice() else {
            if packet.readings != [Link::CELSIUS_OFFSET] {
                self.report.invalid += 1;
            }
            return;
        };
        let serial = ((sequence - Link::CELSIUS_OFFSET) * Link::SERIAL_SCALE).round();
        let timestamp = ((sent - Link::CELSIUS_OFFSET) * Link::TIME_SCALE).round();
        let elapsed = arrival.saturating_duration_since(start).as_micros() as u64;
        if serial < 0.0
            || serial >= expected as f64
            || timestamp < 0.0
            || timestamp > elapsed as f64
        {
            self.report.invalid += 1;
            return;
        }
        let (index, path) = match (tag * 100.0).round() as u64 {
            29_765 => (Path::Direct as usize, &mut self.report.direct),
            29_865 => (Path::Routed as usize, &mut self.report.routed),
            _ => {
                self.report.invalid += 1;
                return;
            }
        };
        let serial = serial as usize;
        let mask = 1 << (serial % 64);
        let word = &mut self.seen[index][serial / 64];
        if *word & mask != 0 {
            path.duplicates += 1;
            return;
        }
        *word |= mask;
        path.received += 1;
        path.latency.record(elapsed - timestamp as u64);
        progress.received[index].fetch_add(1, Ordering::Relaxed);
    }
}

impl RoutingReport {
    const MAX_EXTRA_P95: Duration = Duration::from_millis(20);

    pub(super) fn add(&mut self, other: Self) {
        self.direct.add(other.direct);
        self.routed.add(other.routed);
        self.invalid += other.invalid;
    }

    pub(super) fn failures(&self, expected: u64, failures: &mut Vec<String>) {
        for (name, path) in [
            ("Direct", &self.direct),
            ("Typed Output → Input", &self.routed),
        ] {
            if path.received != expected || path.queued != expected || path.written != expected {
                failures.push(format!(
                    "{name} queued {}, wrote {} and delivered {} of {expected} messages",
                    path.queued, path.written, path.received
                ));
            }
        }
        if self.invalid > 0 {
            failures.push(format!(
                "Received {} invalid typed MQTT messages",
                self.invalid
            ));
        }
        let extra = self.extra_p95();
        if extra > Self::MAX_EXTRA_P95 {
            failures.push(format!(
                "Typed MQTT p95 overhead was {:.2} ms, expected at most 20 ms",
                Self::ms(extra)
            ));
        }
    }

    pub(super) fn print(&self, duration: f64) {
        println!("\nMQTT delivery under load");
        println!(
            "{:<24} {:>10} {:>10} {:>10} {:>10} {:>9} {:>9} {:>9}",
            "Path", "Write", "On wire", "Received", "Recv/s", "p50 ms", "p95 ms", "p99 ms"
        );
        for (name, path) in [
            ("Direct via broker", &self.direct),
            ("Typed Output → Input", &self.routed),
        ] {
            println!(
                "{name:<24} {:>10} {:>10} {:>10} {:>10.2} {:>9.2} {:>9.2} {:>9.2}",
                path.queued,
                path.written,
                path.received,
                path.received as f64 / duration.max(0.001),
                Self::ms(path.percentile(50)),
                Self::ms(path.percentile(95)),
                Self::ms(path.percentile(99))
            );
        }
        println!(
            "Typed p95 overhead {:.2} ms | Budget 20.00 ms | Duplicate deliveries {} | Invalid {}",
            Self::ms(self.extra_p95()),
            self.direct.duplicates + self.routed.duplicates,
            self.invalid
        );
    }

    fn extra_p95(&self) -> Duration {
        self.routed
            .percentile(95)
            .saturating_sub(self.direct.percentile(95))
    }

    fn ms(time: Duration) -> f64 {
        time.as_secs_f64() * 1_000.0
    }
}

impl Measurements {
    fn add(&mut self, other: Self) {
        self.queued += other.queued;
        self.written += other.written;
        self.received += other.received;
        self.duplicates += other.duplicates;
        self.latency.maximum = self.latency.maximum.max(other.latency.maximum);
        for (total, count) in self.latency.buckets.iter_mut().zip(other.latency.buckets) {
            *total += count;
        }
    }

    fn percentile(&self, percentile: u64) -> Duration {
        let mut rank = (self.received * percentile).div_ceil(100);
        for (index, count) in self.latency.buckets.iter().enumerate() {
            if rank <= *count {
                let bound = ((index + 1) as u64 * Latency::WIDTH_US).min(self.latency.maximum);
                return Duration::from_micros(bound);
            }
            rank -= count;
        }
        Duration::from_micros(self.latency.maximum)
    }
}

impl Latency {
    const BUCKETS: usize = 1024;
    const WIDTH_US: u64 = 250;

    fn record(&mut self, latency: u64) {
        self.maximum = self.maximum.max(latency);
        if let Some(bucket) = self.buckets.get_mut((latency / Self::WIDTH_US) as usize) {
            *bucket += 1;
        }
    }
}

impl Default for Latency {
    fn default() -> Self {
        Self {
            buckets: [0; Self::BUCKETS],
            maximum: 0,
        }
    }
}
