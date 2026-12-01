use std::{collections::HashMap, sync::LazyLock, time::Instant};

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use regex::Regex;

use crate::entities::instances::monitoring::InstanceResourceSample;
use crate::use_cases::instances::{
    InstanceHttpRuntime,
    monitoring::collection::{ContainerResources, ResourceMeasurements},
};

pub struct Logporter<R> {
    base_url: String,
    runtime: R,
    previous: Option<Measurement>,
}

struct Measurement {
    at: DateTime<Utc>,
    received: Instant,
    values: MetricValues,
}

#[repr(usize)]
#[derive(Clone, Copy, strum::EnumString)]
enum DockerMetric {
    #[strum(serialize = "docker_cpu_total_number")]
    CpuCores,
    #[strum(serialize = "docker_cpu_usage_total", serialize = "docker_cpu_usage")]
    CpuSeconds,
    #[strum(serialize = "docker_memory_total")]
    RamTotal,
    #[strum(serialize = "docker_memory_usage")]
    RamUsage,
    #[strum(
        serialize = "docker_network_received_bytes",
        serialize = "docker_network_received_bytes_total"
    )]
    NetworkReceived,
    #[strum(
        serialize = "docker_network_transmit_bytes",
        serialize = "docker_network_transmit_bytes_total"
    )]
    NetworkSent,
}

#[derive(Default)]
struct MetricValues([HashMap<String, f64>; DockerMetric::COUNT]);

impl DockerMetric {
    const COUNT: usize = 6;
}

impl<R: InstanceHttpRuntime> Logporter<R> {
    pub fn new(base_url: String, runtime: R) -> Self {
        Self {
            base_url,
            runtime,
            previous: None,
        }
    }
}

impl<R: InstanceHttpRuntime> ResourceMeasurements for Logporter<R> {
    async fn measure(&mut self, at: DateTime<Utc>) -> Result<Option<ContainerResources>> {
        let url = format!("{}/metrics", self.base_url.trim_end_matches('/'));
        let client = super::client(&self.runtime).await?;
        let text = client
            .get(url)
            .send()
            .await
            .context("Read Logporter metrics")?
            .error_for_status()?
            .text()
            .await
            .context("Read Logporter metric exposition")?;
        let values = MetricValues::parse(&text)?;
        let current = Measurement {
            at,
            received: Instant::now(),
            values,
        };
        let previous = self.previous.replace(current);
        let Some(previous) = previous else {
            return Ok(None);
        };
        let current = self
            .previous
            .as_ref()
            .expect("Current Logporter scrape installed");
        if (at - previous.at).num_seconds() != InstanceResourceSample::INTERVAL_SECONDS {
            return Ok(None);
        }
        let elapsed = (current.received - previous.received).as_secs_f64();
        if elapsed <= 0.0 {
            return Ok(None);
        }
        let current = &current.values;
        let previous = &previous.values;
        let cpu = current.increase(previous, DockerMetric::CpuSeconds);
        let network = current.increase(previous, DockerMetric::NetworkReceived)
            + current.increase(previous, DockerMetric::NetworkSent);
        let ram_used = current.values(DockerMetric::RamUsage).values().sum::<f64>();
        Ok(Some(ContainerResources {
            cpu_percent: 100.0 * cpu / elapsed / current.max(DockerMetric::CpuCores),
            ram_percent: 100.0 * ram_used / current.max(DockerMetric::RamTotal),
            network_bytes_per_second: network / elapsed,
        }))
    }
}

impl MetricValues {
    fn parse(exposition: &str) -> Result<Self> {
        static CONTAINER: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(r#"(?:^|,)\s*containerId\s*=\s*"([^"]*)""#)
                .expect("Valid Logporter label pattern")
        });
        let mut readings = Self::default();
        for line in exposition
            .lines()
            .map(str::trim)
            .filter(|line| !line.starts_with('#'))
        {
            let Some(end) = line.find([' ', '\t', '{']) else {
                continue;
            };
            let Ok(metric) = line[..end].parse::<DockerMetric>() else {
                continue;
            };
            let rest = &line[end..];
            let (container, raw) = if let Some(rest) = rest.strip_prefix('{') {
                let (labels, value) = rest
                    .rsplit_once('}')
                    .context("Unterminated Logporter metric labels")?;
                (
                    CONTAINER
                        .captures(labels)
                        .map_or("", |capture| capture.get(1).map_or("", |id| id.as_str())),
                    value,
                )
            } else {
                ("", rest)
            };
            let raw = raw
                .split_whitespace()
                .next()
                .context("Missing Logporter metric value")?;
            let value = raw
                .parse::<f64>()
                .context("Invalid Logporter metric value")?;
            if value.is_finite() && value >= 0.0 {
                readings.0[metric as usize].insert(container.to_owned(), value);
            }
        }
        ensure!(
            readings.0.iter().all(|metric| !metric.is_empty())
                && readings.max(DockerMetric::CpuCores) > 0.0
                && readings.max(DockerMetric::RamTotal) > 0.0,
            "Logporter returned incomplete resource metrics"
        );
        Ok(readings)
    }

    fn values(&self, metric: DockerMetric) -> &HashMap<String, f64> {
        &self.0[metric as usize]
    }

    fn max(&self, metric: DockerMetric) -> f64 {
        self.values(metric).values().copied().fold(0.0, f64::max)
    }

    fn increase(&self, previous: &Self, metric: DockerMetric) -> f64 {
        self.values(metric)
            .iter()
            .map(|(container, value)| {
                let previous = previous.values(metric).get(container).unwrap_or(value);
                (value - previous).max(0.0)
            })
            .sum()
    }
}
