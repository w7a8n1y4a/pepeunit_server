use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::path::PathBuf;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};

use crate::entities::instances::monitoring::InstanceResourceSample;
use crate::use_cases::instances::monitoring::collection::{HostResources, ResourceMeasurements};

pub struct LinuxResources {
    proc_root: PathBuf,
    previous: Option<Snapshot>,
}

impl LinuxResources {
    pub fn new(proc_root: PathBuf) -> Self {
        Self {
            proc_root,
            previous: None,
        }
    }

    pub(crate) async fn probe(&mut self, interfaces: &[String]) -> Result<Option<HostResources>> {
        let current = self.snapshot(Utc::now(), interfaces).await?;
        let usage = self
            .previous
            .as_ref()
            .and_then(|previous| current.compare(previous));
        self.previous = Some(current);
        Ok(usage)
    }

    async fn read(&self, name: &str, optional: bool) -> Result<String> {
        let path = self.proc_root.join(name);
        let value = tokio::fs::read_to_string(&path).await;
        match value {
            Err(error) if optional && error.kind() == ErrorKind::NotFound => Ok(String::new()),
            result => result.with_context(|| format!("Read {}", path.display())),
        }
    }

    async fn interfaces(&self, configured: &[String]) -> Result<BTreeSet<String>> {
        if !configured.is_empty() {
            return Ok(configured.iter().cloned().collect());
        }
        let (ipv4, ipv6) = tokio::try_join!(
            self.read("net/route", true),
            self.read("net/ipv6_route", true)
        )?;
        let routes = default_interfaces(&ipv4, &ipv6);
        ensure!(
            !routes.is_empty(),
            "No default network interface in {}. Configure pu_instance_network_interfaces",
            self.proc_root.display()
        );
        Ok(routes)
    }

    async fn snapshot(&self, at: DateTime<Utc>, network_interfaces: &[String]) -> Result<Snapshot> {
        let (cpu, memory, network, interfaces) = tokio::try_join!(
            self.read("stat", false),
            self.read("meminfo", false),
            self.read("net/dev", false),
            self.interfaces(network_interfaces)
        )?;
        Ok(Snapshot {
            at,
            observed: Instant::now(),
            cpu: CpuTime::parse(&cpu)?,
            ram_percent: memory_percent(&memory)?,
            network: NetworkBytes::parse(&network, &interfaces)?,
        })
    }
}

impl ResourceMeasurements for LinuxResources {
    async fn measure(
        &mut self,
        at: DateTime<Utc>,
        network_interfaces: &[String],
    ) -> Result<Option<HostResources>> {
        let current = self.snapshot(at, network_interfaces).await?;
        let usage = self
            .previous
            .as_ref()
            .and_then(|previous| current.usage_since(previous));
        self.previous = Some(current);
        Ok(usage)
    }
}

struct Snapshot {
    at: DateTime<Utc>,
    observed: Instant,
    cpu: CpuTime,
    ram_percent: f64,
    network: BTreeMap<String, NetworkBytes>,
}

impl Snapshot {
    fn usage_since(&self, previous: &Self) -> Option<HostResources> {
        if (self.at - previous.at).num_seconds() != InstanceResourceSample::INTERVAL_SECONDS {
            return None;
        }
        self.compare(previous)
    }
    fn compare(&self, previous: &Self) -> Option<HostResources> {
        if self.network.keys().ne(previous.network.keys()) {
            return None;
        }
        let elapsed = self.observed.checked_duration_since(previous.observed)?;
        if elapsed.is_zero() {
            return None;
        }
        let (rx, tx) = self
            .network
            .values()
            .zip(previous.network.values())
            .try_fold((0_u64, 0_u64), |(rx, tx), (current, previous)| {
                Some((
                    rx.checked_add(current.rx.checked_sub(previous.rx)?)?,
                    tx.checked_add(current.tx.checked_sub(previous.tx)?)?,
                ))
            })?;
        Some(HostResources {
            cpu_percent: self.cpu.busy_percent(&previous.cpu)?,
            ram_percent: self.ram_percent,
            network_rx_bytes_per_second: rx as f64 / elapsed.as_secs_f64(),
            network_tx_bytes_per_second: tx as f64 / elapsed.as_secs_f64(),
        })
    }
}

struct CpuTime {
    busy: u64,
    idle: u64,
    iowait: u64,
}

impl CpuTime {
    fn parse(stat: &str) -> Result<Self> {
        let mut fields = stat
            .lines()
            .map(str::split_ascii_whitespace)
            .find_map(|mut fields| (fields.next() == Some("cpu")).then_some(fields))
            .context("Missing aggregate CPU counters in proc stat")?;
        let mut counters = [0_u64; 8];
        for counter in &mut counters {
            *counter = fields
                .next()
                .context("Missing aggregate CPU counter in proc stat")?
                .parse()
                .context("Invalid aggregate CPU counter in proc stat")?;
        }
        let [user, nice, system, idle, iowait, irq, softirq, steal] = counters;
        let busy = [user, nice, system, irq, softirq, steal]
            .into_iter()
            .try_fold(0_u64, u64::checked_add)
            .context("Aggregate CPU counter overflow in proc stat")?;
        Ok(Self { busy, idle, iowait })
    }

    fn busy_percent(&self, previous: &Self) -> Option<f64> {
        let busy = self.busy.checked_sub(previous.busy)?;
        let idle = self.idle.checked_sub(previous.idle)?;
        let iowait = self.iowait.checked_sub(previous.iowait)?;
        let total = busy.checked_add(idle)?.checked_add(iowait)?;
        (total > 0).then(|| 100.0 * busy as f64 / total as f64)
    }
}

fn memory_percent(meminfo: &str) -> Result<f64> {
    let read_kib = |name| -> Result<u64> {
        let mut fields = meminfo
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .with_context(|| format!("Missing {name} in proc meminfo"))?
            .split_ascii_whitespace();
        let value = fields
            .next()
            .with_context(|| format!("Missing value for {name} in proc meminfo"))?
            .parse()
            .with_context(|| format!("Invalid value for {name} in proc meminfo"))?;
        ensure!(
            fields.next() == Some("kB"),
            "Invalid unit for {name} in proc meminfo"
        );
        Ok(value)
    };
    let total = read_kib("MemTotal:")?;
    let available = read_kib("MemAvailable:")?;
    ensure!(total > 0 && available <= total, "Invalid memory counters");
    Ok(100.0 * (total - available) as f64 / total as f64)
}

struct NetworkBytes {
    rx: u64,
    tx: u64,
}

impl NetworkBytes {
    fn parse(dev: &str, interfaces: &BTreeSet<String>) -> Result<BTreeMap<String, Self>> {
        let mut counters = BTreeMap::new();
        for (name, fields) in dev.lines().filter_map(|line| line.split_once(':')) {
            let name = name.trim();
            if let Some(name) = interfaces.get(name) {
                let mut fields = fields.split_ascii_whitespace();
                let rx = Self::counter(name, "RX", fields.next())?;
                let tx = Self::counter(name, "TX", fields.nth(7))?;
                counters.insert(name.clone(), Self { rx, tx });
            }
        }
        if let Some(missing) = interfaces.iter().find(|name| !counters.contains_key(*name)) {
            anyhow::bail!("Missing network interface {missing} in proc net/dev");
        }
        Ok(counters)
    }

    fn counter(interface: &str, direction: &str, value: Option<&str>) -> Result<u64> {
        value
            .with_context(|| format!("Missing {direction} byte counter for {interface}"))?
            .parse()
            .with_context(|| format!("Invalid {direction} byte counter for {interface}"))
    }
}

fn default_interfaces(ipv4: &str, ipv6: &str) -> BTreeSet<String> {
    let ipv4 = ipv4.lines().skip(1).filter_map(|line| {
        let fields = line.split_ascii_whitespace().collect::<Vec<_>>();
        let [
            interface,
            "00000000",
            _,
            flags,
            _,
            _,
            metric,
            "00000000",
            ..,
        ] = fields.as_slice()
        else {
            return None;
        };
        let metric = metric.parse().ok()?;
        usable_route(interface, flags).then_some((*interface, metric))
    });
    let ipv6 = ipv6.lines().filter_map(|line| {
        let fields = line.split_ascii_whitespace().collect::<Vec<_>>();
        let [
            "00000000000000000000000000000000",
            "00",
            _,
            _,
            _,
            metric,
            _,
            _,
            flags,
            interface,
        ] = fields.as_slice()
        else {
            return None;
        };
        let metric = u32::from_str_radix(metric, 16).ok()?;
        usable_route(interface, flags).then_some((*interface, metric))
    });
    best_routes(ipv4)
        .chain(best_routes(ipv6))
        .map(str::to_owned)
        .collect()
}

fn usable_route(interface: &str, flags: &str) -> bool {
    const UP: u32 = 0x0001;
    const REJECT: u32 = 0x0200;
    interface != "lo"
        && u32::from_str_radix(flags, 16).is_ok_and(|flags| flags & (UP | REJECT) == UP)
}

fn best_routes<'a>(routes: impl Iterator<Item = (&'a str, u32)>) -> impl Iterator<Item = &'a str> {
    let mut best_metric = u32::MAX;
    let mut best = Vec::new();
    for (interface, metric) in routes {
        if metric < best_metric {
            best_metric = metric;
            best.clear();
        }
        if metric == best_metric {
            best.push(interface);
        }
    }
    best.into_iter()
}
