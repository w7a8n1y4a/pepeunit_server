use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use serde_json::Value;

use super::{Api, routing};
use crate::entities::instances::RuntimePublicSettings;
use crate::entities::telemetry::data_pipe::Policy;
use crate::use_cases::telemetry::routing_timing::RoutingTiming;

pub(super) struct Profile {
    pub units: Vec<UnitPlan>,
    pub links: Vec<LinkPlan>,
    pub rate: u64,
    pub duration: Duration,
    pub policy_targets: [u64; Policy::ALL.len()],
}

#[derive(Clone, Copy)]
pub(super) struct UnitPlan {
    pub index: usize,
    pub policy: Policy,
    pub messages: u64,
    pub source: bool,
    pub incoming: Option<LinkPlan>,
}

#[derive(Clone, Copy)]
pub(super) struct LinkPlan {
    pub source: usize,
    pub target: usize,
    pub messages: u64,
    pub baseline: bool,
}

struct RateLimit {
    amount: u64,
    seconds: u64,
}

impl Profile {
    pub const RECORDS: u64 = 100;
    pub const MIN_WINDOW_SECONDS: u64 = 600;
    pub const AGGREGATION_SECONDS: u64 = 60;
    const BASELINE_LINKS: usize = 16;
    const SERVER_CONNECTIONS: usize = 3;
    const BASELINE_CONNECTIONS: usize = 1;

    pub fn new(units: usize, rate: u64, duration: Duration) -> Result<Self> {
        let policies = Policy::ALL.len();
        ensure!(
            (policies..=RuntimePublicSettings::MAX_MQTT_CLIENTS as usize).contains(&units),
            "PU_TEST_LOAD_MQTT_UNIT_COUNT must be between {policies} and {}",
            RuntimePublicSettings::MAX_MQTT_CLIENTS
        );
        ensure!(
            !duration.is_zero(),
            "PU_TEST_LOAD_MQTT_DURATION must be positive"
        );
        let total = rate
            .checked_mul(duration.as_secs())
            .context("MQTT load message count is too large")?;
        ensure!(
            total >= units as u64,
            "PU_TEST_LOAD_MQTT_RPS must let every Unit publish at least one message in {}s",
            duration.as_secs()
        );
        let policy_targets = std::array::from_fn(|slot| {
            total / policies as u64 + u64::from((slot as u64) < total % policies as u64)
        });

        let mut plans: Vec<_> = (0..units)
            .map(|index| {
                let slot = index % policies;
                let cohort = (units / policies + usize::from(slot < units % policies)) as u64;
                let unit = (index / policies) as u64;
                let messages = policy_targets[slot];
                UnitPlan {
                    index,
                    policy: Policy::ALL[slot],
                    messages: messages / cohort + u64::from(unit < messages % cohort),
                    source: false,
                    incoming: None,
                }
            })
            .collect();
        let sources = plans.iter().filter(|unit| unit.text());
        let targets = plans.iter().filter(|unit| !unit.text());
        let candidates: Vec<_> = sources.zip(targets).collect();
        let link_count = (units + 2) / 4;
        let baseline_count = link_count.min(Self::BASELINE_LINKS);
        let mut baselines = (0..baseline_count)
            .map(|index| (2 * index + 1) * link_count / (2 * baseline_count))
            .peekable();
        let links: Vec<_> = (0..link_count)
            .map(|index| {
                let start = index * candidates.len() / link_count;
                let end = (index + 1) * candidates.len() / link_count;
                let (source, target) = candidates[start + index % (end - start)];
                LinkPlan {
                    source: source.index,
                    target: target.index,
                    messages: source.messages,
                    baseline: baselines.next_if_eq(&index).is_some(),
                }
            })
            .collect();
        for &link in &links {
            plans[link.source].source = true;
            plans[link.target].incoming = Some(link);
        }
        Ok(Self {
            units: plans,
            links,
            rate,
            duration,
            policy_targets,
        })
    }

    pub fn target(&self) -> u64 {
        self.rate * self.duration.as_secs()
    }

    pub fn forwarded(&self) -> u64 {
        self.links.iter().map(|link| link.messages).sum()
    }

    pub fn baseline(&self) -> u64 {
        self.links
            .iter()
            .filter(|link| link.baseline)
            .map(|link| link.messages)
            .sum()
    }

    pub fn connection_interval(&self, settings: &Value) -> Result<Duration> {
        let required = self.units.len() + Self::BASELINE_CONNECTIONS + Self::SERVER_CONNECTIONS;
        let capacity = settings["pu_mqtt_max_clients"]
            .as_u64()
            .context("Missing MQTT client capacity")?;
        ensure!(
            required as u64 <= capacity,
            "The load needs {required} MQTT connections including the server, but pu_mqtt_max_clients is {capacity}"
        );
        println!(
            "[setup] MQTT connection capacity {capacity}, planned {required} including the server"
        );

        if let Some(rate) = RateLimit::read(settings, "pu_mqtt_client_max_messages_rate")? {
            let allowed = rate.messages(self.duration);
            let per_unit = self
                .units
                .iter()
                .map(|unit| unit.messages)
                .max()
                .unwrap_or_default();
            ensure!(
                u128::from(per_unit) <= allowed,
                "The requested load exceeds pu_mqtt_client_max_messages_rate for a Unit"
            );
            ensure!(
                u128::from(self.forwarded().max(self.baseline())) <= allowed,
                "The server must forward {:.2} messages/s through its MQTT publisher; raise pu_mqtt_client_max_messages_rate or request a lower aggregate RPS",
                self.per_second(self.forwarded())
            );
        }
        if let Some(limit) = settings["pu_mqtt_client_max_bytes_rate"].as_str() {
            println!("[setup] MQTT byte limit {limit} per client");
        }
        Ok(
            RateLimit::read(settings, "pu_mqtt_max_client_connection_rate")?
                .map_or(Duration::ZERO, |rate| rate.interval())
                .max(Duration::from_millis(5)),
        )
    }

    pub fn print(&self, api: &Api, repo: &str) {
        println!("\nMQTT load profile");
        println!("  API                {}", api.target());
        println!("  Firmware repo      {}", Api::display_url(repo));
        println!("  Units              {}", self.units.len());
        println!(
            "  Linked Units       {} ({} Output → Input links)",
            self.links.len() * 2,
            self.links.len()
        );
        println!("  Total target rate  {} msg/s", self.rate);
        println!(
            "  Routed traffic     {:.2} msg/s from the same workload",
            self.per_second(self.forwarded())
        );
        println!(
            "  Direct baseline    {:.2} msg/s",
            self.per_second(self.baseline())
        );
        println!("  Duration           {}s", self.duration.as_secs());
        println!(
            "  Routing budget     p95 at most {:.2} ms on the server",
            RoutingTiming::BUDGET_MICROS as f64 / 1_000.0
        );
        for (policy, messages) in Policy::ALL.into_iter().zip(self.policy_targets) {
            println!(
                "  {:<18} {:.2} msg/s",
                policy.as_wire(),
                self.per_second(messages)
            );
        }
    }

    fn per_second(&self, messages: u64) -> f64 {
        messages as f64 / self.duration.as_secs_f64()
    }
}

impl UnitPlan {
    pub fn name(self, run_id: &str) -> String {
        format!("load_{run_id}_{:x}", self.index)
    }

    pub fn text(self) -> bool {
        matches!(self.policy, Policy::LastValue | Policy::TimeWindow)
    }

    pub fn output(self) -> &'static str {
        match (self.source, self.text()) {
            (true, _) => "temperature_celsius",
            (false, true) => "text_output",
            (false, false) => "output_counter",
        }
    }

    pub fn publish(self, sequence: u64, elapsed: Duration) -> Bytes {
        if self.source {
            return routing::routed_payload(sequence, elapsed);
        }
        Bytes::from(self.scalar(sequence))
    }

    pub fn scalar(self, sequence: u64) -> String {
        if self.text() {
            format!("\"m{sequence:x}\"")
        } else {
            self.number(sequence).to_string()
        }
    }

    pub fn number(self, sequence: u64) -> u64 {
        match self.policy {
            Policy::Aggregation => 16 + self.index as u64 % 64,
            _ => 16 + sequence % 100,
        }
    }

    pub fn config(self, time_window: u64) -> Vec<u8> {
        let document: &[u8] = match self.policy {
            Policy::LastValue => include_bytes!("../data/yaml/load/data_pipe_last_value.yaml"),
            Policy::NRecords => include_bytes!("../data/yaml/load/data_pipe_n_records.yaml"),
            Policy::TimeWindow => {
                return format!(
                    "{}  time_window_size: {time_window}\n",
                    include_str!("../data/yaml/load/data_pipe_time_window.yaml")
                )
                .into_bytes();
            }
            Policy::Aggregation => include_bytes!("../data/yaml/load/data_pipe_aggregation.yaml"),
        };
        document.to_vec()
    }
}

impl RateLimit {
    const UTILIZATION: f64 = 0.90;

    fn read(settings: &Value, key: &str) -> Result<Option<Self>> {
        let value = settings[key]
            .as_str()
            .with_context(|| format!("Missing {key}"))?;
        println!("[setup] {key} {value}");
        if value == "infinity" {
            return Ok(None);
        }
        let (amount, period) = value.split_once('/').unwrap_or((value, "s"));
        let amount = amount
            .parse::<u64>()
            .with_context(|| format!("Invalid {key}"))?;
        ensure!(amount > 0, "{key} must be positive");
        let seconds = match period {
            "s" => 1,
            "m" => 60,
            "h" => 3600,
            _ => bail!("Invalid {key} period {period}"),
        };
        Ok(Some(Self { amount, seconds }))
    }

    fn messages(&self, window: Duration) -> u128 {
        (u128::from(self.amount) * u128::from(window.as_secs())).saturating_mul(9)
            / (u128::from(self.seconds) * 10)
    }

    fn interval(&self) -> Duration {
        Duration::from_secs_f64(self.seconds as f64 / (self.amount as f64 * Self::UTILIZATION))
    }
}
