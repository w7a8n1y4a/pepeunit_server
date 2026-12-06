use std::{
    fmt::Write,
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use super::super::metrics::{Histogram, quoted_label};

pub struct MqttMetrics {
    topic: String,
    received: AtomicU64,
    forwarded: AtomicU64,
    forwarding: Mutex<Forwarding>,
}

#[derive(Clone, Default)]
struct Forwarding {
    succeeded: Histogram<{ MqttMetrics::DURATION_BOUNDS.len() }>,
    failed: Histogram<{ MqttMetrics::DURATION_BOUNDS.len() }>,
}

impl MqttMetrics {
    const DURATION_BOUNDS: [f64; 23] = [
        0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.075, 0.1,
        0.25, 0.5, 0.75, 1., 2.5, 5., 10., 30., 60., 120., 300.,
    ];

    pub fn new(domain: &str) -> Self {
        Self {
            topic: quoted_label(&format!("{domain}/+")),
            received: AtomicU64::new(0),
            forwarded: AtomicU64::new(0),
            forwarding: Mutex::default(),
        }
    }

    pub fn received(&self) {
        self.received.fetch_add(1, Ordering::Relaxed);
    }

    pub fn forwarded(&self) {
        self.forwarded.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_forwarding(&self, elapsed: Duration, succeeded: bool) {
        let mut forwarding = self
            .forwarding
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let histogram = if succeeded {
            &mut forwarding.succeeded
        } else {
            &mut forwarding.failed
        };
        histogram.record(elapsed.as_secs_f64(), &Self::DURATION_BOUNDS);
    }

    pub(in crate::interface_adapters::inbound) fn render(&self, output: &mut String) {
        let topic = &self.topic;
        for (name, description, count) in [
            (
                "mqtt_messages_received_total",
                "MQTT PUBLISH packets received by the Rust subscriber.",
                self.received.load(Ordering::Relaxed),
            ),
            (
                "mqtt_messages_forwarded_total",
                "MQTT Input messages successfully published while forwarding Outputs.",
                self.forwarded.load(Ordering::Relaxed),
            ),
        ] {
            writeln!(
                output,
                "# HELP {name} {description}\n# TYPE {name} counter\n{name}{{topic={topic}}} {count}"
            )
            .expect("Write to string");
        }

        let name = "mqtt_forward_duration_seconds";
        writeln!(
            output,
            "# HELP {name} Time to forward one MQTT Output to its Inputs, including conversion and publishing.\n# TYPE {name} histogram"
        )
        .expect("Write to string");
        let forwarding = self
            .forwarding
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone();
        for (result, histogram) in [("ok", forwarding.succeeded), ("error", forwarding.failed)] {
            histogram.render(
                output,
                name,
                &format!("topic={topic},result=\"{result}\""),
                &Self::DURATION_BOUNDS,
            );
        }
    }
}
