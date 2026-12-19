use std::{collections::HashSet, time::Duration};

use anyhow::Result;
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    PublishWindow,
    profile::{LinkPlan, Profile},
    routing::RoutingReport,
    verification::{OutputSamples, Samples},
};
use crate::entities::identity::Agent;
use crate::entities::shared::name::NamePolicy;
use crate::entities::telemetry::data_pipe::Policy;
use crate::frameworks::settings::MqttLoadEnvironment;
use crate::interface_adapters::outbound::{emqx::BrokerCounters, routing_meter::RoutingMeter};
use crate::use_cases::telemetry::routing_timing::{
    ReadRoutingTiming, RemoveRoutingTiming, RoutingTiming, StartRoutingTiming,
};

fn mqtt_load_default_exercises_all_four_policies_and_links_half_the_units() -> Result<()> {
    let profile = Profile::new(
        MqttLoadEnvironment::DEFAULT_UNITS as usize,
        MqttLoadEnvironment::DEFAULT_RPS,
        Duration::from_secs(MqttLoadEnvironment::DEFAULT_DURATION_SECONDS),
    )?;
    assert_eq!(profile.units.len(), 5000);
    assert_eq!(profile.target(), 2_400_000);
    assert_eq!(profile.links.len(), 1250);
    assert_eq!(profile.forwarded(), 600_000);
    assert_eq!(profile.baseline(), 7680);
    assert!(profile.units.iter().all(|unit| unit.messages == 480));
    for phase in 0..4 {
        let links = profile
            .links
            .iter()
            .filter(|link| link.source / 1250 == phase);
        assert!((312..=313).contains(&links.clone().count()));
        assert_eq!(links.filter(|link| link.baseline).count(), 4);
    }
    let names: HashSet<_> = profile
        .units
        .iter()
        .map(|unit| unit.name("0123456"))
        .collect();
    assert_eq!(names.len(), 5000);
    assert!(names.iter().all(|name| NamePolicy::allows(name)));
    for policy in Policy::ALL {
        let units: Vec<_> = profile
            .units
            .iter()
            .filter(|unit| unit.policy == policy)
            .collect();
        assert_eq!(units.len(), 1250);
        assert_eq!(units.iter().map(|unit| unit.messages).sum::<u64>(), 600_000);
        assert_eq!(
            units
                .iter()
                .filter(|unit| unit.source || unit.incoming.is_some())
                .count(),
            625
        );
    }
    Ok(())
}

fn mqtt_load_assigns_all_messages_to_policies_with_uneven_unit_counts() -> Result<()> {
    let profile = Profile::new(19, 51, Duration::from_secs(3))?;
    assert_eq!(profile.target(), 153);
    assert_eq!(profile.policy_targets, [39, 38, 38, 38]);
    let mut linked = HashSet::new();
    for link in &profile.links {
        assert!(linked.insert(link.source));
        assert!(linked.insert(link.target));
        assert!(profile.units[link.source].source);
        assert!(!profile.units[link.target].source);
        assert_eq!(link.messages, profile.units[link.source].messages);
    }
    assert_eq!(linked.len(), 10);
    for (policy, target) in Policy::ALL.into_iter().zip(profile.policy_targets) {
        assert_eq!(
            profile
                .units
                .iter()
                .filter(|unit| unit.policy == policy)
                .map(|unit| unit.messages)
                .sum::<u64>(),
            target
        );
    }
    Ok(())
}

fn mqtt_load_requires_capacity_for_the_requested_publish_and_forwarding_rates() -> Result<()> {
    let profile = Profile::new(5000, 20000, Duration::from_secs(120))?;
    let mut settings = json!({
        "pu_mqtt_max_clients": 8192,
        "pu_mqtt_client_max_messages_rate": "30000/s",
        "pu_mqtt_client_max_bytes_rate": "4MB/s",
        "pu_mqtt_max_client_connection_rate": "100/s",
    });
    assert!(profile.connection_interval(&settings)? >= Duration::from_millis(11));
    settings["pu_mqtt_client_max_messages_rate"] = json!("1000/s");
    let error = profile.connection_interval(&settings).unwrap_err();
    assert!(error.to_string().contains("forward 5000.00"));
    settings["pu_mqtt_max_clients"] = json!(1024);
    let error = profile.connection_interval(&settings).unwrap_err();
    assert!(error.to_string().contains("5004 MQTT connections"));
    Ok(())
}

fn mqtt_load_counts_a_sequence_gap_once_and_rejects_backward_deliveries() -> Result<()> {
    let mut report = RoutingReport::default();
    let link = LinkPlan {
        source: 0,
        target: 1,
        messages: 4,
        baseline: false,
    };
    let start = tokio::time::Instant::now();
    let window = PublishWindow {
        start,
        end: start + Duration::from_secs(8),
        units: 2,
        routing_run: Uuid::nil(),
    };
    for sequence in [
        "273.15",
        "273.1500002",
        "273.1500002",
        "273.1500001",
        "273.1500003",
    ] {
        let payload = format!(r#"{{"readings":[298.65,{sequence},273.15]}}"#);
        report.record(payload.as_bytes(), link, window);
    }
    let mut failures = Vec::new();
    assert_eq!(report.delivered(), 3);
    report.failures(link.messages, 0, &mut failures);
    assert_eq!(
        failures,
        [
            "Typed Output → Input delivered 3 of 4 messages",
            "2 invalid, duplicate or out-of-order MQTT deliveries",
        ]
    );
    Ok(())
}

fn mqtt_load_reports_leading_interior_and_trailing_sequence_gaps_on_source_timeline() -> Result<()>
{
    let start = tokio::time::Instant::now();
    let duration = Duration::from_secs(120);
    let window = PublishWindow {
        start,
        end: start + duration,
        units: 2,
        routing_run: Uuid::nil(),
    };
    let first = LinkPlan {
        source: 0,
        target: 1,
        messages: 4,
        baseline: false,
    };
    let second = LinkPlan {
        source: 1,
        target: 0,
        ..first
    };
    let mut report = RoutingReport::default();
    report.record(
        br#"{"readings":[298.65,273.1500001,273.15]}"#,
        first,
        window,
    );
    report.record(
        br#"{"readings":[298.65,273.1500003,273.15]}"#,
        first,
        window,
    );
    report.finish(first, window);

    let mut other = RoutingReport::default();
    other.record(br#"{"readings":[298.65,273.15,273.15]}"#, second, window);
    other.finish(second, window);
    report.add(other);

    assert_eq!(report.delivered(), 3);
    let [summary, buckets] = report.gap_summary(duration).unwrap();
    assert_eq!(
        summary,
        "Missing ordered typed sequences 5 | Largest gap 3 on source Unit #2 at 44.625–104.125s"
    );
    assert_eq!(
        buckets,
        "Gaps by scheduled source time | 0–1s 1 | 44–45s 1 | 59–60s 1 | 74–75s 1 | 104–105s 1"
    );
    Ok(())
}

fn mqtt_load_reports_samples_before_the_output_is_fully_verified() -> Result<()> {
    let mut report = Samples::default();
    let mut first_seen = false;
    assert!(!report.record(OutputSamples::Empty, &mut first_seen));
    assert_eq!(report.seen, 0);
    assert!(!report.record(OutputSamples::Present, &mut first_seen));
    assert!(!report.record(OutputSamples::Present, &mut first_seen));
    assert_eq!(report.seen, 1);
    assert_eq!(report.verified, 0);
    assert_eq!(report.verified_rows, 0);

    let mut second_seen = false;
    assert!(report.record(OutputSamples::Verified(120), &mut first_seen));
    assert!(report.record(OutputSamples::Verified(100), &mut second_seen));
    assert_eq!(report.seen, 2);
    assert_eq!(report.verified, 2);
    assert_eq!(report.verified_rows, 220);
    Ok(())
}

fn mqtt_routing_budget_uses_server_samples_from_the_current_run() -> Result<()> {
    let meter = RoutingMeter::default();
    let start = StartRoutingTiming(meter.clone());
    let read = ReadRoutingTiming(meter.clone());
    let remove = RemoveRoutingTiming(meter.clone());
    let backend = Agent::Backend("example.com".into());
    let run = Uuid::new_v4();
    let other_run = Uuid::new_v4();
    let limit = Duration::from_micros(RoutingTiming::BUDGET_MICROS);
    let slow = limit + Duration::from_nanos(1);
    let record = |run, total| {
        meter.record(
            run,
            total,
            Duration::from_micros(450),
            Duration::from_micros(950),
        );
    };

    assert!(start.execute(&Agent::Bot, run).is_err());
    start.execute(&backend, run)?;
    start.execute(&backend, other_run)?;
    assert!(!read.execute(&backend, run)?.unwrap().meets_budget());
    for _ in 0..19 {
        record(run, limit);
        record(other_run, slow);
    }
    record(run, slow);
    start.execute(&backend, run)?;
    let timing = read.execute(&backend, run)?.unwrap();
    assert_eq!(timing.samples, 20);
    assert_eq!(timing.queue_p95_upper_micros, Some(500));
    assert_eq!(timing.publish_p95_upper_micros, Some(1_000));
    assert!(timing.meets_budget());
    assert!(!read.execute(&backend, other_run)?.unwrap().meets_budget());

    record(run, slow);
    assert!(!read.execute(&backend, run)?.unwrap().meets_budget());
    remove.execute(&backend, run)?;
    record(run, limit);
    assert!(read.execute(&backend, run)?.is_none());
    assert_eq!(read.execute(&backend, other_run)?.unwrap().samples, 19);
    Ok(())
}

fn mqtt_load_reports_optional_delivery_drop_reasons() -> Result<()> {
    let snapshot = |dropped: u64, reasons: Value| -> Result<BrokerCounters> {
        let mut metrics = json!({
            "messages.received": 0,
            "messages.publish": 0,
            "packets.publish.sent": 0,
            "messages.dropped.quota_exceeded": 0,
            "messages.dropped.no_subscribers": 0,
            "packets.publish.auth_error": 0,
            "delivery.dropped": dropped,
        });
        metrics
            .as_object_mut()
            .unwrap()
            .extend(reasons.as_object().unwrap().clone());
        Ok(serde_json::from_value(metrics)?)
    };
    let before = snapshot(
        10,
        json!({
            "delivery.dropped.queue_full": 2,
            "delivery.dropped.qos0_msg": 3,
            "delivery.dropped.no_local": 1,
        }),
    )?;
    let after = snapshot(
        20,
        json!({
            "delivery.dropped.queue_full": 5,
            "delivery.dropped.qos0_msg": 3,
            "delivery.dropped.expired": 1,
            "delivery.dropped.no_local": 0,
        }),
    )?;
    let change = after.difference(before).unwrap();
    assert_eq!(change.delivery_dropped, 10);
    assert_eq!(change.delivery_queue_full, Some(3));
    assert_eq!(change.delivery_qos0, Some(0));
    assert_eq!(change.delivery_expired, None);
    assert_eq!(change.delivery_no_local, None);

    let change = snapshot(30, json!({}))?.difference(after).unwrap();
    assert_eq!(change.delivery_dropped, 10);
    assert_eq!(change.delivery_queue_full, None);
    assert_eq!(change.delivery_qos0, None);
    assert_eq!(change.delivery_expired, None);
    assert_eq!(change.delivery_no_local, None);
    assert!(before.difference(after).is_none());
    Ok(())
}

unit_cases! {
    sync mqtt_load_default_exercises_all_four_policies_and_links_half_the_units,
    sync mqtt_load_assigns_all_messages_to_policies_with_uneven_unit_counts,
    sync mqtt_load_requires_capacity_for_the_requested_publish_and_forwarding_rates,
    sync mqtt_load_counts_a_sequence_gap_once_and_rejects_backward_deliveries,
    sync mqtt_load_reports_leading_interior_and_trailing_sequence_gaps_on_source_timeline,
    sync mqtt_load_reports_samples_before_the_output_is_fully_verified,
    sync mqtt_load_reports_optional_delivery_drop_reasons,
    sync mqtt_routing_budget_uses_server_samples_from_the_current_run,
}
