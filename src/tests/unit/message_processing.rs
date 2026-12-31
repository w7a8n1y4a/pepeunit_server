use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use anyhow::Result;
use bytes::Bytes;
use chrono::{DateTime, Duration, SecondsFormat, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::entities::{
    devices::{
        manifest::Manifest,
        payload::Rejection,
        routing::{UnitConversions, UnitPair},
        topics::Direction,
        unit::UnitTelemetry,
    },
    telemetry::data_pipe::{AlertTarget, DataPipeConfig, Sample},
};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::use_cases::federation::delivery::{Destination, Dispatch};
use crate::use_cases::telemetry::{
    configuration::{
        ConfigurationRepository, ConfigurationRows, ConfiguredPipe, Link, PipeConfiguration,
        RefreshConfiguration, RepositoryDefinitions, Snapshot, TagManifestKey, TagSelection,
        UnitIo,
    },
    process_message::{
        IncomingMessage, MessageEffect, MessagePorts, OutgoingMessage, ProcessMessage,
        ProcessingOptions, TelemetryWrite, UnitState,
    },
    routing_timing::RoutingTimestamp,
};

const TAG: &str = "v1.6.0";

struct Rows(Mutex<Option<ConfigurationRows>>);

impl ConfigurationRepository for Rows {
    async fn rows(&self) -> Result<ConfigurationRows> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .take()
            .expect("One snapshot per fixture"))
    }

    async fn active_pipes(&self) -> Result<HashMap<Uuid, PipeConfiguration>> {
        anyhow::bail!("Unexpected read of persisted pipe configurations")
    }
}

struct Definitions(Arc<Manifest>);

impl RepositoryDefinitions for Definitions {
    async fn manifests(
        &self,
        versions: Vec<TagManifestKey>,
    ) -> Result<HashMap<TagManifestKey, Arc<Manifest>>> {
        assert_eq!(versions.len(), 1);
        Ok(versions
            .into_iter()
            .map(|version| (version, self.0.clone()))
            .collect())
    }

    async fn conversions(&self, pairs: HashSet<UnitPair>) -> Result<UnitConversions> {
        assert!(pairs.is_empty());
        Ok(UnitConversions::default())
    }
}

struct ProcessorFixture {
    snapshot: Snapshot,
    unit_uuid: Uuid,
    creator_uuid: Uuid,
    topics: HashMap<String, Uuid>,
}

impl ProcessorFixture {
    async fn new() -> Result<Self> {
        let manifest = Arc::new(UnitManifestRepository::new()?.read(
            br#"
contract_version: v1
search:
  name: processor-fixture
  description: Test processing of typed MQTT messages
  type: sensor
  platforms: [linux]
input:
  a: {type: int, min: 0, max: 10, qos: 1}
  b: {type: int, min: 0, max: 10}
output:
  broadcast: {type: int}
  selected:
    type: object
    routing: selected-link
    fields:
      input_uuid: {type: string, format: uuid}
      data: {type: int}
"#,
        )?);
        let unit_uuid = Uuid::new_v4();
        let creator_uuid = Uuid::new_v4();
        let mut topics = HashMap::new();
        let mut nodes = Vec::new();
        for direction in Direction::ALL {
            for name in manifest.topics(direction).keys() {
                let uuid = Uuid::new_v4();
                topics.insert(name.clone(), uuid);
                nodes.push(UnitIo {
                    uuid,
                    unit_uuid,
                    creator_uuid,
                    direction,
                    topic_name: name.clone(),
                });
            }
        }
        let links = [("broadcast", "a"), ("broadcast", "b"), ("selected", "a")]
            .map(|(output, input)| Link {
                output_uuid: topics[output],
                input_uuid: topics[input],
                creator_uuid: Some(creator_uuid),
            })
            .into();
        let snapshot = RefreshConfiguration {
            database: Rows(Mutex::new(Some(ConfigurationRows {
                units: vec![TagSelection {
                    unit_uuid,
                    tag: TagManifestKey {
                        repo_uuid: Uuid::new_v4(),
                        tag_uuid: Uuid::new_v4(),
                        revision: "1".into(),
                    },
                }],
                nodes,
                links,
                external: vec![],
            }))),
            definitions: Definitions(manifest),
        }
        .execute(&Snapshot::default())
        .await?;
        Ok(Self {
            snapshot,
            unit_uuid,
            creator_uuid,
            topics,
        })
    }

    fn message(&self, topic: &str, wire: impl Into<Bytes>) -> IncomingMessage {
        IncomingMessage {
            is_external: false,
            unit_io_uuid: self.topics[topic],
            wire: wire.into(),
            received_at: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
            routing_timestamp: None,
        }
    }
}

#[derive(Default)]
struct RecordedMessages {
    paused: HashSet<Uuid>,
    external: Mutex<Vec<Dispatch>>,
    effects: Mutex<Vec<MessageEffect>>,
    publications: Mutex<Vec<OutgoingMessage>>,
    forwarding: Mutex<Vec<bool>>,
    rejected: Mutex<Vec<(Uuid, String)>>,
    states: Mutex<Vec<(Uuid, String, Value)>>,
    touched: Mutex<Vec<Uuid>>,
}

impl MessagePorts for RecordedMessages {
    fn billing_allows(&self, user_uuid: Uuid) -> bool {
        !self.paused.contains(&user_uuid)
    }
    async fn external(&self, message: Dispatch) -> Result<()> {
        self.external.lock().unwrap().push(message);
        Ok(())
    }

    async fn effect(&self, effect: MessageEffect) -> Result<()> {
        self.effects.lock().unwrap().push(effect);
        Ok(())
    }

    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        self.publications.lock().unwrap().push(message);
        Ok(())
    }

    fn record_forwarding(&self, _: std::time::Duration, succeeded: bool) {
        self.forwarding.lock().unwrap().push(succeeded);
    }

    async fn reject(&self, uuid: Uuid, reason: &Rejection) -> Result<()> {
        self.rejected
            .lock()
            .unwrap()
            .push((uuid, reason.to_string()));
        Ok(())
    }

    async fn update_state(&self, state: UnitState<'_>) -> Result<()> {
        let report = serde_json::from_str(state.json)?;
        self.states
            .lock()
            .unwrap()
            .push((state.unit_uuid, state.tag_name.to_owned(), report));
        Ok(())
    }

    async fn touch_unit(&self, uuid: Uuid, _: DateTime<Utc>) -> Result<()> {
        self.touched.lock().unwrap().push(uuid);
        Ok(())
    }
}

fn options() -> ProcessingOptions {
    ProcessingOptions {
        firmware_wait: Duration::seconds(30),
    }
}

async fn mqtt_processing_preserves_payload_qos_and_the_selected_recipient() -> Result<()> {
    let fixture = ProcessorFixture::new().await?;
    let ports = RecordedMessages::default();
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    let broadcast = fixture.message("broadcast", Bytes::from_static(b"7"));
    let received_at = broadcast.received_at;
    process.execute(&fixture.snapshot, None, broadcast).await?;
    let a = fixture.topics["a"];
    let b = fixture.topics["b"];
    let selected = |input, value| {
        fixture.message(
            "selected",
            json!({"input_uuid": input, "data": value}).to_string(),
        )
    };
    let timing = RoutingTimestamp::new(Uuid::new_v4());
    let mut measured = selected(a, 10);
    measured.routing_timestamp = Some(timing);
    process.execute(&fixture.snapshot, None, measured).await?;
    assert!(
        process
            .execute(&fixture.snapshot, None, selected(b, 5))
            .await
            .is_err()
    );
    assert!(
        process
            .execute(&fixture.snapshot, None, selected(a, 11))
            .await
            .is_err()
    );

    let messages = ports.publications.lock().unwrap();
    assert_eq!(messages.len(), 3);
    assert!(
        messages[..2]
            .iter()
            .any(|message| message.unit_io_uuid == a && message.qos == 1 && message.wire == "7")
    );
    assert!(
        messages[..2]
            .iter()
            .any(|message| message.unit_io_uuid == b && message.qos == 0 && message.wire == "7")
    );
    assert_eq!(messages[2].unit_io_uuid, a);
    assert_eq!(messages[2].qos, 1);
    assert_eq!(messages[2].wire, "10");
    assert_eq!(*ports.forwarding.lock().unwrap(), [true, true, false]);
    let observed = messages[2]
        .routing_timestamp
        .expect("Preserved routing timestamp");
    assert_eq!(observed.run, timing.run);
    assert_eq!(observed.received, timing.received);
    let rejected = ports.rejected.lock().unwrap();
    assert_eq!(rejected.len(), 2);
    assert_eq!(rejected[0].0, fixture.topics["selected"]);
    assert!(rejected[0].1.contains("is not linked"));
    assert_eq!(rejected[1].0, a);
    let effects = ports.effects.lock().unwrap();
    assert_eq!(effects.len(), 4);
    assert!(effects.iter().all(|effect| matches!(effect, MessageEffect::Resource(increment)
        if increment.at == received_at && increment.requests == 1 && increment.data_pipe_bytes == 0)));
    Ok(())
}

async fn mqtt_processing_persists_transformed_samples_independently_of_alerts() -> Result<()> {
    let fixture = ProcessorFixture::new().await?;
    let ports = RecordedMessages::default();
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    let output = fixture.topics["broadcast"];
    let pipes = HashMap::from([(
        output,
        Arc::new(ConfiguredPipe {
            config: serde_json::from_value(json!({
                "active_period": {"type": "Permanent"},
                "filters": {
                    "type_input_value": "Number", "type_value_filtering": "BlackList",
                    "filtering_values": [9], "max_rate": 0, "max_size": 10
                },
                "transformations": {"multiplication_ratio": 2, "round_decimal_point": 1},
                "processing_policy": {"policy_type": "LastValue"},
                "alerts": {
                    "is_enabled": true, "consecutive_count": 1, "max_frequency": 0,
                    "type_value_threshold": "Min", "threshold_min": 6
                }
            }))?,
            target: AlertTarget {
                unit_io_uuid: output,
                unit_uuid: fixture.unit_uuid,
                creator_uuid: fixture.creator_uuid,
                unit_name: "unit".into(),
                topic_name: "broadcast".into(),
            },
        }),
    )]);
    for payload in [b"2", b"3", b"9"] {
        process
            .execute(
                &fixture.snapshot,
                Some(&pipes),
                fixture.message("broadcast", Bytes::from_static(payload)),
            )
            .await?;
    }
    let effects = ports.effects.lock().unwrap();
    let mut writes = effects.iter().filter_map(|effect| match effect {
        MessageEffect::Persist(write) => Some(write),
        MessageEffect::Resource(_) => None,
    });
    for value in ["4.0", "6.0"] {
        assert!(
            matches!(writes.next(), Some(TelemetryWrite::Sample(io, _, Sample::LastValue { value: stored, .. }))
            if *io == output && stored == value)
        );
    }
    let Some(TelemetryWrite::Alert(alert)) = writes.next() else {
        anyhow::bail!("Expected an alert for the transformed value");
    };
    assert_eq!(alert.user_uuid, fixture.creator_uuid);
    let data = serde_json::to_value(&alert.details)?;
    assert_eq!(data["unit_io_uuid"], json!(output));
    assert_eq!(data["value"], "6.0");
    assert!(writes.next().is_none());
    assert_eq!(ports.publications.lock().unwrap().len(), 6);
    Ok(())
}

async fn mqtt_state_confirms_the_selected_tag_and_log_batches_normalize_event_times() -> Result<()>
{
    let fixture = ProcessorFixture::new().await?;
    let ports = RecordedMessages::default();
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    for version in ["previous", TAG] {
        process
            .execute(
                &fixture.snapshot,
                None,
                fixture.message("state", json!({"pu_tag_version": version}).to_string()),
            )
            .await?;
    }
    let output = fixture.topics["log"];
    let pipes = HashMap::from([(
        output,
        Arc::new(ConfiguredPipe {
            config: DataPipeConfig::default_log_window(),
            target: AlertTarget {
                unit_io_uuid: output,
                unit_uuid: fixture.unit_uuid,
                creator_uuid: fixture.creator_uuid,
                unit_name: "unit".into(),
                topic_name: "log".into(),
            },
        }),
    )]);
    let invalid = fixture.message(
        "log",
        Bytes::from_static(
            br#"[
        {"level":"Info","text":"first"},{"level":"Error","text":123}
    ]"#,
        ),
    );
    assert!(
        process
            .execute(&fixture.snapshot, Some(&pipes), invalid)
            .await
            .is_err()
    );
    assert!(
        ports
            .effects
            .lock()
            .unwrap()
            .iter()
            .all(|effect| matches!(effect, MessageEffect::Resource(_)))
    );
    assert!(ports.touched.lock().unwrap().is_empty());
    let valid = json!([
        {"level": "Info", "text": "missing"},
        {"level": "Warning", "text": "with offset", "create_datetime": "2026-01-02T06:04:05.123+03:00"},
        {"level": "Error", "text": "invalid", "create_datetime": "invalid"},
        {"level": "Info", "text": "old uptime", "create_datetime": "1970-01-01T00:00:01Z"},
        {"level": "Info", "text": "naive UTC", "create_datetime": "2026-01-02 03:04:06"},
        {"level": "Info", "text": "empty", "create_datetime": ""},
        {"level": "Info", "text": "long malformed date", "create_datetime": "x".repeat(65)}
    ]);
    let mut message = fixture.message("log", valid.to_string());
    message.received_at += Duration::milliseconds(456);
    let received_at = message.received_at;
    process
        .execute(&fixture.snapshot, Some(&pipes), message)
        .await?;
    assert!(ports.forwarding.lock().unwrap().is_empty());
    assert_eq!(
        *ports.states.lock().unwrap(),
        [
            (
                fixture.unit_uuid,
                "previous".into(),
                json!({"pu_tag_version": "previous"}),
            ),
            (
                fixture.unit_uuid,
                TAG.into(),
                json!({"pu_tag_version": TAG})
            ),
        ]
    );
    assert_eq!(*ports.touched.lock().unwrap(), [fixture.unit_uuid]);
    let effects = ports.effects.lock().unwrap();
    let mut samples = effects.iter().filter_map(|effect| match effect {
        MessageEffect::Persist(write) => Some(write),
        MessageEffect::Resource(_) => None,
    });
    let Some(TelemetryWrite::Sample(io, _, Sample::Window { point, expires_at })) = samples.next()
    else {
        anyhow::bail!("Expected a stored log batch");
    };
    assert_eq!(*io, output);
    assert_eq!(point.at, received_at);
    assert_eq!(*expires_at, received_at + Duration::days(1));
    assert!(samples.next().is_none());

    let fallback = |position| {
        (received_at + Duration::seconds(position)).to_rfc3339_opts(SecondsFormat::Millis, true)
    };
    let stored: Value = serde_json::from_slice(&point.value)?;
    assert_eq!(
        stored,
        json!([
            {"level": "Info", "text": "missing", "create_datetime": fallback(0)},
            {"level": "Warning", "text": "with offset", "create_datetime": "2026-01-02T03:04:05.123Z"},
            {"level": "Error", "text": "invalid", "create_datetime": fallback(2)},
            {"level": "Info", "text": "old uptime", "create_datetime": fallback(3)},
            {"level": "Info", "text": "naive UTC", "create_datetime": "2026-01-02T03:04:06Z"},
            {"level": "Info", "text": "empty", "create_datetime": fallback(5)},
            {"level": "Info", "text": "long malformed date", "create_datetime": fallback(6)}
        ])
    );
    Ok(())
}

async fn mqtt_state_validates_nested_fields_and_rejects_flat_reports() -> Result<()> {
    let fixture = ProcessorFixture::new().await?;
    let ports = RecordedMessages::default();
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    let canonical = json!({
        "pu_tag_version": TAG,
        "time": {"uptime": 1234, "current_datetime": 1767323045000_i64},
        "memory": {"ram_free": 100, "ram_size": 300, "flash_free": 1024, "flash_size": 2048},
        "network": {"ip": "192.0.2.2", "netmask": "255.255.255.0", "gateway": "192.0.2.1"},
        "cpu": {"frequency": 48000000, "cores": 2}
    });
    let legacy = json!({
        "pu_tag_version": TAG,
        "millis": 1234.0,
        "mem_free": 100,
        "mem_alloc": 200,
        "freq": 48000000,
        "ifconfig": ["192.0.2.2", "255.255.255.0", "192.0.2.1", "192.0.2.3"],
        "statvfs": [512, 512, 4, 3, 2, 0, 0, 0, 0, 255]
    });
    process
        .execute(
            &fixture.snapshot,
            None,
            fixture.message("state", canonical.to_string()),
        )
        .await?;
    assert_eq!(
        serde_json::to_value(UnitTelemetry::from_stored_report(&canonical.to_string()))?,
        canonical
    );
    assert!(UnitTelemetry::from_stored_report(&legacy.to_string()).is_none());
    for report in [
        legacy,
        json!({"time": {"uptime": 1}}),
        json!({"pu_tag_version": ""}),
        json!({"pu_tag_version": TAG, "memory": {"ram_free": -1}}),
        json!({"pu_tag_version": TAG, "cpu": {"cores": 0}}),
        json!({"pu_tag_version": TAG, "network": {"dns": "192.0.2.3"}}),
        json!({"pu_tag_version": TAG, "time": {"current_datetime": "2026-01-02T03:04:05Z"}}),
        json!({"pu_tag_version": TAG, "time": {"current_datetime": 1.5}}),
        json!({"pu_tag_version": TAG, "time": {"current_datetime": -1}}),
        json!({"pu_tag_version": TAG, "time": {"uptime": 1}, "millis": 2}),
    ] {
        assert!(
            process
                .execute(
                    &fixture.snapshot,
                    None,
                    fixture.message("state", report.to_string()),
                )
                .await
                .is_err(),
            "{report}"
        );
    }
    assert_eq!(
        *ports.states.lock().unwrap(),
        [(fixture.unit_uuid, TAG.into(), canonical)]
    );
    Ok(())
}

async fn mqtt_federation_forwards_only_matching_destinations_and_keeps_local_routes() -> Result<()>
{
    let mut fixture = ProcessorFixture::new().await?;
    let ports = RecordedMessages::default();
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    let destinations = ["a", "b"].map(|peer| Destination {
        peer: peer.repeat(64),
        proposal: Uuid::new_v4(),
        input: Uuid::new_v4(),
    });
    for topic in ["broadcast", "selected"] {
        fixture
            .snapshot
            .external
            .insert(fixture.topics[topic], destinations.to_vec());
    }
    let selected = json!({"input_uuid":destinations[1].input,"data":7});
    for message in [
        fixture.message("broadcast", Bytes::from_static(b"3")),
        fixture.message("selected", selected.to_string()),
        fixture.message(
            "selected",
            json!({"input_uuid":fixture.topics["a"],"data":4}).to_string(),
        ),
    ] {
        process.execute(&fixture.snapshot, None, message).await?;
    }
    let external = ports.external.lock().unwrap();
    assert_eq!(external.len(), 3);
    assert_eq!(external[0].value, 3);
    assert_eq!(external[1].value, 3);
    assert_eq!(external[2].value, selected);
    assert_eq!(external[2].destination.proposal, destinations[1].proposal);
    assert_eq!(ports.publications.lock().unwrap().len(), 3);
    Ok(())
}

async fn billing_classifies_inputs_outputs_and_drops_paused_endpoints() -> Result<()> {
    use crate::use_cases::telemetry::resources::MessageCounts;
    let mut fixture = ProcessorFixture::new().await?;
    let paused = Uuid::new_v4();
    let ports = RecordedMessages {
        paused: HashSet::from([paused]),
        ..Default::default()
    };
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    let output = fixture.topics["broadcast"];
    let send = || fixture.message("broadcast", "2");
    process.execute(&fixture.snapshot, None, send()).await?;
    fixture
        .snapshot
        .nodes
        .get_mut(&fixture.topics["a"])
        .unwrap()
        .unit_io
        .creator_uuid = paused;
    process
        .execute(&fixture.snapshot, None, fixture.message("broadcast", "2"))
        .await?;
    process
        .execute(&fixture.snapshot, None, fixture.message("a", "2"))
        .await?;
    let mut incoming = fixture.message("b", "2");
    incoming.is_external = true;
    process.execute(&fixture.snapshot, None, incoming).await?;
    process
        .execute(&fixture.snapshot, None, fixture.message("b", "2"))
        .await?;
    fixture.snapshot.links.remove(&output);
    process
        .execute(&fixture.snapshot, None, fixture.message("broadcast", "2"))
        .await?;
    fixture
        .snapshot
        .nodes
        .get_mut(&output)
        .unwrap()
        .unit_io
        .creator_uuid = paused;
    process
        .execute(&fixture.snapshot, None, fixture.message("broadcast", "2"))
        .await?;
    assert_eq!(ports.publications.lock().unwrap().len(), 3);
    let effects = ports.effects.lock().unwrap();
    let messages: Vec<_> = effects
        .iter()
        .map(|effect| {
            let MessageEffect::Resource(increment) = effect else {
                panic!("Unexpected persisted message")
            };
            assert_eq!(increment.user_uuid, fixture.creator_uuid);
            increment.messages
        })
        .collect();
    assert_eq!(
        messages,
        [
            MessageCounts {
                local_out: 2,
                ..Default::default()
            },
            MessageCounts {
                local_out: 1,
                ..Default::default()
            },
            MessageCounts {
                external_in: 1,
                ..Default::default()
            },
            MessageCounts {
                local_in: 1,
                ..Default::default()
            },
            MessageCounts {
                local_out: 1,
                ..Default::default()
            },
        ]
    );
    Ok(())
}

fn calibration_uses_distinct_workers_and_isolated_routes() -> Result<()> {
    use crate::use_cases::telemetry::configuration::{Probe, processing_worker};

    let creator = Uuid::new_v4();
    assert!(Probe::new(creator, 0, 1).is_err());
    assert!(Probe::new(creator, 1, 0).is_err());
    for (workers, limit, count) in [
        (1, 4, 1),
        (3, 8, 3),
        (8, 3, 3),
        (17, 17, 17),
        (64, 64, 64),
        (128, 96, 64),
    ] {
        let probe = Probe::new(creator, workers, limit)?;
        assert_eq!(probe.routes.len(), count);
        assert_eq!(probe.snapshot.nodes.len(), count * 2);
        assert_eq!(probe.snapshot.links.len(), count);
        assert_eq!(probe.pipes.len(), count);
        let mut assigned = HashSet::new();
        let mut units = HashSet::new();
        for route in &probe.routes {
            assert!(assigned.insert(processing_worker(route.output, workers)));
            assert_eq!(
                probe.snapshot.links[&route.output],
                HashSet::from([route.input])
            );
            let output = &probe.snapshot.nodes[&route.output].unit_io;
            let input = &probe.snapshot.nodes[&route.input].unit_io;
            assert!(units.insert(output.unit_uuid));
            assert_eq!(output.unit_uuid, input.unit_uuid);
            assert_eq!(output.direction, Direction::Output);
            assert_eq!(input.direction, Direction::Input);
            let target = &probe.pipes[&route.output].target;
            assert_eq!(target.unit_io_uuid, route.output);
            assert_eq!(target.unit_uuid, output.unit_uuid);
            assert_eq!(target.creator_uuid, creator);
        }
    }
    Ok(())
}

async fn calibration_routes_and_persists_without_incrementing_user_usage() -> Result<()> {
    use crate::use_cases::telemetry::{
        configuration::Probe,
        resources::{RecordTraffic, ResourceBatch, ResourceIncrement, ResourceMeter, WriteTraffic},
    };
    let meter = ResourceMeter::default();
    let creator = meter.probe_user();
    let probe = Arc::new(Probe::new(creator, 4, 8)?);
    meter.set_probe(Some(probe.clone()));
    assert!(meter.probe(Uuid::new_v4()).is_none());
    let ports = RecordedMessages::default();
    let options = options();
    let mut processor = ProcessMessage::new(&ports, &options);
    for (i, route) in probe.routes.iter().enumerate() {
        for unit_io_uuid in [route.output, route.input] {
            assert!(meter.probe(unit_io_uuid).is_some());
            processor
                .execute(
                    &probe.snapshot,
                    Some(&probe.pipes),
                    IncomingMessage {
                        unit_io_uuid,
                        wire: Bytes::from(i.to_string()),
                        received_at: Utc::now(),
                        routing_timestamp: None,
                        is_external: false,
                    },
                )
                .await?;
        }
    }
    let publications = ports.publications.into_inner().unwrap();
    assert_eq!(publications.len(), probe.routes.len());
    for (i, message) in publications.iter().enumerate() {
        assert_eq!(message.unit_io_uuid, probe.routes[i].input);
        assert_eq!(message.qos, 1);
        assert_eq!(message.wire, i.to_string());
    }
    let mut writes = HashSet::new();
    for event in ports.effects.into_inner().unwrap() {
        match event {
            MessageEffect::Resource(increment) => meter.record(increment),
            MessageEffect::Persist(TelemetryWrite::Sample(
                io,
                _,
                Sample::Window { point, expires_at },
            )) => {
                assert!(writes.insert(io));
                assert_eq!(expires_at - point.at, Duration::minutes(1));
            }
            _ => anyhow::bail!("Unexpected calibration write"),
        }
    }
    assert_eq!(writes, probe.pipes.keys().copied().collect());
    assert_eq!(probe.counts(), (4, 4, 0));
    let confirm = || {
        for &unit_io_uuid in &writes {
            meter.record(ResourceIncrement {
                unit_io_uuid,
                user_uuid: creator,
                written_samples: 1,
                ..Default::default()
            });
        }
    };
    confirm();
    assert_eq!(probe.counts(), (4, 4, 4));
    meter.set_probe(None);
    assert!(meter.recently_calibrated());
    for &uuid in probe.snapshot.nodes.keys() {
        assert!(meter.probe(uuid).is_none());
    }
    confirm();
    let next = Arc::new(Probe::new(meter.probe_user(), 4, 2)?);
    meter.set_probe(Some(next.clone()));
    confirm();
    assert_eq!(next.counts(), (0, 0, 0));
    meter.set_probe(None);
    struct NoUserTraffic;
    impl WriteTraffic for NoUserTraffic {
        async fn write_traffic(&self, _: &ResourceBatch) -> Result<()> {
            anyhow::bail!("Calibration traffic entered a user billing window")
        }
    }
    meter.flush(&NoUserTraffic).await?;
    Ok(())
}

fn mqtt_repeated_publish_skips_only_known_retransmissions() {
    use crate::interface_adapters::inbound::mqtt::PublishReceipts;
    use rumqttc::{Publish, QoS};
    let mut receipts = PublishReceipts::default();
    let mut packet = Publish::new("instance/output", QoS::AtLeastOnce, "42", None);
    packet.pkid = 5;
    assert!(!receipts.repeated(&packet));
    assert!(!receipts.repeated(&packet));
    packet.dup = true;
    assert!(receipts.repeated(&packet));
    packet.payload = Bytes::from_static(b"43");
    assert!(!receipts.repeated(&packet));
    packet.pkid = 6;
    assert!(!receipts.repeated(&packet));
    packet.pkid = 0;
    assert!(!receipts.repeated(&packet));
    assert!(!receipts.repeated(&packet));
}

unit_cases! {
    sync mqtt_repeated_publish_skips_only_known_retransmissions,
    async billing_classifies_inputs_outputs_and_drops_paused_endpoints,
    sync calibration_uses_distinct_workers_and_isolated_routes,
    async calibration_routes_and_persists_without_incrementing_user_usage,
    async mqtt_federation_forwards_only_matching_destinations_and_keeps_local_routes,
    async mqtt_processing_preserves_payload_qos_and_the_selected_recipient,
    async mqtt_processing_persists_transformed_samples_independently_of_alerts,
    async mqtt_state_confirms_the_selected_tag_and_log_batches_normalize_event_times,
    async mqtt_state_validates_nested_fields_and_rejects_flat_reports,
}
