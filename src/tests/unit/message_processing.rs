use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use anyhow::Result;
use bytes::Bytes;
use chrono::{DateTime, Duration, Utc};
use serde_json::json;
use uuid::Uuid;

use crate::entities::{
    devices::{
        manifest::Manifest,
        payload::Rejection,
        routing::{UnitConversions, UnitPair},
        topics::Direction,
    },
    telemetry::{
        data_pipe::{AlertTarget, Sample},
        logs::UnitLog,
    },
};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::use_cases::telemetry::{
    configuration::{
        ConfigurationRepository, ConfigurationRows, ConfiguredPipe, Link, PipeConfiguration,
        RefreshConfiguration, RepositoryDefinitions, RepositoryVersion, Snapshot, UnitIo,
        VersionSelection,
    },
    process_message::{
        IncomingMessage, MessageEffect, MessagePorts, OutgoingMessage, ProcessMessage,
        ProcessingOptions, TelemetryWrite, UnitState,
    },
    routing_timing::RoutingTimestamp,
};

const COMMIT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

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
    async fn selected_commits(&self, units: &[VersionSelection]) -> Result<HashMap<Uuid, String>> {
        Ok(units
            .iter()
            .map(|unit| (unit.unit_uuid, COMMIT.to_owned()))
            .collect())
    }

    async fn manifests(
        &self,
        versions: Vec<RepositoryVersion>,
    ) -> Result<HashMap<RepositoryVersion, Arc<Manifest>>> {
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
  execution_type: interpreted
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
                units: vec![VersionSelection {
                    unit_uuid,
                    repo_uuid: Uuid::new_v4(),
                    target_branch: "main".into(),
                    target_commit: Some(COMMIT.into()),
                    is_auto_update_unit: false,
                    is_compilable_unit: false,
                    is_only_tag_update: false,
                }],
                nodes,
                links,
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
            unit_io_uuid: self.topics[topic],
            wire: wire.into(),
            received_at: DateTime::from_timestamp(1_800_000_000, 0).unwrap(),
            routing_timestamp: None,
        }
    }
}

#[derive(Default)]
struct RecordedMessages {
    effects: Mutex<Vec<MessageEffect>>,
    publications: Mutex<Vec<OutgoingMessage>>,
    rejected: Mutex<Vec<(Uuid, String)>>,
    states: Mutex<Vec<(Uuid, String, bool)>>,
    logs: Mutex<Vec<UnitLog>>,
    touched: Mutex<Vec<Uuid>>,
}

impl MessagePorts for RecordedMessages {
    async fn effect(&self, effect: MessageEffect) -> Result<()> {
        self.effects.lock().unwrap().push(effect);
        Ok(())
    }

    async fn publish(&self, message: OutgoingMessage) -> Result<()> {
        self.publications.lock().unwrap().push(message);
        Ok(())
    }

    async fn reject(&self, uuid: Uuid, reason: &Rejection) -> Result<()> {
        self.rejected
            .lock()
            .unwrap()
            .push((uuid, reason.to_string()));
        Ok(())
    }

    async fn update_state(&self, state: UnitState<'_>) -> Result<()> {
        self.states.lock().unwrap().push((
            state.unit_uuid,
            state.device_commit.to_owned(),
            state.confirmed,
        ));
        Ok(())
    }

    async fn store_logs(&self, logs: &[UnitLog]) -> Result<()> {
        self.logs
            .lock()
            .unwrap()
            .extend(logs.iter().map(|log| UnitLog {
                uuid: log.uuid,
                unit_uuid: log.unit_uuid,
                level: log.level,
                text: log.text.clone(),
                at: log.at,
                expires_at: log.expires_at,
            }));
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
        log_expiration: Duration::days(1),
        notifications: true,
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
    let timing = RoutingTimestamp {
        run: Uuid::new_v4(),
        received: std::time::Instant::now(),
    };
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
            matches!(writes.next(), Some(TelemetryWrite::Sample(io, Sample::LastValue { value: stored, .. }))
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

async fn mqtt_state_confirms_only_the_selected_commit_and_bad_logs_leave_no_partial_batch()
-> Result<()> {
    let fixture = ProcessorFixture::new().await?;
    let ports = RecordedMessages::default();
    let options = options();
    let mut process = ProcessMessage::new(&ports, &options);
    for version in ["previous", COMMIT] {
        process
            .execute(
                &fixture.snapshot,
                None,
                fixture.message("state", json!({"pu_commit_version": version}).to_string()),
            )
            .await?;
    }
    let invalid = fixture.message("log", Bytes::from_static(br#"[
        {"level":"Info","text":"first"},{"level":"Error","text":"second","create_datetime":"invalid"}
    ]"#));
    assert!(
        process
            .execute(&fixture.snapshot, None, invalid)
            .await
            .is_err()
    );
    assert!(ports.logs.lock().unwrap().is_empty());
    assert!(ports.touched.lock().unwrap().is_empty());
    let valid = fixture.message(
        "log",
        Bytes::from_static(
            br#"[
        {"level":"Info","text":"first","create_datetime":"2026-01-02T03:04:05Z"},
        {"level":"Warning","text":"second","create_datetime":"2026-01-02 03:04:06"}
    ]"#,
        ),
    );
    process.execute(&fixture.snapshot, None, valid).await?;
    assert_eq!(
        *ports.states.lock().unwrap(),
        [
            (fixture.unit_uuid, "previous".into(), false),
            (fixture.unit_uuid, COMMIT.into(), true),
        ]
    );
    assert_eq!(*ports.touched.lock().unwrap(), [fixture.unit_uuid]);
    let logs = ports.logs.lock().unwrap();
    assert_eq!(logs.len(), 2);
    assert_eq!(
        (logs[0].text.as_str(), logs[0].level.as_wire()),
        ("first", "Info")
    );
    assert_eq!(
        (logs[1].text.as_str(), logs[1].level.as_wire()),
        ("second", "Warning")
    );
    assert_eq!(logs[1].at - logs[0].at, Duration::seconds(1));
    assert!(logs.iter().all(|log| log.unit_uuid == fixture.unit_uuid));
    Ok(())
}

unit_cases! {
    async mqtt_processing_preserves_payload_qos_and_the_selected_recipient,
    async mqtt_processing_persists_transformed_samples_independently_of_alerts,
    async mqtt_state_confirms_only_the_selected_commit_and_bad_logs_leave_no_partial_batch,
}
