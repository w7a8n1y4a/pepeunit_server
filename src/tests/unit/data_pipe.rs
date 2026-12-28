use std::{collections::HashSet, sync::Arc};

use crate::entities::devices::payload::{Codec, Declaration, Field, Payload, Routing};
use crate::entities::devices::routing::{AffineConversion, UnitConversions};
use crate::entities::devices::topics::Direction;
use crate::entities::shared::error_code::ErrorCode;
use crate::entities::telemetry::data_pipe::{
    Aggregation, AlertTarget, CsvRow, CsvState, DataPipeConfig, HistoryRows, PipeState, Sample,
    ValueType,
};
use crate::entities::telemetry::samples::StoredSample;
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::interface_adapters::outbound::measurement::UcumRegistry;
use crate::use_cases::devices::manifest::{
    InvalidManifest, ManifestDocuments, TopicSchemaDocuments,
};
use crate::use_cases::devices::unit_management::DefaultPipe;
use crate::use_cases::repositories::mutation::TaggedManifestReader;
use anyhow::{Context, Result};
use bytes::Bytes;
use chrono::{Duration, TimeZone, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

fn applies_exact_affine_ucum_coefficients() -> Result<()> {
    let registry = UcumRegistry::new()?;
    for (source, target, scale, offset) in [
        ("s", "ms", "1000", "0"),
        ("Cel", "K", "1", "5463/20"),
        ("[degF]", "Cel", "5/9", "-160/9"),
        ("[in_i]", "cm", "127/50", "0"),
    ] {
        let conversion = registry
            .conversion(source, target)
            .context("Missing affine conversion")?;
        assert_eq!(conversion.scale.to_string(), scale);
        assert_eq!(conversion.offset.to_string(), offset);
    }
    assert!(registry.conversion("m", "ms").is_none());
    assert!(registry.conversion("[IU]", "K").is_none());
    Ok(())
}

fn converts_products_quotients_powers_and_groups_with_exact_ucum_coefficients() -> Result<()> {
    let registry = UcumRegistry::new()?;
    for (source, target, scale) in [
        ("km/h", "m/s", "5/18"),
        ("kg/m3", "g/cm3", "1/1000"),
        ("cm3", "mL", "1"),
        ("N.m", "J", "1"),
        ("m/(s.s)", "cm/s2", "100"),
        ("2.m", "m", "2"),
        ("1/2", "%", "50"),
        ("m{sensor.name}", "cm", "100"),
        ("m/(2.s){period}", "cm/s", "50"),
        ("{items}/1", "1", "1"),
        ("/m/s", "s/m", "1"),
        ("[pH]", "[pH]", "1"),
        ("m1025", "m1025", "1"),
    ] {
        let conversion = registry
            .conversion(source, target)
            .with_context(|| format!("Missing conversion from {source} to {target}"))?;
        assert_eq!(conversion.scale.to_string(), scale);
        assert_eq!(conversion.offset.to_string(), "0");
    }
    for (source, target) in [
        ("m.s-1", "m/s"),
        ("Cel/s", "K/s"),
        ("m.0", "m"),
        ("m.0", "m.0"),
        ("m{with space}", "m{with space}"),
        ("m1025", "cm1025"),
    ] {
        assert!(
            registry.conversion(source, target).is_none(),
            "{source} to {target}"
        );
    }
    Ok(())
}

fn reads_versioned_manifest_defaults_and_nested_declarations() -> Result<()> {
    let repository = UnitManifestRepository::new()?;
    let manifest = repository.read(include_bytes!(
        "../api_e2e/data/unit_manifest/nested_fields.yml"
    ))?;
    let inputs = manifest.topics(Direction::Input);
    let outputs = manifest.topics(Direction::Output);
    let relay = &inputs["relay"];
    assert_eq!(relay.qos, Some(1));
    assert_eq!(relay.codec, Codec::Json);
    assert!(manifest.is_reserved_input("reset"));
    assert!(!manifest.is_reserved_input("relay"));
    assert_eq!(outputs["samples"].routing, Some(Routing::Broadcast));
    assert!(outputs.contains_key("log"));
    assert!(outputs.contains_key("state"));
    let valid =
        Bytes::from_static(br#"{"action":"sequence","steps":[{"action":"wait","duration":500}]}"#);
    assert!(relay.decode(&valid).is_ok());
    let invalid =
        Bytes::from_static(br#"{"action":"sequence","steps":[{"action":"wait","duration":0}]}"#);
    assert!(relay.decode(&invalid).is_err());
    Ok(())
}

async fn renders_the_requested_topic_and_its_nested_type_from_a_valid_manifest() -> Result<()> {
    let repository = Arc::new(UnitManifestRepository::new()?);
    let valid = include_bytes!("../api_e2e/data/unit_manifest/nested_fields.yml");
    let schema = repository
        .read_topic_schema(valid.to_vec(), Direction::Input, "relay".into())
        .await?
        .context("Read the relay schema")?;
    assert!(schema.yaml.starts_with("relay:\n  type: object\n  qos: 1"));
    assert!(schema.yaml.contains("        duration:"));
    for section in ["contract_version", "search:", "env:", "samples:", "output:"] {
        assert!(!schema.yaml.contains(section), "Leaked section {section}");
    }
    assert!(schema.value_type_yaml.starts_with("type: object"));
    assert!(schema.value_type_yaml.contains("optional: false"));
    assert!(schema.value_type_yaml.contains("variants:"));
    assert!(schema.value_type_yaml.contains("duration:"));
    assert!(schema.example_payloads.is_empty());
    assert!(!schema.value_type_yaml.contains("qos:"));
    let duration = &schema.value_type["variants"]["pulse"]["duration"];
    assert_eq!(
        (
            duration["unit"].as_str(),
            duration["min"].as_i64(),
            duration["max"].as_i64()
        ),
        (Some("ms"), Some(1), Some(60_000))
    );

    let reserved = repository
        .read_topic_schema(valid.to_vec(), Direction::Input, "reset".into())
        .await?
        .context("Read the reserved reset schema")?;
    assert!(reserved.yaml.starts_with("reset:\n"));

    let mut explicit = valid.to_vec();
    explicit.extend_from_slice(b"  state: {}\n");
    let state = repository
        .read_topic_schema(explicit, Direction::Output, "state".into())
        .await?
        .context("Read the explicitly declared reserved state schema")?;
    assert!(state.yaml.starts_with("state:\n  type: object"));
    assert!(state.value_type_yaml.contains("fields:"));

    let event = repository
        .read_topic_schema(valid.to_vec(), Direction::Output, "event".into())
        .await?
        .context("Read the event schema")?;
    assert!(event.yaml.starts_with("event:\n"));
    assert!(event.yaml.contains("data: ~"));
    assert!(
        repository
            .read_topic_schema(valid.to_vec(), Direction::Output, "relay".into())
            .await?
            .is_none()
    );
    let invalid = repository
        .read_topic_schema(
            b"contract_version: v2".to_vec(),
            Direction::Input,
            "relay".into(),
        )
        .await;
    assert_eq!(
        invalid.err().and_then(|error| error.error_code()),
        Some(ErrorCode::GitRepoUnitManifestInvalid.number()),
    );
    Ok(())
}

async fn validates_and_serves_named_manifest_examples() -> Result<()> {
    let repository = Arc::new(UnitManifestRepository::new()?);
    let manifest = r#"contract_version: v1
search: {type: actor, name: relay, platforms: [linux], description: Relay}
input:
  relay:
    type: object
    variants:
      reset: {}
      pulse:
        duration: {type: int, min: 1, max: 60}
    examples:
      "Turn off": {action: reset}
      "Pulse for 30 seconds": {action: pulse, duration: 30}
  encoder:
    type: string
    codec: utf8
    examples: {"Turn left": Left}
  packet:
    type: bytes
    max_bytes: 2
    examples: {"Two bytes": vu8=}
  counter:
    type: object
    fields:
      value: {type: int}
    examples: {"Set maximum": {value: 9223372036854775807}}
output:
  reading:
    type: int
    examples: {"Latest reading": 0}
"#;
    let document = manifest.as_bytes().to_vec();
    assert!(
        repository
            .validate_manifest(document.clone())
            .await?
            .is_empty()
    );

    let schema = repository
        .read_topic_schema(document.clone(), Direction::Input, "relay".into())
        .await?
        .context("Read relay schema")?;
    let examples = schema.value_type["examples"]
        .as_object()
        .context("Read examples")?;
    assert!(examples.keys().eq(["Turn off", "Pulse for 30 seconds"]));
    assert_eq!(
        examples["Pulse for 30 seconds"],
        json!({"action": "pulse", "duration": 30})
    );
    assert!(schema.value_type_yaml.contains("Pulse for 30 seconds"));
    assert!(schema.example_payloads.keys().eq(examples.keys()));
    assert_eq!(schema.example_payloads["Turn off"], r#"{"action":"reset"}"#);

    for (topic, name, payload) in [
        ("encoder", "Turn left", "Left"),
        ("packet", "Two bytes", "vu8="),
        ("counter", "Set maximum", r#"{"value":9223372036854775807}"#),
    ] {
        let schema = repository
            .read_topic_schema(document.clone(), Direction::Input, topic.into())
            .await?
            .context("Read schema with example payload")?;
        assert_eq!(schema.example_payloads[name], payload);
    }
    let reading = repository
        .read_topic_schema(document.clone(), Direction::Output, "reading".into())
        .await?
        .context("Read output schema")?;
    assert_eq!(reading.value_type["examples"]["Latest reading"], json!(0));
    assert!(reading.example_payloads.is_empty());

    let documentation = repository.read_documentation(document).await??;
    assert_eq!(
        documentation.input["relay"]["examples"],
        schema.value_type["examples"]
    );

    for (before, after, topic, name) in [
        (
            "duration: 30",
            "duration: 61",
            "relay",
            "Pulse for 30 seconds",
        ),
        (
            "duration: 30",
            "unused: 30",
            "relay",
            "Pulse for 30 seconds",
        ),
        ("action: reset", "action: missing", "relay", "Turn off"),
        ("Left}", "\"L\\0eft\"}", "encoder", "Turn left"),
        ("vu8=", "not-base64", "packet", "Two bytes"),
        ("vu8=", "AQID", "packet", "Two bytes"),
        ("Two bytes", " ", "packet", " "),
    ] {
        let issues = repository
            .validate_manifest(manifest.replace(before, after).into_bytes())
            .await?;
        assert_eq!(issues.len(), 1, "{after}");
        assert_eq!(
            serde_json::to_value(&issues[0].path)?,
            json!(["input", topic, "examples", name]),
            "{after}"
        );
    }
    Ok(())
}

async fn reads_legacy_repository_tags_and_validates_uploaded_manifests_strictly() -> Result<()> {
    let repository = Arc::new(UnitManifestRepository::new()?);
    let uploaded = std::str::from_utf8(include_bytes!(
        "../api_e2e/data/unit_manifest/nested_fields.yml"
    ))?;
    let legacy = uploaded.replacen("search:\n", "search:\n  execution_type: interpreted\n", 1);
    let bytes = legacy.as_bytes();
    let manifest = repository.parse(bytes.to_vec()).await?;
    assert_eq!(
        manifest.search().context("Tagged search")?.unit_type,
        "controller"
    );
    let stored = repository.read_tagged(bytes)?;
    assert!(stored.topics(Direction::Input).contains_key("relay"));
    assert!(
        repository
            .read_topic_schema(bytes.to_vec(), Direction::Input, "relay".into())
            .await?
            .is_some()
    );
    let uploaded_issues = repository.validate_manifest(bytes.to_vec()).await?;
    assert_eq!(uploaded_issues.len(), 1);
    assert_eq!(
        serde_json::to_value(&uploaded_issues[0].path)?,
        json!(["search", "execution_type"])
    );
    assert!(
        repository
            .read_documentation(bytes.to_vec())
            .await?
            .is_err()
    );

    let compiled = legacy.replace("execution_type: interpreted", "execution_type: compiled");
    assert!(repository.read_tagged(compiled.as_bytes()).is_ok());
    let invalid_execution = legacy.replace("execution_type: interpreted", "execution_type: 1");
    let unknown_field = legacy.replace(
        "execution_type: interpreted",
        "execution_type: interpreted\n  unexpected: true",
    );
    let invalid_unit_type = legacy.replace("type: controller", "type: invalid");
    for invalid in [invalid_execution, unknown_field, invalid_unit_type] {
        assert!(repository.read_tagged(invalid.as_bytes()).is_err());
    }
    Ok(())
}

async fn topic_yaml_preserves_scalar_types_when_reused_as_a_manifest() -> Result<()> {
    const HEADER: &str = r#"contract_version: v1
search:
  type: sensor
  name: reading
  platforms: [linux]
  description: Publishes a reading with a string label.
output:
"#;
    const TOPIC: &str = r#"  reading:
    type: object
    fields:
      label:
        type: string
        enum: ["0b10", "1_000", "2024-01-01", "\a", "\N"]
      level:
        type: float
        min: 0.000001
        max: 1.0e+17
"#;
    let repository = Arc::new(UnitManifestRepository::new()?);
    let source = format!("{HEADER}{TOPIC}");
    let schema = repository
        .read_topic_schema(source.into_bytes(), Direction::Output, "reading".into())
        .await?
        .context("Read the output schema")?;
    let nested = |yaml: &str, indent: &str| {
        yaml.lines().fold(String::new(), |mut output, line| {
            output.push_str(indent);
            output.push_str(line);
            output.push('\n');
            output
        })
    };
    for (topic, manifest) in [
        (
            "named declaration",
            format!("{HEADER}{}", nested(&schema.yaml, "  ")),
        ),
        (
            "value type",
            format!(
                "{HEADER}  reading:\n{}",
                nested(&schema.value_type_yaml, "    ")
            ),
        ),
    ] {
        let copied = repository
            .read_topic_schema(manifest.into_bytes(), Direction::Output, "reading".into())
            .await?
            .with_context(|| format!("Read the copied {topic}"))?;
        assert_eq!(copied.value_type_yaml, schema.value_type_yaml, "{topic}");
    }
    Ok(())
}

fn refuses_unsupported_contracts_and_invalid_field_declarations() -> Result<()> {
    let repository = UnitManifestRepository::new()?;
    let valid = std::str::from_utf8(include_bytes!("../api_e2e/data/unit_manifest/unit.yml"))?;
    assert!(repository.read(valid.as_bytes()).is_ok());
    for changed in [
        valid.replace("contract_version: v1", "contract_version: v2"),
        valid.replace("name: room-thermometer", "name: yes"),
        valid.replace("name: room-thermometer", "name: test\n  name: repeated"),
        valid.replace("min: 0, max: 39", "min: 4, max: 3"),
        valid.replace("output:\n  temperature", "output:\n  reset"),
        valid.replace("unit: Cel", "unit: null"),
        valid.replace("unit: Cel", "unit: Cel, codec: raw"),
    ] {
        assert!(repository.read(changed.as_bytes()).is_err(), "{changed}");
    }
    Ok(())
}

fn validates_platform_identifiers_by_format() -> Result<()> {
    let repository = UnitManifestRepository::new()?;
    let document = std::str::from_utf8(include_bytes!("../api_e2e/data/unit_manifest/unit.yml"))?;
    let manifest = repository.read(document.as_bytes())?;
    assert_eq!(
        manifest
            .search()
            .context("Missing search metadata")?
            .platforms,
        ["esp32", "esp32c3", "linux-arm64", "custom-platform-v2"]
    );

    for platform in [
        "",
        "ESP32-S3",
        "linux_arm64",
        "linux--arm64",
        "-linux",
        "linux-",
        "linux\n",
    ] {
        let changed = document.replace("custom-platform-v2", &json!(platform).to_string());
        let error = repository
            .read(changed.as_bytes())
            .err()
            .with_context(|| format!("Accepted invalid platform {platform:?}"))?
            .downcast::<InvalidManifest>()?;
        assert_eq!(error.issues.len(), 1);
        assert_eq!(
            serde_json::to_value(&error.issues[0].path)?,
            json!(["search", "platforms", 3])
        );
        assert_eq!(
            error.issues[0].error_code,
            ErrorCode::GitRepoUnitManifestInvalid.number()
        );
    }
    Ok(())
}

fn resolves_yaml_aliases_and_preserves_explicit_scalar_types() -> Result<()> {
    let repository = UnitManifestRepository::new()?;
    let original = std::str::from_utf8(include_bytes!("../api_e2e/data/unit_manifest/unit.yml"))?;
    let manifest = original.replace("temperature: {type: float, unit: Cel}",
        "temperature: &measurement {type: float, unit: Cel, max: 0x10}\n  sample: {<<: *measurement, description: !!str true, qos: 1}");
    let mut utf16 = vec![0xff, 0xfe];
    utf16.extend(manifest.encode_utf16().flat_map(u16::to_le_bytes));
    let resolved = repository.read(&utf16)?;
    let sample = &resolved.topics(Direction::Output)["sample"];
    assert_eq!(sample.qos, Some(1));
    assert_eq!(sample.field.unit.as_deref(), Some("Cel"));
    assert!(sample.decode(&Bytes::from_static(b"16")).is_ok());
    assert!(sample.decode(&Bytes::from_static(b"17")).is_err());
    let duplicate = manifest.replace(
        "<<: *measurement, description",
        "<<: *measurement, max: 10, description",
    );
    assert!(repository.read(duplicate.as_bytes()).is_err());
    Ok(())
}

fn json_numbers_preserve_i64_and_reject_an_integral_float_for_int() -> Result<()> {
    let declaration: Declaration = serde_json::from_value(json!({
        "codec": "json",
        "type": "int",
        "min": i64::MIN,
        "max": i64::MAX
    }))?;
    let max_int = Bytes::from_static(b"9223372036854775807");
    let value = declaration.decode(&max_int)?;
    let converted =
        UnitConversions::default().convert(&value, &declaration.field, &declaration.field)?;
    assert_eq!(declaration.encode(converted)?, max_int);
    assert_eq!(declaration.encode(value)?, max_int);
    for wire in [
        "9223372036854775808",
        "-9223372036854775809",
        "42.0",
        "1e-10",
    ] {
        let error = declaration
            .decode(&Bytes::from_static(wire.as_bytes()))
            .unwrap_err();
        assert_eq!(error.0, "value must be a representable int");
    }
    Ok(())
}

fn float_limits_keep_integers_distinct_past_exact_f64_range() -> Result<()> {
    let declaration: Declaration = serde_json::from_value(json!({
        "codec": "json", "type": "float",
        "min": 0.0, "max": 9007199254740992_u64
    }))?;
    assert!(
        declaration
            .decode(&Bytes::from_static(b"9007199254740992"))
            .is_ok()
    );
    assert_eq!(
        declaration
            .decode(&Bytes::from_static(b"9007199254740993"))
            .unwrap_err()
            .0,
        "value is outside numeric limits"
    );
    assert_eq!(
        declaration
            .decode(&Bytes::from_static(b"1e10000"))
            .unwrap_err()
            .0,
        "JSON numbers must be finite"
    );
    Ok(())
}

fn validates_variant_array_and_utf8_byte_limit() -> Result<()> {
    let declaration: Declaration = serde_json::from_value(json!({
        "codec": "json",
        "type": "object",
        "variants": {
            "push": {
                "data": {
                    "type": "array", "min_items": 1, "max_items": 2,
                    "items": { "type": "string", "max_bytes": 2 }
                },
                "request": { "type": "string", "format": "uuid", "optional": true }
            }
        }
    }))?;
    let wire = |text: &'static str| Bytes::from_static(text.as_bytes());
    assert!(
        declaration
            .decode(&wire(r#"{"action":"push","data":["é"]}"#))
            .is_ok()
    );
    assert_eq!(
        declaration
            .decode(&wire(r#"{"action":"push","data":["éa"]}"#))
            .unwrap_err()
            .0,
        "field \"data\": item 0: value exceeds max_bytes"
    );
    assert_eq!(
        declaration
            .decode(&wire(r#"{"action":"other","data":["ok"]}"#))
            .unwrap_err()
            .0,
        "field \"action\" must select a declared variant"
    );
    assert_eq!(
        declaration
            .decode(&wire(r#"{"action":"push","data":["ok"],"extra":true}"#))
            .unwrap_err()
            .0,
        "unexpected field \"extra\""
    );
    Ok(())
}

fn nested_units_are_converted_before_rounding_at_integer_targets() -> Result<()> {
    let source: Declaration = serde_json::from_value(json!({
        "codec": "json", "type": "array",
        "items": { "type": "float", "min": -100.0, "max": 100.0, "unit": "m" }
    }))?;
    let target: Declaration = serde_json::from_value(json!({
        "codec": "json", "type": "array",
        "items": { "type": "int", "min": -10000, "max": 10000, "unit": "cm" }
    }))?;
    let pair = ("m".to_string(), "cm".to_string());
    let mut pairs = HashSet::new();
    UnitConversions::collect_pairs(Some(&source.field), &target.field, &mut pairs);
    assert_eq!(pairs, HashSet::from([pair.clone()]));
    let conversions = UnitConversions::new([(
        pair,
        AffineConversion {
            scale: "100".parse()?,
            offset: "0".parse()?,
        },
    )]);
    let values = source.decode(&Bytes::from_static(b"[1.005,-1.005,0.0049]"))?;
    let result = conversions.convert(&values, &source.field, &target.field)?;
    assert!(matches!(&result, Payload::Json(value) if value == &json!([101, -101, 0])));
    assert_eq!(target.encode(result)?, Bytes::from_static(b"[101,-101,0]"));
    Ok(())
}

fn raw_data_pipe_uses_base64_and_text_transformations_use_byte_indices() -> Result<()> {
    let declaration: Declaration = serde_json::from_value(json!({
        "codec": "raw", "type": "bytes", "max_bytes": 4
    }))?;
    let data = Bytes::from_static(&[0, 0xff, 1]);
    let decoded = declaration.decode(&data)?;
    assert_eq!(declaration.encode(decoded)?, data);

    let config: DataPipeConfig = serde_json::from_value(json!({
        "active_period": { "type": "Permanent" },
        "filters": { "type_input_value": "Text" },
        "transformations": { "slice_start": -3 },
        "processing_policy": { "policy_type": "NRecords", "n_records_count": 18 }
    }))?;
    let mut state = PipeState::default();
    let now = Utc::now();
    let target = alert_target();
    let result = config
        .process(&target, &mut state, &data, true, now)?
        .context("Raw message accepted")?;
    assert!(
        matches!(result.sample, Sample::Records { point, max_count: 18 } if point.value == b"P8B"[..])
    );

    let result = config
        .process(
            &target,
            &mut state,
            &Bytes::from_static("éé".as_bytes()),
            false,
            now,
        )?
        .context("Text message accepted")?;
    assert!(
        matches!(result.sample, Sample::Records { point, .. } if point.value == [0xa9, 0xc3, 0xa9][..])
    );
    Ok(())
}

fn default_pipe_keeps_valid_json_wire_and_sizes_raw_for_base64() -> Result<()> {
    let payload = format!("{}\"\\u0061\"", " ".repeat(600));
    for (declaration, wire, expected, raw, limit) in [
        (
            json!({"type": "string", "codec": "json", "max_bytes": 1}),
            Bytes::copy_from_slice(payload.as_bytes()),
            payload.as_str(),
            false,
            None,
        ),
        (
            json!({"type": "bytes", "codec": "raw", "max_bytes": 4}),
            Bytes::from_static(&[0, 1, 2, 3]),
            "AAECAw==",
            true,
            Some(8),
        ),
    ] {
        let declaration: Declaration = serde_json::from_value(declaration)?;
        declaration.decode(&wire)?;
        let DefaultPipe::LastValue(ValueType::Text, max_chars) =
            DefaultPipe::for_topic(Direction::Output, false, Some(&declaration))
        else {
            anyhow::bail!("Expected the text LastValue default")
        };
        assert_eq!(max_chars, limit);
        let config = DataPipeConfig::default_last_value_with_limit(ValueType::Text, max_chars);
        let result = config
            .process(
                &alert_target(),
                &mut PipeState::default(),
                &wire,
                raw,
                Utc::now(),
            )?
            .context("Valid payload rejected by default DataPipe")?;
        assert!(matches!(result.sample, Sample::LastValue { value, .. } if value == expected));
    }
    Ok(())
}

fn active_period_is_open_and_rate_limit_accepts_its_boundary() -> Result<()> {
    let start = Utc
        .with_ymd_and_hms(2026, 11, 1, 0, 0, 0)
        .single()
        .context("Valid date")?;
    let end = start + Duration::seconds(5);
    let config: DataPipeConfig = serde_json::from_value(json!({
        "active_period": { "type": "DateRange", "start": start, "end": end },
        "filters": { "type_input_value": "Text", "max_rate": 2 },
        "processing_policy": { "policy_type": "LastValue" },
    }))?;
    let mut state = PipeState::default();
    let target = alert_target();
    let wire = Bytes::from_static(b"test");
    for (seconds, accepted) in [(0, false), (1, true), (2, false), (3, true), (5, false)] {
        let result = config.process(
            &target,
            &mut state,
            &wire,
            false,
            start + Duration::seconds(seconds),
        )?;
        assert_eq!(result.is_some(), accepted, "offset {seconds}");
    }
    Ok(())
}

fn data_pipe_alert_switch_does_not_change_sample_storage() -> Result<()> {
    let target = alert_target();
    for enabled in [false, true] {
        let config: DataPipeConfig = serde_json::from_value(json!({
            "active_period": {"type": "Permanent"},
            "filters": {"type_input_value": "Text"},
            "processing_policy": {"policy_type": "LastValue"},
            "alerts": {"is_enabled": enabled, "consecutive_count": 1}
        }))?;
        let result = config
            .process(
                &target,
                &mut PipeState::default(),
                &Bytes::from_static(b"ready"),
                false,
                Utc::now(),
            )?
            .context("Accepted message")?;
        assert!(matches!(result.sample, Sample::LastValue { value, .. } if value == "ready"));
        assert_eq!(result.alert.is_some(), enabled);
    }
    Ok(())
}

fn alert_streak_resets_and_uses_the_transformed_value_after_filters() -> Result<()> {
    let config: DataPipeConfig = serde_json::from_value(json!({
        "active_period": { "type": "Permanent" },
        "filters": {
            "type_input_value": "Number", "type_value_filtering": "BlackList",
            "filtering_values": [99], "max_rate": 0, "max_size": 10
        },
        "transformations": {"multiplication_ratio": 2, "round_decimal_point": 1},
        "processing_policy": { "policy_type": "LastValue" },
        "alerts": {
            "is_enabled": true, "consecutive_count": 2, "max_frequency": 1,
            "type_value_filtering": "WhiteList", "filtering_values": [6],
            "type_value_threshold": "Min", "threshold_min": 6
        }
    }))?;
    let start = Utc::now();
    let target = alert_target();
    let mut state = PipeState::default();
    for (offset, wire, accepted, alert) in [
        (0, "3", true, false),
        (1, "1", true, false),
        (2, "3", true, false),
        (3, "99", false, false),
        (4, "3", true, true),
        (13, "3", true, false),
        (14, "3", true, true),
    ] {
        let result = config.process(
            &target,
            &mut state,
            &Bytes::from_static(wire.as_bytes()),
            false,
            start + Duration::seconds(offset),
        )?;
        assert_eq!(result.is_some(), accepted);
        let alert_data = result.and_then(|result| result.alert);
        assert_eq!(alert_data.is_some(), alert);
        if let Some(alert) = alert_data {
            let data = serde_json::to_value(alert.details)?;
            assert_eq!(data["value"], Value::String("6.0".to_owned()));
            assert_eq!(data["type_value_filtering"], "WhiteList");
            assert_eq!(data["type_value_threshold"], "Min");
            assert_eq!(data["threshold_min"], 6);
        }
    }
    Ok(())
}

fn reports_independent_data_pipe_configuration_errors() -> Result<()> {
    let config: DataPipeConfig = serde_json::from_value(json!({
        "active_period": {
            "type": "DateRange",
            "start": "2026-01-02T00:00:00Z",
            "end": "2026-01-01T00:00:00Z"
        },
        "filters": {
            "type_input_value": "Text", "type_value_filtering": "BlackList", "filtering_values": [42]
        },
        "processing_policy": {"policy_type": "TimeWindow", "time_window_size": 61},
        "alerts": {"is_enabled": true, "type_value_filtering": "WhiteList", "filtering_values": []}
    }))?;
    let issues: Vec<_> = config
        .check(128, &[60, 120], None)
        .into_iter()
        .map(|issue| (issue.stage.key(), issue.code))
        .collect();
    assert_eq!(
        issues,
        [
            ("active_period", ErrorCode::DatapipeActiveRangeOrder),
            ("filters", ErrorCode::DatapipeFilterValuesText),
            ("processing_policy", ErrorCode::DatapipeTimeWindowInvalid),
            ("alerts", ErrorCode::DatapipeFilteringValuesRequired),
        ]
    );
    Ok(())
}

fn data_pipe_validates_record_and_aggregation_policy_boundaries() -> Result<()> {
    let issues = |policy: Value| -> Result<Vec<ErrorCode>> {
        let config: DataPipeConfig = serde_json::from_value(json!({
            "active_period": {"type": "Permanent"},
            "filters": {"type_input_value": "Number"},
            "processing_policy": policy,
        }))?;
        Ok(config
            .check(128, &[60, 120], None)
            .into_iter()
            .map(|issue| issue.code)
            .collect())
    };
    assert_eq!(
        issues(json!({"policy_type": "NRecords"}))?,
        [ErrorCode::DatapipeNRecordsRequired]
    );
    for (count, valid) in [(0, false), (1, true), (1024, true), (1025, false)] {
        let failures = issues(json!({"policy_type": "NRecords", "n_records_count": count}))?;
        if valid {
            assert!(failures.is_empty(), "n_records_count {count}");
        } else {
            assert_eq!(
                failures,
                [ErrorCode::DatapipeNRecordsRange],
                "n_records_count {count}"
            );
        }
    }
    assert_eq!(
        issues(json!({"policy_type": "Aggregation", "aggregation_functions": "Avg"}))?,
        [ErrorCode::DatapipeTimeWindowRequired]
    );
    assert_eq!(
        issues(json!({"policy_type": "Aggregation", "time_window_size": 60}))?,
        [ErrorCode::DatapipeAggregationFunctionsRequired]
    );
    assert!(
        issues(json!({
            "policy_type": "Aggregation", "time_window_size": 60, "aggregation_functions": "Avg"
        }))?
        .is_empty()
    );
    Ok(())
}

fn data_pipe_validates_filters_against_exact_unit_io_bounds() -> Result<()> {
    let lower = 9_007_199_254_740_993_i64;
    let upper = lower + 2;
    let field: Field = serde_json::from_value(json!({"type": "int", "min": lower, "max": upper}))?;
    let issues = |values: [i64; 2], min, max| -> Result<Vec<String>> {
        let config: DataPipeConfig = serde_json::from_value(json!({
            "active_period": {"type": "Permanent"},
            "filters": {
                "type_input_value": "Number", "type_value_filtering": "WhiteList",
                "filtering_values": values, "type_value_threshold": "Range",
                "threshold_min": min, "threshold_max": max
            },
            "processing_policy": {"policy_type": "LastValue"}
        }))?;
        Ok(config
            .check(128, &[60], Some(&field))
            .into_iter()
            .map(|issue| {
                assert_eq!(issue.code, ErrorCode::DatapipeIoRangeMismatch);
                issue.message
            })
            .collect())
    };
    assert!(issues([lower, upper], lower, upper)?.is_empty());
    assert_eq!(
        issues([lower - 1, upper], lower - 1, upper + 1)?,
        ["filtering_values[0]", "threshold_min", "threshold_max"]
            .map(|name| format!("{name} must be within the UnitIO range [{lower}, {upper}]"))
    );
    Ok(())
}

fn history_aggregation_validates_window_boundaries_and_keeps_the_last_accepted_window() -> Result<()>
{
    let config: DataPipeConfig = serde_json::from_value(json!({
        "active_period": {"type": "Permanent"},
        "filters": {"type_input_value": "Number"},
        "processing_policy": {
            "policy_type": "Aggregation", "time_window_size": 120, "aggregation_functions": "Avg"
        }
    }))?;
    let start = Utc
        .with_ymd_and_hms(2026, 1, 1, 0, 0, 0)
        .single()
        .context("Valid date")?;
    let at = |seconds| start + Duration::seconds(seconds);
    let unit_io = Uuid::new_v4();
    let mut history = HistoryRows::new(&config, unit_io, 60);
    for (created, window, expected) in [
        (120, None, ErrorCode::DatapipeCsvDatetimeInvalid),
        (120, Some((1, 120)), ErrorCode::DatapipeCsvWindowSeconds),
        (120, Some((180, 120)), ErrorCode::DatapipeCsvWindowOrder),
        (180, Some((0, 120)), ErrorCode::DatapipeCsvWindowMinDelta),
        (
            120,
            Some((60, 120)),
            ErrorCode::DatapipeCsvWindowSizeMismatch,
        ),
    ] {
        let error = history
            .append(
                1,
                CsvRow {
                    created: at(created),
                    state: CsvState::Number(12.5),
                    window: window.map(|(left, right)| (at(left), at(right))),
                },
                at(300),
            )
            .err()
            .context("Invalid aggregation row was accepted")?;
        assert_eq!(error.code, expected);
    }

    let row = |created, left, right| CsvRow {
        created: at(created),
        state: CsvState::Number(12.5),
        window: Some((at(left), at(right))),
    };
    let first = history.append(1, row(179, 0, 120), at(300))?;
    assert!(matches!(
        first,
        StoredSample::Aggregation {
            unit_io_uuid, state: 12.5, kind: Aggregation::Avg,
            time_window_size: 120, created, start, end,
        } if unit_io_uuid == unit_io && created == at(179).naive_utc()
            && start == at(0).naive_utc() && end == at(120).naive_utc()
    ));
    let error = history
        .append(2, row(180, 60, 180), at(300))
        .err()
        .context("Misaligned aggregation window was accepted")?;
    assert_eq!(error.code, ErrorCode::DatapipeCsvPreviousWindowSize);
    let second = history.append(2, row(240, 120, 240), at(300))?;
    assert!(matches!(
        second,
        StoredSample::Aggregation { start, end, .. }
            if start == at(120).naive_utc() && end == at(240).naive_utc()
    ));
    Ok(())
}

fn history_time_window_keeps_its_expiration_boundary_and_applies_filters() -> Result<()> {
    let config: DataPipeConfig = serde_json::from_value(json!({
        "active_period": {"type": "Permanent"},
        "filters": {
            "type_input_value": "Text", "max_rate": 5, "last_unique_check": true, "max_size": 2
        },
        "processing_policy": {"policy_type": "TimeWindow", "time_window_size": 60}
    }))?;
    let now = Utc
        .with_ymd_and_hms(2026, 1, 1, 0, 1, 0)
        .single()
        .context("Valid date")?;
    let unit_io = Uuid::new_v4();
    let row = |seconds_ago, state: &str| CsvRow {
        created: now - Duration::seconds(seconds_ago),
        state: CsvState::Text(state.to_owned()),
        window: None,
    };
    for seconds_ago in [61, -1] {
        let error = HistoryRows::new(&config, unit_io, 60)
            .append(1, row(seconds_ago, "éa"), now)
            .err()
            .context("Row outside the retained time window was accepted")?;
        assert_eq!(error.code, ErrorCode::DatapipeCsvWindowDatetime);
    }

    let mut history = HistoryRows::new(&config, unit_io, 60);
    let first = history.append(1, row(60, "éa"), now)?;
    assert!(matches!(
        first,
        StoredSample::TimeWindow { record, expiration }
            if record.unit_io_uuid == unit_io && record.state == "éa" && record.size == 2
                && record.kind == ValueType::Text
                && record.created == (now - Duration::seconds(60)).naive_utc()
                && expiration == now.naive_utc()
    ));
    for (seconds_ago, state, expected) in [
        (56, "xy", ErrorCode::DatapipeCsvMaxRate),
        (55, "éa", ErrorCode::DatapipeCsvLastUnique),
        (55, "éab", ErrorCode::DatapipeCsvMaxSize),
    ] {
        let error = history
            .append(2, row(seconds_ago, state), now)
            .err()
            .context("Invalid history row was accepted")?;
        assert_eq!(error.code, expected);
    }
    let second = history.append(2, row(55, "xy"), now)?;
    assert!(matches!(
        second,
        StoredSample::TimeWindow { record, expiration } if record.state == "xy"
            && expiration == (now + Duration::seconds(5)).naive_utc()
    ));
    Ok(())
}

fn alert_target() -> AlertTarget {
    AlertTarget {
        unit_io_uuid: Uuid::new_v4(),
        unit_uuid: Uuid::new_v4(),
        creator_uuid: Uuid::new_v4(),
        unit_name: "test".to_string(),
        topic_name: "output".to_string(),
    }
}

unit_cases! {
    sync applies_exact_affine_ucum_coefficients,
    sync converts_products_quotients_powers_and_groups_with_exact_ucum_coefficients,
    sync reads_versioned_manifest_defaults_and_nested_declarations,
    async renders_the_requested_topic_and_its_nested_type_from_a_valid_manifest,
    async validates_and_serves_named_manifest_examples,
    async reads_legacy_repository_tags_and_validates_uploaded_manifests_strictly,
    async topic_yaml_preserves_scalar_types_when_reused_as_a_manifest,
    sync refuses_unsupported_contracts_and_invalid_field_declarations,
    sync validates_platform_identifiers_by_format,
    sync resolves_yaml_aliases_and_preserves_explicit_scalar_types,
    sync json_numbers_preserve_i64_and_reject_an_integral_float_for_int,
    sync float_limits_keep_integers_distinct_past_exact_f64_range,
    sync validates_variant_array_and_utf8_byte_limit,
    sync nested_units_are_converted_before_rounding_at_integer_targets,
    sync raw_data_pipe_uses_base64_and_text_transformations_use_byte_indices,
    sync default_pipe_keeps_valid_json_wire_and_sizes_raw_for_base64,
    sync active_period_is_open_and_rate_limit_accepts_its_boundary,
    sync data_pipe_alert_switch_does_not_change_sample_storage,
    sync alert_streak_resets_and_uses_the_transformed_value_after_filters,
    sync reports_independent_data_pipe_configuration_errors,
    sync data_pipe_validates_record_and_aggregation_policy_boundaries,
    sync data_pipe_validates_filters_against_exact_unit_io_bounds,
    sync history_aggregation_validates_window_boundaries_and_keeps_the_last_accepted_window,
    sync history_time_window_keeps_its_expiration_boundary_and_applies_filters,
}
