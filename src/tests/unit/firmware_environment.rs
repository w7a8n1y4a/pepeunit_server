use anyhow::{Context, Result};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::entities::devices::{
    environment::{DeviceEnvironment, EnvironmentSize},
    manifest::Manifest,
    payload::Field,
};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;

fn environment_manifest() -> Result<Manifest> {
    UnitManifestRepository::new()?.read(
        br#"contract_version: v1
search:
  type: actor
  name: relay
  platforms: [esp8266]
  description: Wireless relay
env:
  PUC_WIFI_SSID: {type: string, max_length: 32}
  PUC_WIFI_PASS: {type: string, max_length: 64, optional: true, secret: true}
  PUC_TLS_CA: {type: string, max_length: 4096, optional: true, nullable: true}
  REQUIRED_COUNT: {type: int, min: 0, max: 10}
  OPTIONAL_COUNT: {type: int, min: 0, max: 10, optional: true}
  OPTIONAL_CHOICE: {type: string, max_length: 6, enum: [first, second], optional: true}
  LIMIT: {type: int, min: 0, max: 10, default: 3}
  MODE: {type: string, max_length: 32, nullable: true, default: normal}
"#,
    )
}

fn firmware_environment_editor_includes_every_declared_setting() -> Result<()> {
    let manifest = environment_manifest()?;
    let mut settings = DeviceEnvironment::defaults(&manifest);
    settings.0.insert("LIMIT".into(), json!(7));
    settings.0.insert("PU_TAG_VERSION".into(), json!("v1.6.0"));

    assert_eq!(settings.0["PUC_WIFI_PASS"], "");
    assert_eq!(settings.0["PUC_TLS_CA"], Value::Null);
    assert!(!settings.0.contains_key("PUC_WIFI_SSID"));
    assert!(!settings.0.contains_key("OPTIONAL_COUNT"));
    assert_eq!(settings.0["PU_MIN_LOG_LEVEL"], "Info");
    assert!(settings.to_string().contains("PU_MIN_LOG_LEVEL=Info\n"));
    assert!(settings.to_string().contains("PUC_TLS_CA=null\n"));

    let draft = settings.for_editor(&manifest).0;
    assert!(draft.keys().eq(manifest.environment().keys()));
    assert_eq!(draft["PUC_WIFI_SSID"], "");
    assert_eq!(draft["PUC_WIFI_PASS"], "");
    assert_eq!(draft["PUC_TLS_CA"], Value::Null);
    assert_eq!(draft["REQUIRED_COUNT"], Value::Null);
    assert_eq!(draft["OPTIONAL_COUNT"], Value::Null);
    assert_eq!(draft["OPTIONAL_CHOICE"], "");
    assert_eq!(draft["LIMIT"], 7);
    assert_eq!(draft["MODE"], "normal");
    assert_eq!(draft["PU_TAG_VERSION"], "v1.6.0");
    Ok(())
}

fn firmware_environment_editor_placeholders_round_trip_without_becoming_settings() -> Result<()> {
    let manifest = environment_manifest()?;
    let mut settings = DeviceEnvironment::defaults(&manifest);
    let draft = json!({
        "PUC_WIFI_SSID": "",
        "PUC_WIFI_PASS": "",
        "PUC_TLS_CA": null,
        "OPTIONAL_COUNT": null,
        "OPTIONAL_CHOICE": "",
        "REQUIRED_COUNT": 0,
        "LIMIT": 3,
        "MODE": "normal"
    });
    settings.apply_edits(&manifest, draft.as_object().unwrap().clone());
    assert!(settings.missing(&manifest).contains(&"PUC_WIFI_SSID"));
    assert!(!settings.0.contains_key("OPTIONAL_COUNT"));
    assert!(!settings.0.contains_key("OPTIONAL_CHOICE"));

    let edits = json!({"PUC_WIFI_SSID": "Home", "PUC_WIFI_PASS": "password", "LIMIT": 4});
    settings.apply_edits(&manifest, edits.as_object().unwrap().clone());
    settings.validate(&manifest)?;
    assert!(!settings.missing(&manifest).contains(&"PUC_WIFI_SSID"));
    assert!(settings.to_string().contains("PUC_WIFI_SSID=Home\n"));
    assert!(settings.to_string().contains("PUC_TLS_CA=null\n"));

    let invalid_edit = json!({"OPTIONAL_COUNT": "five"});
    settings.apply_edits(&manifest, invalid_edit.as_object().unwrap().clone());
    assert!(settings.validate(&manifest).is_err());
    Ok(())
}

fn firmware_environment_size_accounts_for_nested_escaping_and_optional_values() -> Result<()> {
    let escaped = "\u{1}'";
    let rows = [
        (json!({"type": "int", "min": -100, "max": 99}), json!(-100)),
        (
            json!({"type": "string", "max_length": 2}),
            json!("\u{1}\u{1}"),
        ),
        (
            json!({"type": "string", "max_length": 0, "nullable": true}),
            Value::Null,
        ),
        (
            json!({"type": "string", "enum": ["on", "line\nbreak"]}),
            json!("line\nbreak"),
        ),
        (
            json!({"type": "string", "format": "uuid", "max_length": 45}),
            json!(Uuid::nil().urn().to_string()),
        ),
        (
            json!({"type": "string", "format": "uuid", "max_length": 38}),
            json!(Uuid::nil().braced().to_string()),
        ),
        (
            json!({"type": "array", "max_items": 2, "items": {"type": "string", "max_length": 2}}),
            json!(["\u{1}\u{1}", "\u{1}\u{1}"]),
        ),
        (
            json!({"type": "array", "max_items": 0, "items": {"type": "string", "max_length": 2}}),
            json!([]),
        ),
        (
            json!({"type": "object", "fields": {
                "local'path": {"type": "string", "enum": [escaped]},
                "limit": {"type": "int", "min": -1, "max": 2, "optional": true}
            }}),
            json!({"local'path": escaped, "limit": -1}),
        ),
        (
            json!({"type": "object", "variants": {
                "off": {},
                "on": {
                    "limit": {"type": "int", "min": -1, "max": 2},
                    "color": {"type": "string", "format": "uuid", "max_length": 31, "optional": true}
                }
            }}),
            json!({"action": "on", "limit": -1}),
        ),
        (
            json!({"type": "array", "max_items": 1, "items": {"type": "string", "format": "uuid", "max_length": 31}}),
            json!([]),
        ),
    ];
    for (definition, witness) in rows {
        assert_size(definition, witness)?;
    }
    for definition in [
        json!({"type": "string", "format": "uuid", "max_length": 31}),
        json!({"type": "array", "min_items": 1, "max_items": 2, "items": {"type": "string", "format": "uuid", "max_length": 31}}),
        json!({"type": "object", "fields": {"id": {"type": "string", "format": "uuid", "max_length": 31}}}),
    ] {
        assert!(EnvironmentSize::value(&serde_json::from_value(definition)?).is_none());
    }
    Ok(())
}

fn firmware_environment_size_counts_float_signs_exponents_and_round_trip_digits() -> Result<()> {
    for (definition, witness) in [
        (json!({"type": "float", "enum": [0, 1.5]}), json!(-0.0)),
        (json!({"type": "float", "enum": [1, 2, 10]}), json!(10.0)),
        (
            json!({"type": "float", "min": 1.0, "max": 2.0}),
            json!(1.0000000000000002),
        ),
        (
            json!({"type": "float", "min": -2.0, "max": -1.0}),
            json!(-1.0000000000000002),
        ),
        (
            json!({"type": "float", "min": 1e-100, "max": 2e-100}),
            json!(1.0000000000000002e-100),
        ),
        (json!({"type": "float", "min": 1.5, "max": 1.5}), json!(1.5)),
    ] {
        assert_size(definition, witness)?;
    }
    Ok(())
}

fn assert_size(definition: Value, witness: Value) -> Result<()> {
    let field: Field = serde_json::from_value(definition.clone())?;
    let env = DeviceEnvironment([("V".to_owned(), witness)].into_iter().collect());
    let rendered = env.to_string();
    let value = rendered
        .strip_prefix("V=")
        .and_then(|line| line.strip_suffix('\n'))
        .context("Rendered .env assignment")?;
    assert_eq!(
        EnvironmentSize::value(&field),
        Some(value.chars().count().into()),
        "Wrong maximum for {definition}"
    );
    Ok(())
}

unit_cases! {
    sync firmware_environment_editor_includes_every_declared_setting,
    sync firmware_environment_editor_placeholders_round_trip_without_becoming_settings,
    sync firmware_environment_size_accounts_for_nested_escaping_and_optional_values,
    sync firmware_environment_size_counts_float_signs_exponents_and_round_trip_digits,
}
