use anyhow::{Context, Result};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::entities::devices::{
    environment::{DeviceEnvironment, EnvironmentSize},
    literal::{JsonLiteralError, ManifestLiteral},
    manifest::Manifest,
    payload::Field,
};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;

const ENVIRONMENT_MANIFEST: &[u8] = br#"contract_version: v1
search:
  type: actor
  name: relay
  platforms: [esp8266]
  description: Wireless relay
env:
  PUC_WIFI_SSID: {type: string, max_length: 32}
  PUC_WIFI_PASS: {type: string, max_length: 64, optional: true, secret: true, example: hidden_password, examples: {"Sample password": hidden_example}}
  PUC_TLS_CA: {type: string, max_length: 4096, optional: true, nullable: true}
  REQUIRED_COUNT: {type: int, min: 0, max: 10}
  OPTIONAL_COUNT: {type: int, min: 0, max: 10, optional: true}
  OPTIONAL_CHOICE: {type: string, max_length: 6, enum: [first, second], optional: true}
  LIMIT: {type: int, min: 0, max: 10, default: 3, examples: {"Upper limit": 10}}
  MODE: {type: string, max_length: 32, nullable: true, default: normal}
  PROFILE:
    type: object
    extra: false
    optional: true
    default: {pin: 4000}
    examples: {"Sample profile": {pin: 9000}}
    fields:
      pin: {type: int, min: 1000, max: 9999, secret: true, example: 8000, examples: {"Sample PIN": 7000}}
      limits: {type: array, max_items: 2, optional: true, items: {type: int, min: 1, max: 60}}
"#;

fn environment_manifest() -> Result<Manifest> {
    UnitManifestRepository::new()?.read(ENVIRONMENT_MANIFEST)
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
    settings.apply_edits(&manifest, draft.as_object().unwrap().clone())?;
    assert!(settings.missing(&manifest).contains(&"PUC_WIFI_SSID"));
    assert!(!settings.0.contains_key("OPTIONAL_COUNT"));
    assert!(!settings.0.contains_key("OPTIONAL_CHOICE"));

    let edits = json!({"PUC_WIFI_SSID": "Home", "PUC_WIFI_PASS": "password", "LIMIT": 4});
    settings.apply_edits(&manifest, edits.as_object().unwrap().clone())?;
    settings.validate(&manifest)?;
    assert!(!settings.missing(&manifest).contains(&"PUC_WIFI_SSID"));
    assert!(settings.to_string().contains("PUC_WIFI_SSID=Home\n"));
    assert!(settings.to_string().contains("PUC_TLS_CA=null\n"));

    let invalid_edit = json!({"OPTIONAL_COUNT": "five"});
    let issue = settings
        .apply_edits(&manifest, invalid_edit.as_object().unwrap().clone())
        .unwrap_err();
    assert_eq!(
        serde_json::to_value(issue.into_issue())?,
        json!({
            "path": ["OPTIONAL_COUNT"], "reason": "type", "actual": "string", "expected": "int"
        })
    );
    settings.validate(&manifest)?;
    Ok(())
}

fn firmware_environment_reports_specific_paths_and_limits() -> Result<()> {
    let manifest = environment_manifest()?;
    for (edits, expected) in [
        (
            json!({"UNKNOWN_FOO": 42}),
            json!({"path": ["UNKNOWN_FOO"], "reason": "unknown"}),
        ),
        (
            json!({"LIMIT": 11}),
            json!({"path": ["LIMIT"], "reason": "number_range", "actual": 11, "min": 0, "max": 10}),
        ),
        (
            json!({"PROFILE": {"pin": 8000, "limits": [1, 80]}}),
            json!({"path": ["PROFILE", "limits", 1], "reason": "number_range", "actual": 80, "min": 1, "max": 60}),
        ),
        (
            json!({"PROFILE": {"pin": 98765}}),
            json!({"path": ["PROFILE", "pin"], "reason": "number_range", "actual": null, "min": 1000, "max": 9999}),
        ),
        (
            json!({"PROFILE": {"pin": 8000, "extra": 6}}),
            json!({"path": ["PROFILE", "extra"], "reason": "unknown"}),
        ),
        (
            json!({"PROFILE": {}}),
            json!({"path": ["PROFILE", "pin"], "reason": "required"}),
        ),
        (
            json!({"PROFILE": {"pin": 8000, "limits": [1, 2, 3]}}),
            json!({"path": ["PROFILE", "limits"], "reason": "item_range", "actual": 3, "min": null, "max": 2}),
        ),
        (
            json!({"PUC_WIFI_SSID": "а".repeat(33)}),
            json!({"path": ["PUC_WIFI_SSID"], "reason": "max_length", "actual": 33, "max": 32}),
        ),
    ] {
        let mut environment = DeviceEnvironment::defaults(&manifest);
        let error = environment
            .apply_edits(&manifest, edits.as_object().unwrap().clone())
            .unwrap_err();
        assert_eq!(serde_json::to_value(error.into_issue())?, expected);
    }
    assert!(matches!(
        ManifestLiteral::parse_json("{\n  \"limit\": }"),
        Err(JsonLiteralError::Syntax {
            line: 2,
            column: 12
        })
    ));
    Ok(())
}

fn firmware_environment_schema_uses_selected_manifest_without_secret_literals() -> Result<()> {
    let yaml = UnitManifestRepository::new()?.environment_schema(ENVIRONMENT_MANIFEST)?;
    let documents = yaml_rust2::YamlLoader::load_from_str(&yaml)?;
    let env = &documents[0]["env"];
    assert_eq!(env["LIMIT"]["default"].as_i64(), Some(3));
    assert_eq!(env["LIMIT"]["examples"]["Upper limit"].as_i64(), Some(10));
    assert_eq!(
        env["PROFILE"]["fields"]["limits"]["items"]["max"].as_i64(),
        Some(60)
    );
    assert_eq!(
        env["PROFILE"]["fields"]["pin"]["secret"].as_bool(),
        Some(true)
    );
    for literal in [
        "hidden_password",
        "hidden_example",
        "4000",
        "7000",
        "8000",
        "9000",
    ] {
        assert!(!yaml.contains(literal));
    }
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
    sync firmware_environment_reports_specific_paths_and_limits,
    sync firmware_environment_schema_uses_selected_manifest_without_secret_literals,
    sync firmware_environment_size_accounts_for_nested_escaping_and_optional_values,
    sync firmware_environment_size_counts_float_signs_exponents_and_round_trip_digits,
}
