use anyhow::{Context, Result};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::entities::devices::{
    environment::{DeviceEnvironment, EnvironmentSize},
    payload::Field,
};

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
    sync firmware_environment_size_accounts_for_nested_escaping_and_optional_values,
    sync firmware_environment_size_counts_float_signs_exponents_and_round_trip_digits,
}
