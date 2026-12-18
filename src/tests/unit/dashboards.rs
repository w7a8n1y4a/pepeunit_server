use std::{collections::HashMap, fmt::Write};

use serde_json::json;
use uuid::Uuid;

use crate::entities::dashboards::{
    Dashboard, DashboardSource, DashboardStatistic, DashboardTile, DashboardTileColors, PanelType,
};
use crate::entities::devices::{manifest::Manifest, topics::Direction};
use crate::interface_adapters::outbound::documents::unit_manifest::UnitManifestRepository;
use crate::use_cases::dashboards::unit::unit_dashboard_tiles;

fn validates_dashboard_tile_layout_and_source_choices() {
    let source = DashboardSource {
        unit_io_uuid: Uuid::new_v4(),
        last_only: false,
        field_path: Some("environment.temperature".into()),
    };
    let mut tile = DashboardTile {
        uuid: Uuid::new_v4(),
        title: "Температура воздуха".into(),
        kind: PanelType::TimeSeries,
        x: -7,
        y: -3,
        w: 6,
        h: 4,
        unit: Some("°C".into()),
        min: Some(-40.0),
        max: Some(60.0),
        statistic: DashboardStatistic::Last,
        value_format: None,
        show_time: true,
        show_source: true,
        colors: None,
        control: None,
        link: None,
        image_format: None,
        note: None,
        x_transform: None,
        y_transform: None,
        sources: vec![source.clone()],
        pending_bindings: Vec::new(),
    };
    assert!(tile.validate(3).is_ok());
    assert!(!Dashboard::permitted_name("name\nline"));

    tile.w = 0;
    assert!(tile.validate(3).is_err());
    tile.w = 6;

    tile.min = Some(60.0);
    assert!(tile.validate(3).is_err());
    tile.min = Some(-40.0);

    tile.sources.push(source);
    assert!(tile.validate(3).is_err());
    tile.sources.pop();

    tile.statistic = DashboardStatistic::Count;
    assert!(tile.validate(3).is_err());
    tile.kind = PanelType::Stat;
    assert!(tile.validate(3).is_ok());
}

fn validates_dashboard_pending_binding_keys_and_hints() -> anyhow::Result<()> {
    let key = Uuid::new_v4();
    let wire = json!({
        "uuid": Uuid::new_v4(), "title": "Temperature", "type": "stat",
        "x": 0, "y": 0, "w": 5, "h": 3,
        "sources": [{"unit_io_uuid": key, "last_only": false}],
        "pending_bindings": [{"key": key, "topic": "temperature", "direction": "Output"}]
    });
    let tile = serde_json::from_value::<DashboardTile>(wire.clone())?;
    assert!(tile.validate(3).is_ok());
    assert_eq!(
        serde_json::to_value(&tile)?["pending_bindings"],
        wire["pending_bindings"]
    );

    for bindings in [
        json!([{"key": Uuid::nil()}]),
        json!([{"key": Uuid::new_v4()}]),
        json!([{"key": key}, {"key": key}]),
        json!([{"key": key, "repository_name": "Invalid\nname"}]),
        json!([{"key": key, "topic": "x".repeat(513)}]),
    ] {
        let mut invalid = wire.clone();
        invalid["pending_bindings"] = bindings;
        assert!(
            serde_json::from_value::<DashboardTile>(invalid)?
                .validate(3)
                .is_err()
        );
    }
    Ok(())
}

fn validates_dashboard_tile_colors_and_omits_absent_overrides() -> anyhow::Result<()> {
    let original = json!({
        "uuid": Uuid::new_v4(),
        "title": "Temperature",
        "type": "stat",
        "x": 0, "y": 0, "w": 5, "h": 3,
        "sources": []
    });
    let mut tile: DashboardTile = serde_json::from_value(original.clone())?;
    assert!(tile.validate(3).is_ok());
    assert!(tile.colors.is_none());
    assert!(serde_json::to_value(&tile)?.get("colors").is_none());

    let mut solid = original;
    solid["colors"] = json!({"start": "#fF993a"});
    tile = serde_json::from_value(solid.clone())?;
    assert!(tile.validate(3).is_ok());
    assert_eq!(serde_json::to_value(&tile)?["colors"], solid["colors"]);

    tile.colors = Some(DashboardTileColors {
        start: "#001234".into(),
        end: Some("#aBCdEF".into()),
    });
    assert!(tile.validate(3).is_ok());
    assert_eq!(
        serde_json::to_value(&tile)?["colors"],
        json!({"start": "#001234", "end": "#aBCdEF"})
    );

    for invalid in [
        "123456",
        "#abc",
        "#abcdef0",
        "#abcdef\n",
        "#123xyz",
        "#éabcd",
    ] {
        tile.colors = Some(DashboardTileColors {
            start: invalid.into(),
            end: None,
        });
        assert!(tile.validate(3).is_err());
        tile.colors = Some(DashboardTileColors {
            start: "#123456".into(),
            end: Some(invalid.into()),
        });
        assert!(tile.validate(3).is_err());
    }
    Ok(())
}

fn validates_dashboard_control_link_and_image_tiles() -> anyhow::Result<()> {
    let id = Uuid::new_v4();
    let mut wire = json!({
        "uuid": id, "title": "Control", "type": "controls", "x": 0, "y": 0, "w": 5, "h": 3,
        "sources": [],
        "control": {"unit_io_uuid": Uuid::new_v4(), "mode": "toggle",
            "buttons": [{"label": "Low", "payload": "0"}, {"label": "High", "payload": "10"}]}
    });
    let mut tile = serde_json::from_value::<DashboardTile>(wire.clone())?;
    assert!(tile.validate(3).is_ok());
    assert_eq!(serde_json::to_value(&tile)?["control"], wire["control"]);
    let mut colored = wire.clone();
    colored["control"]["buttons"][0]["color"] = json!("#fFa35B");
    let colored_tile = serde_json::from_value::<DashboardTile>(colored.clone())?;
    assert!(colored_tile.validate(3).is_ok());
    assert_eq!(
        serde_json::to_value(&colored_tile)?["control"],
        colored["control"]
    );
    for invalid in ["red", "#abc", "#aBc1234", "#aBc123\n", "#gBc123"] {
        colored["control"]["buttons"][0]["color"] = json!(invalid);
        let colored_tile = serde_json::from_value::<DashboardTile>(colored.clone())?;
        assert!(colored_tile.validate(3).is_err());
    }
    let button = &mut tile.control.as_mut().unwrap().buttons[1];
    button.payload = "0".into();
    assert!(tile.validate(3).is_err());
    tile.control.as_mut().unwrap().buttons[1].payload = "я".repeat(2049);
    assert!(tile.validate(3).is_err());
    tile.kind = PanelType::Stat;
    assert!(tile.validate(3).is_err());

    let input = wire["control"]["unit_io_uuid"].clone();
    wire["control"] = json!({
        "unit_io_uuid": input, "mode": "number", "buttons": [],
        "number": {"minimum": -10.0, "maximum": 10.0, "step": 0.5, "initial": 2.5}
    });
    assert!(
        serde_json::from_value::<DashboardTile>(wire.clone())?
            .validate(3)
            .is_ok()
    );
    wire["control"]["number"]["integer"] = json!(true);
    assert!(
        serde_json::from_value::<DashboardTile>(wire.clone())?
            .validate(3)
            .is_err()
    );
    wire["control"] = json!({
        "unit_io_uuid": input, "mode": "message", "buttons": [], "message_codec": "raw"
    });
    assert!(
        serde_json::from_value::<DashboardTile>(wire.clone())?
            .validate(3)
            .is_ok()
    );
    wire["control"] = json!({
        "unit_io_uuid": input, "mode": "firmware-update", "buttons": []
    });
    let firmware = serde_json::from_value::<DashboardTile>(wire.clone())?;
    assert!(firmware.validate(3).is_ok());
    assert_eq!(serde_json::to_value(&firmware)?["control"], wire["control"]);
    for (field, value) in [
        ("buttons", json!([{"label": "Run", "payload": "0"}])),
        ("message_codec", json!("json")),
        (
            "number",
            json!({"minimum": 0, "maximum": 1, "step": 1, "initial": 0}),
        ),
    ] {
        let mut invalid = wire.clone();
        invalid["control"][field] = value;
        assert!(
            serde_json::from_value::<DashboardTile>(invalid)?
                .validate(3)
                .is_err()
        );
    }
    wire["control"] = json!({
        "unit_io_uuid": input, "mode": "select", "buttons": [{
            "label": "Run", "payload": "0", "linked_commands": [{
                "unit_io_uuid": Uuid::new_v4(), "payload": "AAE="
            }]
        }]
    });
    let linked = serde_json::from_value::<DashboardTile>(wire.clone())?;
    assert!(linked.validate(3).is_ok());
    assert_eq!(serde_json::to_value(&linked)?["control"], wire["control"]);
    wire["control"]["buttons"][0]["linked_commands"][0]["unit_io_uuid"] = json!(Uuid::nil());
    assert!(
        serde_json::from_value::<DashboardTile>(wire.clone())?
            .validate(3)
            .is_err()
    );

    wire.as_object_mut().unwrap().remove("control");
    wire["type"] = json!("link");
    for url in [
        "/library/docs?lang=ru",
        "https://example.org/",
        "http://localhost/",
    ] {
        wire["link"] = json!({"url": url});
        let tile = serde_json::from_value::<DashboardTile>(wire.clone())?;
        assert!(tile.validate(3).is_ok(), "Link should be valid: {url}");
    }
    wire["link"] = json!({"url": format!("#tile={id}")});
    assert!(
        serde_json::from_value::<DashboardTile>(wire.clone())?
            .validate(3)
            .is_ok()
    );
    for url in [
        "javascript:alert(1)",
        "//example.org/",
        "https:///example.org/",
        "https://user:pass@example.org/",
        "https://example.org/\n",
        "/\\example.org",
        "#tile=invalid",
    ] {
        wire["link"] = json!({"url": url});
        let tile = serde_json::from_value::<DashboardTile>(wire.clone())?;
        assert!(tile.validate(3).is_err(), "Link should be rejected: {url}");
    }

    wire.as_object_mut().unwrap().remove("link");
    wire["type"] = json!("image");
    assert!(
        serde_json::from_value::<DashboardTile>(wire.clone())?
            .validate(3)
            .is_err()
    );
    wire["sources"] = json!([{"unit_io_uuid": Uuid::new_v4(), "last_only": true}]);
    let default_image = serde_json::from_value::<DashboardTile>(wire.clone())?;
    assert!(default_image.validate(3).is_ok());
    assert!(
        serde_json::to_value(&default_image)?
            .get("image_format")
            .is_none()
    );
    for format in ["png", "jpeg"] {
        wire["image_format"] = json!(format);
        let image = serde_json::from_value::<DashboardTile>(wire.clone())?;
        assert!(image.validate(3).is_ok());
        assert_eq!(serde_json::to_value(&image)?["image_format"], format);
    }
    wire["image_format"] = json!("gif");
    assert!(serde_json::from_value::<DashboardTile>(wire.clone()).is_err());
    wire["image_format"] = json!("jpeg");
    wire["type"] = json!("stat");
    assert!(
        serde_json::from_value::<DashboardTile>(wire)?
            .validate(3)
            .is_err()
    );
    Ok(())
}

fn validates_dashboard_notes_and_axis_transforms() -> anyhow::Result<()> {
    let mut wire = json!({
        "uuid": Uuid::new_v4(), "title": "Board", "type": "timeseries",
        "x": 0, "y": 0, "w": 5, "h": 3,
        "sources": [{"unit_io_uuid": Uuid::new_v4(), "last_only": false}]
    });
    let decode = |value: &serde_json::Value| serde_json::from_value::<DashboardTile>(value.clone());
    let legacy = serde_json::to_value(decode(&wire)?)?;
    for field in ["x_transform", "y_transform", "note"] {
        assert!(legacy.get(field).is_none());
    }

    wire["x_transform"] = json!({"formula": "(N - 1) / (N + 1)"});
    let tile = decode(&wire)?;
    assert!(tile.validate(3).is_ok());
    assert_eq!(
        serde_json::to_value(tile)?["x_transform"],
        wire["x_transform"]
    );

    wire["y_transform"] = json!({"unit": "mm[Hg]"});
    assert!(decode(&wire)?.validate(3).is_err());
    wire["type"] = json!("xychart");
    let tile = decode(&wire)?;
    assert!(tile.validate(3).is_ok());
    assert_eq!(
        serde_json::to_value(tile)?["y_transform"],
        wire["y_transform"]
    );

    for invalid in [
        json!({}),
        json!({"unit": "Pa", "formula": "N"}),
        json!({"unit": "Pa", "formula": null}),
    ] {
        wire["x_transform"] = invalid;
        assert!(decode(&wire).is_err());
    }
    for invalid in [
        json!({"formula": "N".repeat(257)}),
        json!({"unit": " "}),
        json!({"unit": "x".repeat(33)}),
    ] {
        wire["x_transform"] = invalid;
        assert!(decode(&wire)?.validate(3).is_err());
    }

    wire["type"] = json!("note");
    wire["note"] = json!("First line\nВторая строка");
    wire["x_transform"] = json!({"unit": "Pa"});
    wire["y_transform"] = serde_json::Value::Null;
    assert!(decode(&wire)?.validate(3).is_err());
    wire["x_transform"] = serde_json::Value::Null;
    assert!(decode(&wire)?.validate(3).is_err());
    wire["sources"] = json!([]);
    let tile = decode(&wire)?;
    assert!(tile.validate(3).is_ok());
    assert_eq!(serde_json::to_value(tile)?["note"], wire["note"]);
    wire["note"] = json!("я".repeat(4096));
    assert!(decode(&wire)?.validate(3).is_ok());
    for invalid in [
        json!(null),
        json!(" \n"),
        json!("я".repeat(4097)),
        json!("control\0character"),
    ] {
        wire["note"] = invalid;
        assert!(decode(&wire)?.validate(3).is_err());
    }
    Ok(())
}

fn dashboard_topics(manifest: &Manifest) -> HashMap<(Direction, String), Uuid> {
    [Direction::Input, Direction::Output]
        .into_iter()
        .flat_map(|direction| {
            manifest
                .topics(direction)
                .keys()
                .map(move |name| ((direction, name.clone()), Uuid::new_v4()))
        })
        .collect()
}

fn right(tile: &DashboardTile) -> i32 {
    tile.x + tile.w as i32
}

fn bottom(tile: &DashboardTile) -> i32 {
    tile.y + tile.h as i32
}

fn tile_named<'a>(tiles: &'a [DashboardTile], title: &str) -> &'a DashboardTile {
    tiles
        .iter()
        .find(|tile| tile.title == title)
        .unwrap_or_else(|| panic!("Missing tile: {title}"))
}

fn assert_valid_generated_layout(tiles: &[DashboardTile]) {
    for (index, tile) in tiles.iter().enumerate() {
        assert!(tile.validate(1).is_ok(), "Invalid tile: {}", tile.title);
        for other in &tiles[index + 1..] {
            assert!(
                right(tile) <= other.x
                    || right(other) <= tile.x
                    || bottom(tile) <= other.y
                    || bottom(other) <= tile.y,
                "Overlapping tiles: {} and {}",
                tile.title,
                other.title,
            );
        }
    }
    let width =
        tiles.iter().map(right).max().unwrap() - tiles.iter().map(|tile| tile.x).min().unwrap();
    let height =
        tiles.iter().map(bottom).max().unwrap() - tiles.iter().map(|tile| tile.y).min().unwrap();
    let panel_area = tiles.iter().map(|tile| tile.w * tile.h).sum::<u32>();
    assert_eq!(
        panel_area,
        (width * height) as u32,
        "Generated board contains empty space",
    );
    assert!(
        width <= 2 * height && height <= 2 * width,
        "Expected a compact board, got {width} by {height}",
    );
}

fn generates_unit_dashboard_from_topic_declarations_and_live_io_ids() -> anyhow::Result<()> {
    let manifest = UnitManifestRepository::new()?.read(
        br#"
contract_version: v1
search: {type: sensor, name: dashboard-test, platforms: [linux-amd64], description: Test sensor}
input:
  calibrate:
    type: int
    examples:
      Set baseline: 1
  pairing:
    type: object
    qos: 0
    examples:
      Open pairing: {seconds: 60}
    fields:
      seconds: {type: int, min: 0, max: 254}
output:
  room_temperature: {type: float, unit: Cel}
  readings:
    type: object
    fields:
      value: {type: float}
  missing_io: {type: int}
"#,
    )?;
    let mut topics = dashboard_topics(&manifest);
    topics.remove(&(Direction::Output, "missing_io".into()));
    let tiles = unit_dashboard_tiles(&manifest, &topics, |_, _, _| true);
    assert_valid_generated_layout(&tiles);
    assert!(
        !tiles
            .iter()
            .any(|tile| { matches!(tile.title.as_str(), "Missing io" | "Free RAM" | "Total RAM") })
    );
    let about = tile_named(&tiles, "About");
    let logs = tile_named(&tiles, "Logs");
    let gauge = tile_named(&tiles, "RAM used");
    let state_stats =
        ["Device time", "Uptime", "IP address", "Version"].map(|title| tile_named(&tiles, title));
    let basic_commands = [
        "Reset",
        "Update environment",
        "Update firmware",
        "Update I/O topics",
        "Sync logs",
    ]
    .map(|title| tile_named(&tiles, title));
    for stat in state_stats {
        assert!(stat.kind == PanelType::Stat);
        assert_eq!(stat.y, state_stats[0].y);
        assert!(bottom(about) <= stat.y);
        assert!(bottom(stat) <= gauge.y);
        for command in basic_commands {
            assert!(right(command) <= stat.x);
        }
    }
    assert!(about.kind == PanelType::Note);
    assert!(basic_commands.iter().all(|tile| about.x == tile.x));
    assert!(
        basic_commands
            .windows(2)
            .all(|pair| bottom(pair[0]) <= pair[1].y)
    );
    assert!(bottom(gauge) <= logs.y);
    assert_eq!(logs.x, state_stats[0].x);
    assert!(logs.w > state_stats.iter().map(|tile| tile.w).max().unwrap());
    assert!(right(about) >= right(logs));
    let first_custom = tile_named(&tiles, "Calibrate");
    let second_custom = tile_named(&tiles, "Pairing");
    let standard_bottom = basic_commands
        .into_iter()
        .chain([about, logs])
        .map(bottom)
        .max()
        .unwrap();
    assert!(standard_bottom <= first_custom.y);
    assert_eq!(first_custom.y, second_custom.y);
    assert!(right(first_custom) <= second_custom.x);
    let scalar = tile_named(&tiles, "Room temperature");
    let structured = tile_named(&tiles, "Readings");
    assert!(bottom(first_custom).max(bottom(second_custom)) <= scalar.y);
    assert!(bottom(scalar) <= structured.y);
    assert!(scalar.h < structured.h);

    let tiles = serde_json::to_value(&tiles)?;
    let panel = |title: &str| {
        tiles
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["title"] == title)
            .unwrap()
    };
    let state = topics[&(Direction::Output, "state".into())];
    assert_eq!(
        panel("Version")["sources"][0],
        json!({
            "unit_io_uuid": state, "field_path": "pu_tag_version", "last_only": true,
        })
    );
    assert_eq!(panel("Device time")["value_format"], "datetime-ms");
    assert_eq!(panel("Uptime")["value_format"], "duration-ms");
    assert_eq!(
        panel("IP address")["sources"][0]["field_path"],
        "network.ip"
    );
    assert_eq!(panel("RAM used")["type"], "bargauge");
    assert_eq!(panel("RAM used")["unit"], "%");
    assert_eq!(panel("RAM used")["min"], 0.0);
    assert_eq!(panel("RAM used")["max"], 100.0);
    assert_eq!(
        panel("RAM used")["x_transform"]["formula"],
        "100 * (memory.ram_size - memory.ram_free) / memory.ram_size",
    );
    assert!(panel("RAM used")["sources"][0]["field_path"].is_null());
    assert_eq!(panel("RAM used")["sources"][0]["last_only"], true);
    assert_eq!(panel("Logs")["sources"][0]["last_only"], false);
    assert_eq!(panel("Room temperature")["type"], "stat");
    assert_eq!(panel("Room temperature")["unit"], "Cel");
    assert_eq!(panel("Room temperature")["sources"][0]["last_only"], true);
    assert_eq!(panel("Readings")["type"], "text");
    assert_eq!(panel("Readings")["sources"][0]["last_only"], true);
    assert_eq!(
        panel("Update firmware")["control"]["mode"],
        "firmware-update"
    );
    assert_eq!(
        panel("Reset")["control"]["buttons"][0]["payload"],
        r#"{"command":"Reset"}"#
    );
    assert_eq!(
        panel("Pairing")["control"]["buttons"],
        json!([
            {"label": "Open pairing", "payload": "{\"seconds\":60}"},
        ])
    );
    Ok(())
}

fn preserves_unit_dashboard_sections_at_the_tile_limit() -> anyhow::Result<()> {
    let mut document = String::from(
        "contract_version: v1\nsearch: {type: sensor, name: dashboard-limit, platforms: [linux-amd64], description: Test sensor}\ninput:\n",
    );
    for index in 0..Dashboard::MAX_TILES {
        writeln!(
            document,
            "  command_{index:02}:\n    type: int\n    examples:\n      Run: 1",
        )?;
    }
    document.push_str("output:\n");
    for index in 0..Dashboard::MAX_TILES {
        writeln!(document, "  sensor_{index:02}: {{type: float}}")?;
    }
    let manifest = UnitManifestRepository::new()?.read(document.as_bytes())?;
    let tiles = unit_dashboard_tiles(&manifest, &dashboard_topics(&manifest), |_, _, _| true);
    assert_eq!(tiles.len(), Dashboard::MAX_TILES);
    assert_valid_generated_layout(&tiles);
    assert!(
        tile_named(&tiles, "About")
            .note
            .as_deref()
            .is_some_and(|note| note.contains("limits"))
    );
    let logs = tile_named(&tiles, "Logs");
    let commands = tiles
        .iter()
        .filter(|tile| tile.title.starts_with("Command "))
        .collect::<Vec<_>>();
    let outputs = tiles
        .iter()
        .filter(|tile| tile.title.starts_with("Sensor "))
        .collect::<Vec<_>>();
    assert!(commands.len() >= 2 && !outputs.is_empty());
    assert_eq!(commands[0].title, "Command 00");
    assert_eq!(outputs[0].title, "Sensor 00");
    assert!(bottom(logs) <= commands[0].y);
    assert_eq!(commands[0].y, commands[1].y);
    assert!(commands.windows(2).all(|pair| {
        pair[0].title < pair[1].title && (pair[0].y, pair[0].x) < (pair[1].y, pair[1].x)
    }));
    let last_command = commands.into_iter().map(bottom).max().unwrap();
    assert!(outputs.into_iter().all(|tile| last_command <= tile.y));
    Ok(())
}

unit_cases!(
    sync validates_dashboard_tile_layout_and_source_choices,
    sync validates_dashboard_pending_binding_keys_and_hints,
    sync validates_dashboard_tile_colors_and_omits_absent_overrides,
    sync validates_dashboard_control_link_and_image_tiles,
    sync validates_dashboard_notes_and_axis_transforms,
    sync generates_unit_dashboard_from_topic_declarations_and_live_io_ids,
    sync preserves_unit_dashboard_sections_at_the_tile_limit,
);
