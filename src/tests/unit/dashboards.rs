use std::collections::HashMap;

use serde_json::json;
use uuid::Uuid;

use crate::entities::dashboards::{
    Dashboard, DashboardSource, DashboardStatistic, DashboardTile, DashboardTileColors, PanelType,
};
use crate::entities::devices::topics::Direction;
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

fn generates_unit_dashboard_from_topic_declarations_and_live_io_ids() -> anyhow::Result<()> {
    let manifest = UnitManifestRepository::new()?.read(
        br#"
contract_version: v1
search: {type: sensor, name: dashboard-test, platforms: [linux-amd64], description: Test sensor}
input:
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
    let topics: HashMap<_, _> = [Direction::Input, Direction::Output]
        .into_iter()
        .flat_map(|direction| {
            manifest
                .topics(direction)
                .keys()
                .filter(|name| name.as_str() != "missing_io")
                .map(move |name| ((direction, name.clone()), Uuid::new_v4()))
        })
        .collect();
    let tiles = unit_dashboard_tiles(&manifest, &topics, |_, _, _| true);
    assert!(tiles.iter().all(|tile| tile.validate(1).is_ok()));
    assert!(!tiles.iter().any(|tile| tile.title == "Missing io"));
    let tiles = serde_json::to_value(tiles)?;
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
    assert!(panel("RAM used")["sources"][0]["field_path"].is_null());
    assert_eq!(panel("Free RAM")["sources"][0]["last_only"], false);
    assert_eq!(panel("Logs")["sources"][0]["last_only"], false);
    assert_eq!(panel("Room temperature")["unit"], "Cel");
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

unit_cases!(
    sync validates_dashboard_tile_layout_and_source_choices,
    sync validates_dashboard_tile_colors_and_omits_absent_overrides,
    sync validates_dashboard_control_link_and_image_tiles,
    sync validates_dashboard_notes_and_axis_transforms,
    sync generates_unit_dashboard_from_topic_declarations_and_live_io_ids,
);
