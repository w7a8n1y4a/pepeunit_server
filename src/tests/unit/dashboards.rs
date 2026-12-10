use serde_json::json;
use uuid::Uuid;

use crate::entities::dashboards::{
    Dashboard, DashboardSource, DashboardStatistic, DashboardTile, DashboardTileColors, PanelType,
};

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
        show_time: true,
        show_source: true,
        colors: None,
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

unit_cases!(
    sync validates_dashboard_tile_layout_and_source_choices,
    sync validates_dashboard_tile_colors_and_omits_absent_overrides,
);
