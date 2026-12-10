use crate::entities::dashboards::{
    Dashboard, DashboardSource, DashboardStatistic, DashboardTile, PanelType,
};
use uuid::Uuid;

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

unit_cases!(sync validates_dashboard_tile_layout_and_source_choices);
