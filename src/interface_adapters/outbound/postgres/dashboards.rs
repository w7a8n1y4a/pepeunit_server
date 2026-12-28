use anyhow::{Context, Result};
use chrono::{NaiveDateTime, Utc};
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use sqlx::{AssertSqlSafe, PgConnection, Postgres, QueryBuilder};
use uuid::Uuid;

use super::{
    PostgresStore,
    listing::{append_page, search_patterns, sort_direction},
};
use crate::entities::{
    dashboards::{
        Dashboard, DashboardBindingHint, DashboardControl, DashboardImageFormat, DashboardLink,
        DashboardPreviewTile, DashboardSource, DashboardStatFormat, DashboardStatistic,
        DashboardSummary, DashboardTile, DashboardTileColors, DashboardValueTransform, PanelType,
        table_column_visible_by_default,
    },
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    dashboards::{
        DashboardFilter, DashboardStore, DashboardUpdate,
        management::{invalid_dashboard, revision_conflict},
    },
    errors::{ApplicationError, Fault},
    pagination::{Page, Paged},
};

#[derive(sqlx::FromRow)]
struct DashboardRow {
    uuid: Uuid,
    name: String,
    create_datetime: NaiveDateTime,
    creator_uuid: Option<Uuid>,
    revision: Option<i32>,
    settings: Option<String>,
}

impl DashboardRow {
    const COLUMNS: &str = "uuid, name, create_datetime, creator_uuid,
        CASE WHEN sync_status = 'Native' THEN inc_last_version END AS revision,
        CASE WHEN sync_status = 'Native' THEN sync_error END AS settings";

    fn filter_list(query: &mut QueryBuilder<Postgres>, creator: Uuid, patterns: &[String]) {
        query
            .push(" WHERE creator_uuid = ")
            .push_bind(creator)
            .push(" AND name ILIKE ALL(")
            .push_bind(patterns)
            .push("::text[])");
    }

    fn into_dashboard(self) -> Result<(Dashboard, IndexMap<Uuid, TileSettings>)> {
        let board = self
            .settings
            .as_deref()
            .map(serde_json::from_str::<BoardSettings>)
            .transpose()
            .context("Read stored dashboard configuration")?
            .unwrap_or_default();
        let dashboard = Dashboard {
            uuid: self.uuid,
            name: self.name,
            create_datetime: self.create_datetime,
            creator_uuid: self.creator_uuid,
            revision: self.revision.unwrap_or_default(),
            time_range_seconds: board.time_range_seconds,
            refresh_seconds: board.refresh_seconds,
            tiles: Vec::new(),
        };
        Ok((dashboard, board.tiles))
    }
}

#[derive(Deserialize, Serialize)]
struct BoardSettings {
    time_range_seconds: u32,
    refresh_seconds: u32,
    tiles: IndexMap<Uuid, TileSettings>,
}

impl BoardSettings {
    fn from_tiles(time_range_seconds: u32, refresh_seconds: u32, tiles: &[DashboardTile]) -> Self {
        Self {
            time_range_seconds,
            refresh_seconds,
            tiles: tiles
                .iter()
                .map(|tile| (tile.uuid, TileSettings::from_tile(tile)))
                .collect(),
        }
    }
}

impl Default for BoardSettings {
    fn default() -> Self {
        Self {
            time_range_seconds: Dashboard::DEFAULT_RANGE,
            refresh_seconds: Dashboard::DEFAULT_REFRESH,
            tiles: IndexMap::new(),
        }
    }
}

#[derive(Deserialize, Serialize)]
struct TileSettings {
    x: i32,
    y: i32,
    w: u32,
    h: u32,
    unit: Option<String>,
    min: Option<f64>,
    max: Option<f64>,
    statistic: DashboardStatistic,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    value_format: Option<DashboardStatFormat>,
    #[serde(default = "table_column_visible_by_default")]
    show_time: bool,
    #[serde(default)]
    show_source: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    colors: Option<DashboardTileColors>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    control: Option<DashboardControl>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    link: Option<DashboardLink>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    image_format: Option<DashboardImageFormat>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    note: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    x_transform: Option<DashboardValueTransform>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    y_transform: Option<DashboardValueTransform>,
    sources: IndexMap<Uuid, Option<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pending_bindings: Vec<DashboardBindingHint>,
    #[serde(default, skip_serializing_if = "IndexMap::is_empty")]
    pending_source_last_only: IndexMap<Uuid, bool>,
}

impl TileSettings {
    fn from_tile(tile: &DashboardTile) -> Self {
        Self {
            x: tile.x,
            y: tile.y,
            w: tile.w,
            h: tile.h,
            unit: tile.unit.clone(),
            min: tile.min,
            max: tile.max,
            statistic: tile.statistic,
            value_format: tile.value_format,
            show_time: tile.show_time,
            show_source: tile.show_source,
            colors: tile.colors.clone(),
            control: tile.control.clone(),
            link: tile.link.clone(),
            image_format: tile.image_format,
            note: tile.note.clone(),
            x_transform: tile.x_transform.clone(),
            y_transform: tile.y_transform.clone(),
            sources: tile
                .sources
                .iter()
                .map(|source| (source.unit_io_uuid, source.field_path.clone()))
                .collect(),
            pending_bindings: tile.pending_bindings.clone(),
            pending_source_last_only: tile
                .sources
                .iter()
                .filter(|source| tile.binding_is_pending(source.unit_io_uuid))
                .map(|source| (source.unit_io_uuid, source.last_only))
                .collect(),
        }
    }

    fn default_at(index: usize) -> Self {
        let column = [0, 4, -4][index % 3];
        Self {
            x: column - 2,
            y: (index / 3) as i32 * 3 - 1,
            w: 4,
            h: 3,
            unit: None,
            min: None,
            max: None,
            statistic: DashboardStatistic::Last,
            value_format: None,
            show_time: table_column_visible_by_default(),
            show_source: false,
            colors: None,
            control: None,
            link: None,
            image_format: None,
            note: None,
            x_transform: None,
            y_transform: None,
            sources: IndexMap::new(),
            pending_bindings: Vec::new(),
            pending_source_last_only: IndexMap::new(),
        }
    }
}

#[derive(sqlx::FromRow)]
struct PanelRow {
    uuid: Uuid,
    kind: String,
    title: String,
}

#[derive(sqlx::FromRow)]
struct PreviewPanelRow {
    dashboard_uuid: Uuid,
    uuid: Uuid,
    kind: String,
}

#[derive(sqlx::FromRow)]
struct PanelSourceRow {
    panel_uuid: Uuid,
    unit_io_uuid: Uuid,
    last_only: bool,
}

impl DashboardStore for PostgresStore {
    async fn insert_dashboard(&self, dashboard: Dashboard) -> Result<Dashboard, ApplicationError> {
        let mut transaction = self
            .pool
            .begin()
            .await
            .context("Start dashboard creation")?;
        stage_dashboard(&mut transaction, &dashboard).await?;
        transaction
            .commit()
            .await
            .context("Commit dashboard creation")?;
        Ok(dashboard)
    }

    async fn find_dashboard(&self, uuid: Uuid) -> Result<Option<Dashboard>> {
        let mut transaction = self.read_snapshot().await?;
        let result = read_dashboard(&mut transaction, uuid).await?;
        transaction.commit().await?;
        Ok(result)
    }

    async fn list_dashboards(
        &self,
        creator: Uuid,
        filter: DashboardFilter,
        page: Page,
    ) -> Result<Paged<DashboardSummary>> {
        let patterns = search_patterns(&filter.search);
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM dashboards");
        DashboardRow::filter_list(&mut count, creator, &patterns);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await?;

        let mut query = QueryBuilder::new("SELECT ");
        query.push(DashboardRow::COLUMNS).push(" FROM dashboards");
        DashboardRow::filter_list(&mut query, creator, &patterns);
        query
            .push(" ORDER BY create_datetime ")
            .push(sort_direction(filter.order))
            .push(", uuid");
        append_page(&mut query, page);
        let items = query
            .build_query_as::<DashboardRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List dashboards")?;
        let mut panels = IndexMap::<Uuid, IndexMap<Uuid, PanelType>>::new();
        if !items.is_empty() {
            let uuids: Vec<_> = items.iter().map(|row| row.uuid).collect();
            let rows = sqlx::query_as::<_, PreviewPanelRow>(
                "SELECT dashboard_uuid, uuid, type AS kind FROM dashboard_panels
                 WHERE dashboard_uuid = ANY($1) ORDER BY dashboard_uuid, create_datetime, uuid",
            )
            .bind(uuids)
            .fetch_all(&mut *transaction)
            .await
            .context("Read dashboard previews")?;
            for row in rows {
                if let Ok(kind) = row.kind.parse() {
                    panels
                        .entry(row.dashboard_uuid)
                        .or_default()
                        .insert(row.uuid, kind);
                }
            }
        }
        transaction.commit().await?;
        Ok(Paged {
            total_count,
            items: items
                .into_iter()
                .map(|row| {
                    let (dashboard, saved) = row.into_dashboard()?;
                    let kinds = panels.swap_remove(&dashboard.uuid).unwrap_or_default();
                    let preview = order_panel_settings(kinds, saved)
                        .into_iter()
                        .map(|(kind, settings)| DashboardPreviewTile {
                            kind,
                            x: settings.x,
                            y: settings.y,
                            w: settings.w,
                            h: settings.h,
                            colors: settings.colors,
                        })
                        .collect();
                    Ok(DashboardSummary { dashboard, preview })
                })
                .collect::<Result<_>>()?,
        })
    }

    async fn delete_dashboard(&self, uuid: Uuid) -> Result<()> {
        sqlx::query("DELETE FROM dashboards WHERE uuid = $1")
            .bind(uuid)
            .execute(&self.pool)
            .await
            .context("Delete dashboard")?;
        Ok(())
    }

    async fn update_dashboard(
        &self,
        uuid: Uuid,
        creator: Uuid,
        update: DashboardUpdate,
    ) -> Result<Dashboard, ApplicationError> {
        let revision = update
            .revision
            .checked_add(1)
            .ok_or_else(revision_conflict)?;
        let settings = BoardSettings::from_tiles(
            update.time_range_seconds,
            update.refresh_seconds,
            &update.tiles,
        );
        let settings = serde_json::to_string(&settings).context("Encode dashboard settings")?;
        let mut transaction = self.pool.begin().await.context("Start dashboard update")?;
        let created: Option<NaiveDateTime> = sqlx::query_scalar(
            "UPDATE dashboards SET name = $3, inc_last_version = $4, sync_status = 'Native',
                 sync_error = $5, dashboard_url = NULL, sync_last_datetime = NULL
             WHERE uuid = $1 AND creator_uuid = $2
               AND CASE WHEN sync_status = 'Native' THEN COALESCE(inc_last_version, 0) ELSE 0 END = $6
             RETURNING create_datetime",
        )
        .bind(uuid)
        .bind(creator)
        .bind(&update.name)
        .bind(revision)
        .bind(settings)
        .bind(update.revision)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| {
            if error.as_database_error().and_then(|error| error.constraint()) == Some("dashboards_creator_name_key") {
                ApplicationError::from(name_conflict())
            } else {
                ApplicationError::from(anyhow::Error::new(error).context("Update dashboard"))
            }
        })?;
        let create_datetime = created.ok_or_else(revision_conflict)?;

        sqlx::query("DELETE FROM dashboard_panels WHERE dashboard_uuid = $1")
            .bind(uuid)
            .execute(&mut *transaction)
            .await
            .context("Replace dashboard tiles")?;
        insert_tiles(&mut transaction, uuid, creator, &update.tiles).await?;
        transaction.commit().await.context("Commit dashboard")?;
        Ok(Dashboard {
            uuid,
            name: update.name,
            create_datetime,
            creator_uuid: Some(creator),
            revision,
            time_range_seconds: update.time_range_seconds,
            refresh_seconds: update.refresh_seconds,
            tiles: update.tiles,
        })
    }

    async fn maximum_unit_ios_per_panel(&self) -> Result<i32> {
        sqlx::query_scalar(
            "SELECT pu_datapipe_limit_unit_io_per_one_panel FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read the tile source limit")
    }
}

async fn insert_tiles(
    connection: &mut PgConnection,
    uuid: Uuid,
    creator: Uuid,
    tiles: &[DashboardTile],
) -> Result<(), ApplicationError> {
    let now = Utc::now().naive_utc();
    if !tiles.is_empty() {
        let mut query = QueryBuilder::new(
            "INSERT INTO dashboard_panels (uuid, type, title, create_datetime, dashboard_uuid) ",
        );
        query.push_values(tiles, |mut row, tile| {
            row.push_bind(tile.uuid)
                .push_bind(tile.kind.as_ref())
                .push_bind(&tile.title)
                .push_bind(now)
                .push_bind(uuid);
        });
        let inserted = query
            .push(" ON CONFLICT (uuid) DO NOTHING")
            .build()
            .execute(&mut *connection)
            .await
            .context("Store dashboard tiles")?;
        if inserted.rows_affected() != tiles.len() as u64 {
            return Err(invalid_dashboard("A tile identifier is already in use").into());
        }
    }
    let sources = tiles
        .iter()
        .flat_map(|tile| {
            tile.sources
                .iter()
                .filter(|source| !tile.binding_is_pending(source.unit_io_uuid))
                .map(|source| (tile.uuid, source))
        })
        .collect::<Vec<_>>();
    if !sources.is_empty() {
        let mut query = QueryBuilder::new(
            "INSERT INTO mtm_panels_unit_ios (uuid, dashboard_panels_uuid, unit_io_uuid,
                creator_uuid, create_datetime, is_last_data) ",
        );
        query.push_values(sources, |mut row, (tile, source)| {
            row.push_bind(Uuid::new_v4())
                .push_bind(tile)
                .push_bind(source.unit_io_uuid)
                .push_bind(creator)
                .push_bind(now)
                .push_bind(source.last_only);
        });
        query
            .build()
            .execute(&mut *connection)
            .await
            .context("Store dashboard sources")?;
    }
    Ok(())
}

fn name_conflict() -> Fault {
    Fault::invalid(
        ErrorCode::DashboardNameNotUnique,
        "Dashboard name is already in use",
    )
}

fn order_panel_settings<T>(
    mut panels: IndexMap<Uuid, T>,
    saved: IndexMap<Uuid, TileSettings>,
) -> Vec<(T, TileSettings)> {
    let mut ordered = Vec::with_capacity(panels.len());
    ordered.extend(
        saved.into_iter().filter_map(|(uuid, settings)| {
            panels.shift_remove(&uuid).map(|panel| (panel, settings))
        }),
    );
    let offset = ordered.len();
    ordered.extend(
        panels
            .into_values()
            .enumerate()
            .map(|(index, panel)| (panel, TileSettings::default_at(offset + index))),
    );
    ordered
}

fn tile_from_rows(
    panel: PanelRow,
    kind: PanelType,
    settings: TileSettings,
    by_panel: &mut IndexMap<Uuid, Vec<PanelSourceRow>>,
) -> DashboardTile {
    let mut bindings: IndexMap<_, _> = by_panel
        .shift_remove(&panel.uuid)
        .unwrap_or_default()
        .into_iter()
        .map(|binding| (binding.unit_io_uuid, binding))
        .collect();
    let mut sources = Vec::with_capacity(bindings.len());
    for (unit_io_uuid, field_path) in settings.sources {
        let last_only = bindings
            .shift_remove(&unit_io_uuid)
            .map(|binding| binding.last_only)
            .or_else(|| {
                settings
                    .pending_source_last_only
                    .get(&unit_io_uuid)
                    .copied()
            });
        if let Some(last_only) = last_only {
            sources.push(DashboardSource {
                unit_io_uuid,
                last_only,
                field_path,
            });
        }
    }
    sources.extend(bindings.into_values().map(|binding| DashboardSource {
        unit_io_uuid: binding.unit_io_uuid,
        last_only: binding.last_only,
        field_path: None,
    }));
    DashboardTile {
        uuid: panel.uuid,
        title: panel.title,
        kind,
        x: settings.x,
        y: settings.y,
        w: settings.w,
        h: settings.h,
        unit: settings.unit,
        min: settings.min,
        max: settings.max,
        statistic: settings.statistic,
        value_format: settings.value_format,
        show_time: settings.show_time,
        show_source: settings.show_source,
        colors: settings.colors,
        control: settings.control,
        link: settings.link,
        image_format: settings.image_format,
        note: settings.note,
        x_transform: settings.x_transform,
        y_transform: settings.y_transform,
        sources,
        pending_bindings: settings.pending_bindings,
    }
}

pub(super) async fn stage_dashboard(
    connection: &mut PgConnection,
    dashboard: &Dashboard,
) -> Result<(), ApplicationError> {
    let settings = BoardSettings::from_tiles(
        dashboard.time_range_seconds,
        dashboard.refresh_seconds,
        &dashboard.tiles,
    );
    let inserted = sqlx::query(
        "INSERT INTO dashboards (uuid, name, create_datetime, creator_uuid,
                sync_status, inc_last_version, sync_error)
             VALUES ($1, $2, $3, $4, 'Native', 0, $5)
             ON CONFLICT ON CONSTRAINT dashboards_creator_name_key DO NOTHING",
    )
    .bind(dashboard.uuid)
    .bind(&dashboard.name)
    .bind(dashboard.create_datetime)
    .bind(dashboard.creator_uuid)
    .bind(serde_json::to_string(&settings).context("Encode dashboard")?)
    .execute(&mut *connection)
    .await
    .context("Create dashboard")?;
    if inserted.rows_affected() == 0 {
        return Err(name_conflict().into());
    }
    if !dashboard.tiles.is_empty() {
        let creator = dashboard
            .creator_uuid
            .context("A dashboard with tiles needs a creator")?;
        insert_tiles(connection, dashboard.uuid, creator, &dashboard.tiles).await?;
    }
    Ok(())
}

pub(super) async fn read_dashboard(
    connection: &mut PgConnection,
    uuid: Uuid,
) -> Result<Option<Dashboard>> {
    let row: Option<DashboardRow> = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT {} FROM dashboards WHERE uuid = $1",
        DashboardRow::COLUMNS
    )))
    .bind(uuid)
    .fetch_optional(&mut *connection)
    .await
    .context("Read dashboard")?;
    let Some(row) = row else {
        return Ok(None);
    };
    let (mut dashboard, saved) = row.into_dashboard()?;
    let panels = sqlx::query_as::<_, PanelRow>(
        "SELECT uuid, type AS kind, title FROM dashboard_panels
             WHERE dashboard_uuid = $1 ORDER BY create_datetime, uuid",
    )
    .bind(uuid)
    .fetch_all(&mut *connection)
    .await
    .context("Read dashboard tiles")?;
    let rows = sqlx::query_as::<_, PanelSourceRow>(
        "SELECT assignments.dashboard_panels_uuid AS panel_uuid, assignments.unit_io_uuid,
                    assignments.is_last_data AS last_only
             FROM mtm_panels_unit_ios AS assignments
             JOIN dashboard_panels AS panels ON panels.uuid = assignments.dashboard_panels_uuid
             WHERE panels.dashboard_uuid = $1 AND assignments.unit_io_uuid IS NOT NULL
             ORDER BY assignments.create_datetime, assignments.uuid",
    )
    .bind(uuid)
    .fetch_all(&mut *connection)
    .await
    .context("Read dashboard sources")?;

    let mut by_panel: IndexMap<Uuid, Vec<PanelSourceRow>> = IndexMap::new();
    for row in rows {
        by_panel.entry(row.panel_uuid).or_default().push(row);
    }
    let panels = panels
        .into_iter()
        .filter_map(|panel| {
            let kind = panel.kind.parse::<PanelType>().ok()?;
            Some((panel.uuid, (panel, kind)))
        })
        .collect();
    dashboard.tiles = order_panel_settings(panels, saved)
        .into_iter()
        .map(|((panel, kind), settings)| tile_from_rows(panel, kind, settings, &mut by_panel))
        .collect();
    Ok(Some(dashboard))
}
