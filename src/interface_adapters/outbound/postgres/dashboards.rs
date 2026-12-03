use anyhow::{Context, Result};
use chrono::NaiveDateTime;
use indexmap::IndexMap;
use sqlx::{AssertSqlSafe, Postgres, QueryBuilder};
use uuid::Uuid;

use super::{
    PostgresStore,
    listing::{append_page, search_patterns, sort_direction},
    topics::UnitIoDetailsRow,
};
use crate::entities::{
    dashboards::{
        Dashboard, DashboardPanel, DashboardPanelView, DashboardStatus, PanelType, PanelUnitIo,
        PanelUnitIoOptions,
    },
    devices::topics::UnitIo,
    shared::error_code::ErrorCode,
};
use crate::use_cases::{
    dashboards::{
        AttachPanelUnitIo, DashboardFilter, DashboardPanelStore, DashboardStore, PanelAttachment,
    },
    errors::{ApplicationError, Fault},
    pagination::{Page, Paged},
};

#[derive(sqlx::FromRow)]
struct DashboardRow {
    uuid: Uuid,
    grafana_uuid: Uuid,
    name: String,
    dashboard_url: Option<String>,
    inc_last_version: Option<i32>,
    sync_status: Option<String>,
    sync_error: Option<String>,
    sync_last_datetime: Option<NaiveDateTime>,
    create_datetime: NaiveDateTime,
    creator_uuid: Option<Uuid>,
}

impl DashboardRow {
    const COLUMNS: &str = "uuid, grafana_uuid, name, dashboard_url, inc_last_version, sync_status,
        sync_error, sync_last_datetime, create_datetime, creator_uuid";

    fn filter_list(query: &mut QueryBuilder<Postgres>, creator: Uuid, patterns: &[String]) {
        query
            .push(" WHERE creator_uuid = ")
            .push_bind(creator)
            .push(" AND name ILIKE ALL(")
            .push_bind(patterns)
            .push("::text[])");
    }
}

impl TryFrom<DashboardRow> for Dashboard {
    type Error = anyhow::Error;

    fn try_from(row: DashboardRow) -> Result<Self> {
        Ok(Self {
            uuid: row.uuid,
            grafana_uuid: row.grafana_uuid,
            name: row.name,
            dashboard_url: row.dashboard_url,
            inc_last_version: row.inc_last_version,
            sync_status: row
                .sync_status
                .map(|status| status.parse::<DashboardStatus>())
                .transpose()
                .context("Invalid stored dashboard status")?,
            sync_error: row.sync_error,
            sync_last_datetime: row.sync_last_datetime,
            create_datetime: row.create_datetime,
            creator_uuid: row.creator_uuid,
        })
    }
}

#[derive(sqlx::FromRow)]
struct PanelRow {
    uuid: Uuid,
    kind: String,
    title: String,
    create_datetime: NaiveDateTime,
    creator_uuid: Option<Uuid>,
    dashboard_uuid: Uuid,
}

impl PanelRow {
    const COLUMNS: &str =
        "uuid, type AS kind, title, create_datetime, creator_uuid, dashboard_uuid";
}

impl TryFrom<PanelRow> for DashboardPanel {
    type Error = anyhow::Error;

    fn try_from(row: PanelRow) -> Result<Self> {
        Ok(Self {
            uuid: row.uuid,
            kind: PanelType::from_wire(&row.kind).context("Invalid stored Grafana panel type")?,
            title: row.title,
            create_datetime: row.create_datetime,
            creator_uuid: row.creator_uuid,
            dashboard_uuid: row.dashboard_uuid,
        })
    }
}

#[derive(sqlx::FromRow)]
struct PanelAssignmentRow {
    panel_uuid: Uuid,
    unit_name: String,
    is_last_data: bool,
    is_forced_to_json: bool,
    #[sqlx(flatten)]
    io: UnitIoDetailsRow,
}

impl DashboardStore for PostgresStore {
    async fn insert_dashboard(&self, dashboard: Dashboard) -> Result<Dashboard, ApplicationError> {
        let inserted = sqlx::query(
            "INSERT INTO dashboards (uuid, grafana_uuid, name, create_datetime, creator_uuid)
             VALUES ($1, $2, $3, $4, $5) ON CONFLICT ON CONSTRAINT dashboards_creator_name_key DO NOTHING",
        ).bind(dashboard.uuid).bind(dashboard.grafana_uuid).bind(&dashboard.name)
            .bind(dashboard.create_datetime).bind(dashboard.creator_uuid)
            .execute(&self.pool).await.context("Create Grafana dashboard")?;
        if inserted.rows_affected() == 0 {
            return Err(Fault::grafana_invalid(
                ErrorCode::GrafanaNameNotUnique,
                "Name is not unique",
            )
            .into());
        }
        Ok(dashboard)
    }

    async fn find_dashboard(&self, uuid: Uuid) -> Result<Option<Dashboard>> {
        sqlx::query_as::<_, DashboardRow>(AssertSqlSafe(format!(
            "SELECT {} FROM dashboards WHERE uuid = $1",
            DashboardRow::COLUMNS
        )))
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await
        .context("Read dashboard")?
        .map(Dashboard::try_from)
        .transpose()
    }

    async fn list_dashboards(
        &self,
        creator: Uuid,
        filter: DashboardFilter,
        page: Page,
    ) -> Result<Paged<Dashboard>> {
        let patterns = search_patterns(&filter.search);
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM dashboards");
        DashboardRow::filter_list(&mut count, creator, &patterns);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count matching dashboards")?;

        let mut query = QueryBuilder::new("SELECT ");
        query.push(DashboardRow::COLUMNS).push(" FROM dashboards");
        DashboardRow::filter_list(&mut query, creator, &patterns);
        query
            .push(" ORDER BY create_datetime ")
            .push(sort_direction(filter.order));
        append_page(&mut query, page);
        let rows = query
            .build_query_as::<DashboardRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List matching dashboards")?;
        transaction.commit().await?;
        Ok(Paged {
            total_count,
            items: rows
                .into_iter()
                .map(Dashboard::try_from)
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

    async fn dashboard_panels(&self, dashboard: Uuid) -> Result<Vec<DashboardPanelView>> {
        let mut transaction = self.read_snapshot().await?;
        let panels: Vec<PanelRow> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT {} FROM dashboard_panels WHERE dashboard_uuid = $1",
            PanelRow::COLUMNS
        )))
        .bind(dashboard)
        .fetch_all(&mut *transaction)
        .await
        .context("Read dashboard panels")?;
        let mut panels = panels
            .into_iter()
            .map(|row| {
                let panel = DashboardPanel::try_from(row)?;
                Ok((
                    panel.uuid,
                    DashboardPanelView {
                        panel,
                        unit_ios: Vec::new(),
                    },
                ))
            })
            .collect::<Result<IndexMap<_, _>>>()?;
        if !panels.is_empty() {
            let rows: Vec<PanelAssignmentRow> = sqlx::query_as(AssertSqlSafe(format!(
                "SELECT detail.*, panels.uuid AS panel_uuid, units.name AS unit_name,
                        assignments.is_last_data, assignments.is_forced_to_json
                 FROM ({}) AS detail
                 JOIN mtm_panels_unit_ios AS assignments ON assignments.unit_io_uuid = detail.uuid
                 JOIN dashboard_panels AS panels ON panels.uuid = assignments.dashboard_panels_uuid
                 JOIN units ON units.uuid = detail.unit_uuid WHERE panels.dashboard_uuid = $1",
                UnitIoDetailsRow::DETAIL_SELECT
            )))
            .bind(dashboard)
            .fetch_all(&mut *transaction)
            .await
            .context("Read dashboard UnitIO assignments")?;
            for row in rows {
                let panel = panels
                    .get_mut(&row.panel_uuid)
                    .context("Missing dashboard panel for assignment")?;
                let unit_io = UnitIo::try_from(row.io)?;
                panel.unit_ios.push(PanelUnitIo {
                    unit_with_unit_io_name: format!("{}@{}", row.unit_name, unit_io.topic_name),
                    unit_io,
                    options: PanelUnitIoOptions {
                        is_last_data: row.is_last_data,
                        is_forced_to_json: row.is_forced_to_json,
                    },
                });
            }
        }
        transaction.commit().await?;
        Ok(panels.into_values().collect())
    }

    async fn store_dashboard_publication(&self, dashboard: Dashboard) -> Result<Option<Dashboard>> {
        let row: Option<DashboardRow> = sqlx::query_as(AssertSqlSafe(format!(
            "UPDATE dashboards SET dashboard_url = $2, inc_last_version = $3, sync_status = $4,
                    sync_error = $5, sync_last_datetime = $6 WHERE uuid = $1
                    AND (sync_last_datetime IS NULL OR sync_last_datetime <= $6) RETURNING {}",
            DashboardRow::COLUMNS
        )))
        .bind(dashboard.uuid)
        .bind(&dashboard.dashboard_url)
        .bind(dashboard.inc_last_version)
        .bind(dashboard.sync_status.as_ref().map(AsRef::as_ref))
        .bind(&dashboard.sync_error)
        .bind(dashboard.sync_last_datetime)
        .fetch_optional(&self.pool)
        .await
        .context("Store Grafana dashboard publication")?;
        match row {
            Some(row) => Ok(Some(Dashboard::try_from(row)?)),
            None => self.find_dashboard(dashboard.uuid).await,
        }
    }
}

impl DashboardPanelStore for PostgresStore {
    async fn insert_panel(
        &self,
        panel: DashboardPanel,
    ) -> Result<DashboardPanel, ApplicationError> {
        let inserted = sqlx::query(
            "INSERT INTO dashboard_panels (uuid, type, title, create_datetime, creator_uuid, dashboard_uuid)
             VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT ON CONSTRAINT dashboard_panels_creator_title_key DO NOTHING",
        ).bind(panel.uuid).bind(panel.kind.as_wire()).bind(&panel.title).bind(panel.create_datetime)
            .bind(panel.creator_uuid).bind(panel.dashboard_uuid)
            .execute(&self.pool).await.context("Create Grafana dashboard panel")?;
        if inserted.rows_affected() == 0 {
            return Err(Fault::grafana_invalid(
                ErrorCode::GrafanaTitleNotUnique,
                "Title is not unique",
            )
            .into());
        }
        Ok(panel)
    }

    async fn find_panel(&self, uuid: Uuid) -> Result<Option<DashboardPanel>> {
        sqlx::query_as::<_, PanelRow>(AssertSqlSafe(format!(
            "SELECT {} FROM dashboard_panels WHERE uuid = $1",
            PanelRow::COLUMNS
        )))
        .bind(uuid)
        .fetch_optional(&self.pool)
        .await
        .context("Read dashboard panel")?
        .map(DashboardPanel::try_from)
        .transpose()
    }

    async fn delete_panel(&self, uuid: Uuid) -> Result<()> {
        sqlx::query("DELETE FROM dashboard_panels WHERE uuid = $1")
            .bind(uuid)
            .execute(&self.pool)
            .await
            .context("Delete dashboard panel")?;
        Ok(())
    }

    async fn maximum_unit_ios_per_panel(&self) -> Result<i32> {
        sqlx::query_scalar(
            "SELECT pu_datapipe_limit_unit_io_per_one_panel FROM instance_settings WHERE uuid = $1",
        )
        .bind(Self::SETTINGS_UUID)
        .fetch_one(&self.pool)
        .await
        .context("Read the UnitIO assignment limit")
    }

    async fn attach_panel_unit_io(
        &self,
        creator: Uuid,
        data: &AttachPanelUnitIo,
        maximum: i32,
        at: NaiveDateTime,
    ) -> Result<PanelAttachment> {
        let mut transaction = self.pool.begin().await?;
        let locked: Option<Uuid> =
            sqlx::query_scalar("SELECT uuid FROM dashboard_panels WHERE uuid = $1 FOR UPDATE")
                .bind(data.panel_uuid)
                .fetch_optional(&mut *transaction)
                .await
                .context("Lock dashboard panel for assignment")?;
        if locked.is_none() {
            return Ok(PanelAttachment::MissingPanel);
        }
        let (count, duplicate): (i64, bool) = sqlx::query_as(
            "SELECT count(*), count(*) FILTER (WHERE unit_io_uuid = $2) > 0 FROM mtm_panels_unit_ios
             WHERE dashboard_panels_uuid = $1",
        ).bind(data.panel_uuid).bind(data.unit_io_uuid)
            .fetch_one(&mut *transaction).await.context("Check dashboard panel assignments")?;
        if duplicate {
            return Ok(PanelAttachment::Duplicate);
        }
        if count >= i64::from(maximum) {
            return Ok(PanelAttachment::Limit);
        }
        sqlx::query(
            "INSERT INTO mtm_panels_unit_ios (uuid, dashboard_panels_uuid, unit_io_uuid,
                    creator_uuid, create_datetime, is_last_data, is_forced_to_json)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(Uuid::new_v4())
        .bind(data.panel_uuid)
        .bind(data.unit_io_uuid)
        .bind(creator)
        .bind(at)
        .bind(data.options.is_last_data)
        .bind(data.options.is_forced_to_json)
        .execute(&mut *transaction)
        .await
        .context("Assign UnitIO to dashboard panel")?;
        transaction.commit().await?;
        Ok(PanelAttachment::Attached)
    }

    async fn detach_panel_unit_io(&self, unit_io: Uuid, panel: Uuid) -> Result<()> {
        sqlx::query("DELETE FROM mtm_panels_unit_ios WHERE dashboard_panels_uuid = $1 AND unit_io_uuid = $2")
            .bind(panel).bind(unit_io).execute(&self.pool).await.context("Remove dashboard panel UnitIO assignment")?;
        Ok(())
    }

    async fn panel_unit_io(
        &self,
        unit_io: Uuid,
        panel: Uuid,
    ) -> Result<Option<PanelUnitIoOptions>> {
        let row: Option<(bool, bool)> = sqlx::query_as(
            "SELECT is_last_data, is_forced_to_json FROM mtm_panels_unit_ios
             WHERE dashboard_panels_uuid = $1 AND unit_io_uuid = $2 LIMIT 1",
        )
        .bind(panel)
        .bind(unit_io)
        .fetch_optional(&self.pool)
        .await
        .context("Read dashboard panel UnitIO assignment")?;
        Ok(
            row.map(|(is_last_data, is_forced_to_json)| PanelUnitIoOptions {
                is_last_data,
                is_forced_to_json,
            }),
        )
    }
}
