use std::collections::HashMap;

use anyhow::{Context, Result};
use futures_util::TryStreamExt;
use sqlx::{Executor, FromRow, Postgres, QueryBuilder, Transaction};
use uuid::Uuid;

use super::{
    PostgresStore,
    device_visibility::{
        DeviceTable, input_allows_link, linked_to_owned_output, user_has_io_grant,
    },
    listing::{append_page, counted_page, search_patterns, sort_direction},
    topics::UnitIoDetailsRow,
    units::UnitRow,
};
use crate::entities::devices::topics::UnitIo;
use crate::entities::devices::unit::{
    FirmwareUpdateStatus, Unit, UnitHealth, UnitOverview, UnitStatusFilter, UnitTelemetry,
};
use crate::entities::identity::Agent;
use crate::use_cases::devices::unit_list::{IncludedIo, UnitListFilter, UnitListStore, UnitWithIo};
use crate::use_cases::pagination::{Page, Paged};

struct Listings<'a> {
    filter: &'a UnitListFilter,
    viewer: &'a Agent,
    search: Vec<String>,
    linked_viewer: Option<Uuid>,
    reserved_inputs: &'a [String],
}

impl UnitListStore for PostgresStore {
    async fn list_units(
        &self,
        filter: &UnitListFilter,
        viewer: &Agent,
        reserved_inputs: &[String],
        page: Page,
    ) -> Result<Paged<UnitWithIo>> {
        let listings = Listings::new(filter, viewer, reserved_inputs);
        let (units, mut ios) = if matches!(filter.included_io, IncludedIo::Omit) {
            (listings.load_units(&self.pool, page).await?, HashMap::new())
        } else {
            let mut transaction = self.read_snapshot().await?;
            let units = listings.load_units(&mut *transaction, page).await?;
            let ios = if units.items.is_empty() {
                HashMap::new()
            } else {
                let uuids = units.items.iter().map(UnitRow::uuid).collect::<Vec<_>>();
                listings.load_ios(&mut transaction, &uuids).await?
            };
            transaction.commit().await?;
            (units, ios)
        };
        let items = units
            .items
            .into_iter()
            .map(|row| {
                let unit = Unit::try_from(row)?;
                let unit_ios = ios.remove(&unit.uuid).unwrap_or_default();
                Ok(UnitWithIo { unit, unit_ios })
            })
            .collect::<Result<_>>()?;
        Ok(Paged {
            total_count: units.total_count,
            items,
        })
    }

    async fn unit_overview(&self, creator: Uuid) -> Result<UnitOverview> {
        let mut query = QueryBuilder::new(
            "SELECT uuid, name, current_repository_tag_uuid, selected_repository_tag_uuid,
             selected_asset_available, firmware_update_status, is_offline, unit_state_dict FROM (",
        );
        query
            .push(UnitRow::DETAIL_SELECT)
            .push(" WHERE unit.creator_uuid = ")
            .push_bind(creator)
            .push(
                ") AS owned ORDER BY firmware_update_status = 'Error' DESC NULLS LAST, name, uuid",
            );
        let mut rows = query.build_query_as::<OverviewRow>().fetch(&self.pool);
        let mut overview = UnitOverview::default();
        while let Some(row) = rows.try_next().await.context("Read owned Unit health")? {
            let status = match row.firmware_update_status.as_deref() {
                Some("Error") => Some(FirmwareUpdateStatus::Error),
                Some("RequestSent") => Some(FirmwareUpdateStatus::RequestSent),
                Some("Success") => Some(FirmwareUpdateStatus::Success),
                _ => None,
            };
            let telemetry = row
                .unit_state_dict
                .as_deref()
                .and_then(UnitTelemetry::from_stored_report);
            overview.record(
                row.uuid,
                row.name,
                UnitHealth::from_snapshot(
                    row.current_repository_tag_uuid,
                    row.selected_repository_tag_uuid,
                    row.selected_asset_available,
                    status,
                    row.is_offline,
                    telemetry.as_ref(),
                ),
            );
        }
        Ok(overview)
    }
}

#[derive(FromRow)]
struct OverviewRow {
    uuid: Uuid,
    name: String,
    current_repository_tag_uuid: Option<Uuid>,
    selected_repository_tag_uuid: Option<Uuid>,
    selected_asset_available: bool,
    firmware_update_status: Option<String>,
    is_offline: bool,
    unit_state_dict: Option<String>,
}

impl<'a> Listings<'a> {
    fn new(filter: &'a UnitListFilter, viewer: &'a Agent, reserved_inputs: &'a [String]) -> Self {
        let linked_viewer = match (viewer, &filter.included_io) {
            (Agent::Unit(uuid), IncludedIo::Matching { uuids, .. }) if !uuids.is_empty() => {
                Some(*uuid)
            }
            _ => None,
        };
        Self {
            filter,
            viewer,
            search: search_patterns(&filter.search),
            linked_viewer,
            reserved_inputs,
        }
    }

    async fn load_units<'e>(
        &self,
        executor: impl Executor<'e, Database = Postgres>,
        page: Page,
    ) -> Result<Paged<UnitRow>> {
        let mut query = QueryBuilder::new(
            "WITH matching AS NOT MATERIALIZED (
                SELECT unit.uuid, unit.create_datetime, unit.last_update_datetime, unit.name
                FROM ",
        );
        if self.filter.status.is_some() {
            query
                .push("(")
                .push(UnitRow::DETAIL_SELECT)
                .push(") AS unit");
        } else {
            query.push("units AS unit");
        }
        self.match_units(&mut query);
        query
            .push(
                ") SELECT totals.total_count, page.*
                FROM (SELECT count(*) AS total_count FROM matching) AS totals LEFT JOIN (",
            )
            .push(UnitRow::DETAIL_SELECT)
            .push(" JOIN (SELECT uuid FROM matching");
        self.order_units(&mut query);
        append_page(&mut query, page);
        query.push(") AS selected ON unit.uuid = selected.uuid) AS page ON TRUE");
        self.order_units(&mut query);
        let rows = query
            .build()
            .fetch_all(executor)
            .await
            .context("List matching Units")?;
        counted_page(rows, |row| Ok(UnitRow::from_row(row)?))
    }

    fn match_units(&self, query: &mut QueryBuilder<Postgres>) {
        query
            .push(" WHERE unit.visibility_level = ANY(")
            .push_bind(&self.filter.visibility)
            .push(") AND unit.name ILIKE ALL(")
            .push_bind(&self.search)
            .push(") AND ");
        if matches!(self.filter.included_io, IncludedIo::Omit) {
            DeviceTable::Unit.visible(query, self.viewer);
        } else {
            query.push("EXISTS (SELECT 1 FROM units_io AS io WHERE io.unit_uuid = unit.uuid");
            self.match_io(query);
            query.push(" AND ((");
            DeviceTable::Unit.visible(query, self.viewer);
            query.push(" AND ");
            DeviceTable::Io.visible(query, self.viewer);
            query.push(")");
            self.allow_linked_input(query);
            query.push("))");
        }
        if !self.filter.uuids.is_empty() {
            query
                .push(" AND unit.uuid = ANY(")
                .push_bind(&self.filter.uuids)
                .push(")");
        }
        if let Some(creator) = self.filter.creator {
            query.push(" AND unit.creator_uuid = ").push_bind(creator);
        }
        if self.filter.dashboard_shared {
            let Agent::User(user) = self.viewer else {
                query.push(" AND FALSE");
                return;
            };
            query
                .push(" AND unit.creator_uuid <> ")
                .push_bind(user.uuid)
                .push(
                    " AND EXISTS (SELECT 1 FROM units_io AS io WHERE io.unit_uuid = unit.uuid
                    AND io.is_data_pipe_active AND io.data_pipe_yml IS NOT NULL AND ",
                );
            user_has_io_grant(query, user.uuid);
            query.push(")");
        }
        if let Some(repo) = self.filter.repo {
            query.push(" AND unit.repo_uuid = ").push_bind(repo);
        }
        if let Some(auto_update) = self.filter.auto_update {
            query
                .push(" AND unit.is_auto_update_unit = ")
                .push_bind(auto_update);
        }
        if let Some(state) = self.filter.status {
            Self::match_status(query, state);
        }
    }

    fn match_status(query: &mut QueryBuilder<Postgres>, state: UnitStatusFilter) {
        const FAILED: &str = "unit.firmware_update_status IS NOT DISTINCT FROM 'Error'";
        const UPDATING: &str = "NOT unit.is_offline AND unit.firmware_update_status IS NOT DISTINCT FROM 'RequestSent'";
        const AVAILABLE: &str = "unit.firmware_update_status IS DISTINCT FROM 'RequestSent'
            AND unit.selected_asset_available
            AND unit.current_repository_tag_uuid IS NOT NULL
            AND unit.selected_repository_tag_uuid IS NOT NULL
            AND unit.current_repository_tag_uuid <> unit.selected_repository_tag_uuid";
        const UP_TO_DATE: &str = "unit.firmware_update_status IS DISTINCT FROM 'RequestSent'
            AND unit.firmware_update_status IS DISTINCT FROM 'Error'
            AND unit.current_repository_tag_uuid IS NOT NULL
            AND unit.selected_repository_tag_uuid IS NOT NULL
            AND unit.current_repository_tag_uuid = unit.selected_repository_tag_uuid";
        query.push(" AND (");
        match state {
            UnitStatusFilter::NeedsAttention => {
                query
                    .push("unit.is_offline OR ")
                    .push(FAILED)
                    .push(" OR ")
                    .push(AVAILABLE);
            }
            UnitStatusFilter::UpdateAvailable => {
                query.push(AVAILABLE);
            }
            UnitStatusFilter::UpdateFailed => {
                query.push(FAILED);
            }
            UnitStatusFilter::Offline => {
                query.push("unit.is_offline");
            }
            UnitStatusFilter::Updating => {
                query.push(UPDATING);
            }
            UnitStatusFilter::UpToDate => {
                query.push(UP_TO_DATE);
            }
            UnitStatusFilter::Unknown => {
                query
                    .push("NOT (unit.is_offline OR ")
                    .push(FAILED)
                    .push(" OR ")
                    .push(UPDATING)
                    .push(" OR ")
                    .push(AVAILABLE)
                    .push(" OR ")
                    .push(UP_TO_DATE)
                    .push(")");
            }
        }
        query.push(")");
    }

    async fn load_ios(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
        units: &[Uuid],
    ) -> Result<HashMap<Uuid, Vec<UnitIo>>> {
        let mut query = QueryBuilder::new(UnitIoDetailsRow::DETAIL_SELECT);
        query
            .push(" WHERE io.unit_uuid = ANY(")
            .push_bind(units)
            .push(")");
        self.match_io(&mut query);
        query.push(" AND (");
        DeviceTable::Io.visible(&mut query, self.viewer);
        self.allow_linked_input(&mut query);
        query.push(")");
        let rows = query
            .build_query_as::<UnitIoDetailsRow>()
            .fetch_all(&mut **transaction)
            .await
            .context("Read included UnitIOs")?;
        let mut grouped = HashMap::<Uuid, Vec<UnitIo>>::new();
        for row in rows {
            let io = UnitIo::try_from(row)?;
            grouped.entry(io.unit_uuid).or_default().push(io);
        }
        Ok(grouped)
    }

    fn match_io(&self, query: &mut QueryBuilder<Postgres>) {
        match &self.filter.included_io {
            IncludedIo::Omit => {}
            IncludedIo::Matching { uuids, directions } => {
                query
                    .push(" AND io.type = ANY(")
                    .push_bind(directions)
                    .push(")");
                if !uuids.is_empty() {
                    query.push(" AND io.uuid = ANY(").push_bind(uuids).push(")");
                }
            }
            IncludedIo::OutputsTo(uuid) => {
                query
                    .push(
                        " AND EXISTS (SELECT 1 FROM links
                      JOIN units_io AS linked_input ON linked_input.uuid = links.input_uuid
                      WHERE links.output_uuid = io.uuid AND links.input_uuid = ",
                    )
                    .push_bind(*uuid)
                    .push(" AND ");
                DeviceTable::LinkedInput.visible(query, self.viewer);
                query.push(")");
            }
        }
    }

    fn allow_linked_input(&self, query: &mut QueryBuilder<Postgres>) {
        if let Some(viewer) = self.linked_viewer {
            query.push(
                " OR EXISTS (SELECT 1 FROM links
                 JOIN units_io AS linked_output ON linked_output.uuid = links.output_uuid
                 WHERE links.input_uuid = io.uuid AND ",
            );
            linked_to_owned_output(query, viewer);
            query.push(" AND ");
            input_allows_link(query, self.reserved_inputs);
            query.push(")");
        }
    }

    fn order_units(&self, query: &mut QueryBuilder<Postgres>) {
        query
            .push(" ORDER BY create_datetime ")
            .push(sort_direction(self.filter.create_order))
            .push(", last_update_datetime ")
            .push(sort_direction(self.filter.update_order))
            .push(", name ")
            .push(sort_direction(self.filter.name_order))
            .push(", uuid");
    }
}
