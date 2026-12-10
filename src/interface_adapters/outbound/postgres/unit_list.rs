use std::collections::HashMap;

use anyhow::{Context, Result};
use sqlx::{Postgres, QueryBuilder, Transaction};
use uuid::Uuid;

use super::{
    PostgresStore,
    device_visibility::{
        DeviceTable, input_allows_link, linked_to_owned_output, user_has_io_grant,
    },
    listing::{append_page, search_patterns, sort_direction},
    topics::UnitIoDetailsRow,
    units::UnitRow,
};
use crate::entities::devices::topics::UnitIo;
use crate::entities::devices::unit::Unit;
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
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM units AS unit");
        listings.match_units(&mut count);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count matching Units")?;

        let mut units = QueryBuilder::new(UnitRow::DETAIL_SELECT);
        listings.match_units(&mut units);
        listings.order_units(&mut units);
        append_page(&mut units, page);
        let rows = units
            .build_query_as::<UnitRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List matching Units")?;
        let mut ios = if matches!(filter.included_io, IncludedIo::Omit) || rows.is_empty() {
            HashMap::new()
        } else {
            let uuids = rows.iter().map(UnitRow::uuid).collect::<Vec<_>>();
            listings.load_ios(&mut transaction, &uuids).await?
        };
        transaction.commit().await?;
        let items = rows
            .into_iter()
            .map(|row| {
                let unit = Unit::try_from(row)?;
                let unit_ios = ios.remove(&unit.uuid).unwrap_or_default();
                Ok(UnitWithIo { unit, unit_ios })
            })
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }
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
            .push(" ORDER BY unit.create_datetime ")
            .push(sort_direction(self.filter.create_order))
            .push(", unit.last_update_datetime ")
            .push(sort_direction(self.filter.update_order))
            .push(", unit.name ")
            .push(sort_direction(self.filter.name_order));
    }
}
