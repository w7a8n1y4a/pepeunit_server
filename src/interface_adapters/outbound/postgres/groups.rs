use anyhow::{Context, Result, ensure};
use chrono::NaiveDateTime;
use sqlx::{PgExecutor, Postgres, QueryBuilder, Transaction};
use uuid::Uuid;

use super::{PostgresStore, device_visibility::DeviceTable, icons::stage_icon, units::UnitRow};
use crate::entities::devices::{group::UnitGroup, unit::Unit};
use crate::entities::identity::Agent;
use crate::entities::identity::icons::IconContent;
use crate::use_cases::devices::groups::{
    GroupCapacity, GroupFilter, GroupInsert, GroupRename, LockedUnitGroup, MemberFilter,
    NewUnitGroup, UnitGroupMembers, UnitGroups,
};
use crate::use_cases::pagination::{Page, Paged, SortOrder};

#[derive(sqlx::FromRow)]
struct GroupRow {
    uuid: Uuid,
    icon_uuid: Uuid,
    name: String,
    create_datetime: NaiveDateTime,
    creator_uuid: Uuid,
}

pub struct GroupDeletion {
    uuid: Uuid,
    creator: Uuid,
    transaction: Transaction<'static, Postgres>,
}

impl GroupRow {
    const SELECT: &str = "SELECT unit_group.uuid, unit_group.icon_uuid, unit_group.name,
        unit_group.create_datetime, unit_group.creator_uuid FROM unit_groups AS unit_group";

    fn filter(
        query: &mut QueryBuilder<Postgres>,
        creator: Uuid,
        filter: &GroupFilter,
        terms: &[String],
    ) {
        query
            .push(" WHERE unit_group.creator_uuid = ")
            .push_bind(creator)
            .push(" AND unit_group.name ILIKE ALL(")
            .push_bind(terms)
            .push(")");
        if !filter.uuids.is_empty() {
            query
                .push(" AND unit_group.uuid = ANY(")
                .push_bind(&filter.uuids)
                .push(")");
        }
        if let Some(unit) = filter.member {
            query
                .push(
                    " AND EXISTS (SELECT 1 FROM mtm_unit_groups_units AS membership
                WHERE membership.unit_group_uuid = unit_group.uuid AND membership.unit_uuid = ",
                )
                .push_bind(unit)
                .push(")");
        }
    }
}

impl From<GroupRow> for UnitGroup {
    fn from(row: GroupRow) -> Self {
        Self {
            uuid: row.uuid,
            icon_uuid: row.icon_uuid,
            name: row.name,
            create_datetime: row.create_datetime,
            creator_uuid: row.creator_uuid,
        }
    }
}

impl UnitGroups for PostgresStore {
    type Locked = GroupDeletion;

    async fn group_capacity(&self, creator: Uuid) -> Result<GroupCapacity> {
        group_capacity(&self.pool, creator, Self::SETTINGS_UUID).await
    }

    async fn insert_group(&self, group: NewUnitGroup, icon: IconContent) -> Result<GroupInsert> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query_scalar::<_, Uuid>("SELECT uuid FROM users WHERE uuid = $1 FOR UPDATE")
            .bind(group.creator_uuid)
            .fetch_one(&mut *transaction)
            .await
            .context("Lock UnitGroup creator")?;
        let capacity =
            group_capacity(&mut *transaction, group.creator_uuid, Self::SETTINGS_UUID).await?;
        if capacity.is_full() {
            transaction.rollback().await?;
            return Ok(GroupInsert::AtCapacity(capacity));
        }
        let icon = stage_icon(&mut transaction, icon, chrono::Utc::now().naive_utc()).await?;
        let created = sqlx::query_as::<_, GroupRow>(
            "INSERT INTO unit_groups (uuid, icon_uuid, name, create_datetime, creator_uuid)
             VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT ON CONSTRAINT unit_groups_creator_name_key DO NOTHING
             RETURNING uuid, icon_uuid, name, create_datetime, creator_uuid",
        )
        .bind(group.uuid)
        .bind(icon.uuid)
        .bind(group.name)
        .bind(group.create_datetime)
        .bind(group.creator_uuid)
        .fetch_optional(&mut *transaction)
        .await
        .context("Create UnitGroup")?;
        let Some(row) = created else {
            transaction.rollback().await?;
            return Ok(GroupInsert::NameConflict);
        };
        transaction
            .commit()
            .await
            .context("Commit UnitGroup and icon")?;
        Ok(GroupInsert::Created(row.into()))
    }

    async fn group(&self, uuid: Uuid) -> Result<Option<UnitGroup>> {
        let mut query = QueryBuilder::new(GroupRow::SELECT);
        query.push(" WHERE unit_group.uuid = ").push_bind(uuid);
        let row = query
            .build_query_as::<GroupRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Read UnitGroup")?;
        Ok(row.map(UnitGroup::from))
    }

    async fn list_groups(
        &self,
        creator: Uuid,
        filter: GroupFilter,
        page: Page,
    ) -> Result<Paged<UnitGroup>> {
        let terms = search_terms(&filter.search);
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM unit_groups AS unit_group");
        GroupRow::filter(&mut count, creator, &filter, &terms);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count UnitGroups")?;
        let mut rows = QueryBuilder::new(GroupRow::SELECT);
        GroupRow::filter(&mut rows, creator, &filter, &terms);
        rows.push(" ORDER BY unit_group.create_datetime ")
            .push(direction(filter.date_order))
            .push(", unit_group.name ")
            .push(direction(filter.name_order))
            .push(" OFFSET ")
            .push_bind(page.offset)
            .push(" LIMIT ")
            .push_bind(page.limit);
        let groups = rows
            .build_query_as::<GroupRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List UnitGroups")?;
        transaction.commit().await?;
        Ok(Paged {
            total_count,
            items: groups.into_iter().map(UnitGroup::from).collect(),
        })
    }

    async fn rename_group(&self, uuid: Uuid, name: &str) -> Result<GroupRename> {
        let result = sqlx::query_as::<_, GroupRow>(
            "UPDATE unit_groups SET name = $2 WHERE uuid = $1
             RETURNING uuid, icon_uuid, name, create_datetime, creator_uuid",
        )
        .bind(uuid)
        .bind(name)
        .fetch_optional(&self.pool)
        .await;
        match result {
            Ok(Some(row)) => Ok(GroupRename::Updated(UnitGroup::from(row))),
            Ok(None) => Ok(GroupRename::Missing),
            Err(sqlx::Error::Database(error))
                if error.constraint() == Some("unit_groups_creator_name_key") =>
            {
                Ok(GroupRename::NameConflict)
            }
            Err(error) => Err(error).context("Rename UnitGroup"),
        }
    }

    async fn lock_group(&self, uuid: Uuid) -> Result<Option<GroupDeletion>> {
        let mut transaction = self.pool.begin().await?;
        let creator =
            sqlx::query_scalar("SELECT creator_uuid FROM unit_groups WHERE uuid = $1 FOR UPDATE")
                .bind(uuid)
                .fetch_optional(&mut *transaction)
                .await
                .context("Lock UnitGroup")?;
        let Some(creator) = creator else {
            transaction.rollback().await?;
            return Ok(None);
        };
        Ok(Some(GroupDeletion {
            uuid,
            creator,
            transaction,
        }))
    }
}

impl LockedUnitGroup for GroupDeletion {
    fn creator(&self) -> Uuid {
        self.creator
    }

    async fn delete(mut self) -> Result<()> {
        let deleted = sqlx::query("DELETE FROM unit_groups WHERE uuid = $1")
            .bind(self.uuid)
            .execute(&mut *self.transaction)
            .await
            .context("Delete UnitGroup")?;
        ensure!(deleted.rows_affected() == 1, "Locked UnitGroup disappeared");
        self.transaction
            .commit()
            .await
            .context("Commit UnitGroup deletion")
    }
}

impl UnitGroupMembers for PostgresStore {
    async fn group_members(
        &self,
        group: Uuid,
        filter: MemberFilter,
        viewer: &Agent,
        page: Page,
    ) -> Result<Paged<Unit>> {
        let terms = search_terms(&filter.search);
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT count(*) FROM units AS unit");
        filter_members(&mut count, group, &terms, viewer);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count visible UnitGroup members")?;
        let mut rows = QueryBuilder::new(UnitRow::DETAIL_SELECT);
        filter_members(&mut rows, group, &terms, viewer);
        rows.push(" ORDER BY unit.name ")
            .push(direction(filter.order))
            .push(" OFFSET ")
            .push_bind(page.offset)
            .push(" LIMIT ")
            .push_bind(page.limit);
        let units = rows
            .build_query_as::<UnitRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List visible UnitGroup members")?;
        transaction.commit().await?;
        let items = units
            .into_iter()
            .map(Unit::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }

    async fn insert_member(&self, group: Uuid, unit: Uuid) -> Result<bool> {
        let result = sqlx::query(
            "INSERT INTO mtm_unit_groups_units (uuid, unit_group_uuid, unit_uuid)
             VALUES ($1, $2, $3) ON CONFLICT ON CONSTRAINT mtm_unit_groups_units_pair_key DO NOTHING",
        ).bind(Uuid::new_v4()).bind(group).bind(unit).execute(&self.pool)
            .await.context("Insert UnitGroup member")?;
        Ok(result.rows_affected() == 1)
    }

    async fn delete_member(&self, group: Uuid, unit: Uuid) -> Result<bool> {
        let result = sqlx::query(
            "DELETE FROM mtm_unit_groups_units WHERE unit_group_uuid = $1 AND unit_uuid = $2",
        )
        .bind(group)
        .bind(unit)
        .execute(&self.pool)
        .await
        .context("Delete UnitGroup member")?;
        Ok(result.rows_affected() == 1)
    }
}

fn filter_members(
    query: &mut QueryBuilder<Postgres>,
    group: Uuid,
    search: &[String],
    viewer: &Agent,
) {
    query
        .push(
            " JOIN mtm_unit_groups_units AS membership ON membership.unit_uuid = unit.uuid
         WHERE membership.unit_group_uuid = ",
        )
        .push_bind(group)
        .push(" AND unit.name ILIKE ALL(")
        .push_bind(search)
        .push(") AND ");
    DeviceTable::Unit.visible(query, viewer);
}

fn direction(order: SortOrder) -> &'static str {
    match order {
        SortOrder::Ascending => "ASC",
        SortOrder::Descending => "DESC",
    }
}

fn search_terms(search: &str) -> Vec<String> {
    search
        .split_whitespace()
        .map(|word| format!("%{word}%"))
        .collect()
}

async fn group_capacity<'a>(
    executor: impl PgExecutor<'a>,
    creator: Uuid,
    settings: Uuid,
) -> Result<GroupCapacity> {
    let (count, limit) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM unit_groups WHERE creator_uuid = $1), pu_instance_user_max_group
         FROM instance_settings WHERE uuid = $2",
    ).bind(creator).bind(settings).fetch_one(executor).await.context("Read UnitGroup quota")?;
    Ok(GroupCapacity { count, limit })
}
