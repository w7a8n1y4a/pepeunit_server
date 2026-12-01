use anyhow::{Context, Result};
use sqlx::{Postgres, QueryBuilder};
use uuid::Uuid;

use super::PostgresStore;
use crate::entities::identity::permissions::{
    DeviceResource, GrantHolder, PermissionEntity, PermissionGrant, ResourceOwners,
};
use crate::use_cases::devices::{unit::UnitOwners, visibility::VisibilityGrants};
use crate::use_cases::identity::{AgentAccounts, permissions::PermissionStore};
use crate::use_cases::pagination::{Page, Paged};

#[derive(sqlx::FromRow)]
struct PermissionRow {
    uuid: Uuid,
    agent_type: String,
    agent_user_uuid: Option<Uuid>,
    agent_unit_uuid: Option<Uuid>,
    resource_type: String,
    resource_unit_uuid: Option<Uuid>,
    resource_unit_io_uuid: Option<Uuid>,
}

struct GrantColumns {
    agent_user_uuid: Option<Uuid>,
    agent_unit_uuid: Option<Uuid>,
    resource_unit_uuid: Option<Uuid>,
    resource_unit_io_uuid: Option<Uuid>,
}

impl PermissionRow {
    const SELECT: &str = "SELECT uuid, agent_type, agent_user_uuid, agent_unit_uuid,
        resource_type, resource_unit_uuid, resource_unit_io_uuid FROM permissions";

    fn filter(
        query: &mut QueryBuilder<Postgres>,
        resource: DeviceResource,
        agent_type: Option<PermissionEntity>,
    ) {
        let column = match resource {
            DeviceResource::Unit(_) => "resource_unit_uuid",
            DeviceResource::UnitIo(_) => "resource_unit_io_uuid",
        };
        query
            .push(" WHERE ")
            .push(column)
            .push(" = ")
            .push_bind(resource.uuid());
        if let Some(kind) = agent_type {
            query.push(" AND agent_type = ").push_bind(kind.as_wire());
        }
    }
}

impl TryFrom<PermissionRow> for PermissionGrant {
    type Error = anyhow::Error;

    fn try_from(row: PermissionRow) -> Result<Self> {
        let holder = match PermissionEntity::from_wire(&row.agent_type) {
            Some(PermissionEntity::User) => row.agent_user_uuid.map(GrantHolder::User),
            Some(PermissionEntity::Unit) => row.agent_unit_uuid.map(GrantHolder::Unit),
            _ => None,
        }
        .context("Invalid stored permission agent")?;
        let resource = match PermissionEntity::from_wire(&row.resource_type) {
            Some(PermissionEntity::Unit) => row.resource_unit_uuid.map(DeviceResource::Unit),
            Some(PermissionEntity::UnitIo) => row.resource_unit_io_uuid.map(DeviceResource::UnitIo),
            _ => None,
        }
        .context("Invalid stored permission resource")?;
        Ok(Self {
            uuid: row.uuid,
            holder,
            resource,
        })
    }
}

impl GrantColumns {
    fn new(holder: GrantHolder, resource: DeviceResource) -> Self {
        let (agent_user_uuid, agent_unit_uuid) = match holder {
            GrantHolder::User(uuid) => (Some(uuid), None),
            GrantHolder::Unit(uuid) => (None, Some(uuid)),
        };
        let (resource_unit_uuid, resource_unit_io_uuid) = match resource {
            DeviceResource::Unit(uuid) => (Some(uuid), None),
            DeviceResource::UnitIo(uuid) => (None, Some(uuid)),
        };
        Self {
            agent_user_uuid,
            agent_unit_uuid,
            resource_unit_uuid,
            resource_unit_io_uuid,
        }
    }
}

impl PermissionStore for PostgresStore {
    async fn resource_owners(&self, resource: DeviceResource) -> Result<Option<ResourceOwners>> {
        match resource {
            DeviceResource::Unit(unit) => Ok(self
                .unit_owner(unit)
                .await?
                .map(|creator| ResourceOwners { creator, unit })),
            DeviceResource::UnitIo(uuid) => {
                let row: Option<(Uuid, Uuid)> =
                    sqlx::query_as("SELECT creator_uuid, unit_uuid FROM units_io WHERE uuid = $1")
                        .bind(uuid)
                        .fetch_optional(&self.pool)
                        .await
                        .context("Read UnitIO owners")?;
                Ok(row.map(|(creator, unit)| ResourceOwners { creator, unit }))
            }
        }
    }

    async fn permission_agent_exists(&self, holder: GrantHolder) -> Result<bool> {
        match holder {
            GrantHolder::Unit(uuid) => self.unit_exists(uuid).await,
            GrantHolder::User(uuid) => {
                sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users WHERE uuid = $1)")
                    .bind(uuid)
                    .fetch_one(&self.pool)
                    .await
                    .context("Find permission grantee")
            }
        }
    }

    async fn insert_permission(
        &self,
        holder: GrantHolder,
        resource: DeviceResource,
    ) -> Result<Option<PermissionGrant>> {
        let columns = GrantColumns::new(holder, resource);
        let uuid = sqlx::query_scalar(
            "INSERT INTO permissions (uuid, agent_type, resource_type, agent_user_uuid,
                agent_unit_uuid, resource_unit_uuid, resource_unit_io_uuid)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT ON CONSTRAINT uq_permissions_agent_resource DO NOTHING
             RETURNING uuid",
        )
        .bind(Uuid::new_v4())
        .bind(holder.kind().as_wire())
        .bind(resource.kind().as_wire())
        .bind(columns.agent_user_uuid)
        .bind(columns.agent_unit_uuid)
        .bind(columns.resource_unit_uuid)
        .bind(columns.resource_unit_io_uuid)
        .fetch_optional(&self.pool)
        .await
        .context("Insert resource permission")?;
        Ok(uuid.map(|uuid| PermissionGrant {
            uuid,
            holder,
            resource,
        }))
    }

    async fn list_permissions(
        &self,
        resource: DeviceResource,
        agent_type: Option<PermissionEntity>,
        page: Page,
    ) -> Result<Paged<PermissionGrant>> {
        let mut transaction = self.read_snapshot().await?;
        let mut count = QueryBuilder::new("SELECT COUNT(*) FROM permissions");
        PermissionRow::filter(&mut count, resource, agent_type);
        let total_count = count
            .build_query_scalar()
            .fetch_one(&mut *transaction)
            .await
            .context("Count resource permissions")?;
        let mut select = QueryBuilder::new(PermissionRow::SELECT);
        PermissionRow::filter(&mut select, resource, agent_type);
        select
            .push(" ORDER BY uuid OFFSET ")
            .push_bind(page.offset)
            .push(" LIMIT ")
            .push_bind(page.limit);
        let rows = select
            .build_query_as::<PermissionRow>()
            .fetch_all(&mut *transaction)
            .await
            .context("List resource permissions")?;
        transaction.commit().await?;
        let items = rows
            .into_iter()
            .map(PermissionGrant::try_from)
            .collect::<Result<_>>()?;
        Ok(Paged { total_count, items })
    }

    async fn permission_for_pair(
        &self,
        agent_uuid: Uuid,
        resource_uuid: Uuid,
    ) -> Result<Option<PermissionGrant>> {
        let mut query = QueryBuilder::new(PermissionRow::SELECT);
        query
            .push(" WHERE ")
            .push_bind(agent_uuid)
            .push(" IN (agent_user_uuid, agent_unit_uuid) AND ")
            .push_bind(resource_uuid)
            .push(" IN (resource_unit_uuid, resource_unit_io_uuid) LIMIT 1");
        let row = query
            .build_query_as::<PermissionRow>()
            .fetch_optional(&self.pool)
            .await
            .context("Find permission by agent and resource")?;
        row.map(PermissionGrant::try_from).transpose()
    }

    async fn delete_permission(&self, uuid: Uuid) -> Result<()> {
        sqlx::query("DELETE FROM permissions WHERE uuid = $1")
            .bind(uuid)
            .execute(&self.pool)
            .await
            .context("Delete resource permission")?;
        Ok(())
    }
}

impl VisibilityGrants for PostgresStore {
    async fn has_grant(&self, holder: GrantHolder, resource: DeviceResource) -> Result<bool> {
        let columns = GrantColumns::new(holder, resource);
        sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1 FROM permissions
                WHERE ((resource_unit_uuid = $1 AND resource_unit_io_uuid IS NULL)
                       OR (resource_unit_io_uuid = $2 AND resource_unit_uuid IS NULL))
                      AND agent_user_uuid IS NOT DISTINCT FROM $3
                      AND agent_unit_uuid IS NOT DISTINCT FROM $4
            )",
        )
        .bind(columns.resource_unit_uuid)
        .bind(columns.resource_unit_io_uuid)
        .bind(columns.agent_user_uuid)
        .bind(columns.agent_unit_uuid)
        .fetch_one(&self.pool)
        .await
        .context("Read device access grant")
    }
}
