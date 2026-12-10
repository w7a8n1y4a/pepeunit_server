use sqlx::{Postgres, QueryBuilder};
use uuid::Uuid;

use crate::entities::devices::topics::{Direction, Visibility};
use crate::entities::identity::Agent;

pub(super) enum DeviceTable {
    Unit,
    Io,
    LinkedInput,
    LinkedOutput,
}

impl DeviceTable {
    pub(super) fn visible(&self, query: &mut QueryBuilder<Postgres>, viewer: &Agent) {
        let (alias, resource_column, other_resource, docked_unit) = match self {
            Self::Unit => (
                "unit",
                "resource_unit_uuid",
                "resource_unit_io_uuid",
                "unit.uuid",
            ),
            Self::Io => (
                "io",
                "resource_unit_io_uuid",
                "resource_unit_uuid",
                "io.unit_uuid",
            ),
            Self::LinkedOutput => (
                "linked_output",
                "resource_unit_io_uuid",
                "resource_unit_uuid",
                "linked_output.unit_uuid",
            ),
            Self::LinkedInput => (
                "linked_input",
                "resource_unit_io_uuid",
                "resource_unit_uuid",
                "linked_input.unit_uuid",
            ),
        };
        let level = format!("{alias}.visibility_level");
        query
            .push("(")
            .push(&level)
            .push(" = ")
            .push_bind(Visibility::Public.as_wire());
        let (uuid, owner, actor_column, other_actor) = match viewer {
            Agent::User(user) => (
                user.uuid,
                format!("{alias}.creator_uuid"),
                "agent_user_uuid",
                "agent_unit_uuid",
            ),
            Agent::Unit(uuid) => (
                *uuid,
                docked_unit.to_owned(),
                "agent_unit_uuid",
                "agent_user_uuid",
            ),
            _ => {
                query.push(")");
                return;
            }
        };
        query
            .push(" OR ")
            .push(&level)
            .push(" = ")
            .push_bind(Visibility::Internal.as_wire())
            .push(" OR (")
            .push(&level)
            .push(" = ")
            .push_bind(Visibility::Private.as_wire())
            .push(" AND (")
            .push(owner)
            .push(" = ")
            .push_bind(uuid)
            .push(" OR EXISTS (SELECT 1 FROM permissions AS access WHERE ")
            .push(format!(
                "access.{resource_column} = {alias}.uuid AND access.{other_resource} IS NULL"
            ))
            .push(format!(" AND access.{actor_column} = "))
            .push_bind(uuid)
            .push(format!(" AND access.{other_actor} IS NULL))))"));
    }
}

pub(super) fn user_has_io_grant(query: &mut QueryBuilder<Postgres>, user: Uuid) {
    query
        .push(
            "EXISTS (SELECT 1 FROM permissions WHERE resource_unit_io_uuid = io.uuid
            AND resource_unit_uuid IS NULL AND agent_unit_uuid IS NULL AND agent_user_uuid = ",
        )
        .push_bind(user)
        .push(")");
}

pub(super) fn input_allows_link(query: &mut QueryBuilder<Postgres>, reserved_inputs: &[String]) {
    query
        .push("(NOT (io.topic_name = ANY(")
        .push_bind(reserved_inputs)
        .push(")) OR io.creator_uuid = links.creator_uuid)");
}

pub(super) fn linked_to_owned_output(query: &mut QueryBuilder<Postgres>, owner: Uuid) {
    query
        .push("(io.type = ")
        .push_bind(Direction::Input.as_wire())
        .push(" AND linked_output.type = ")
        .push_bind(Direction::Output.as_wire())
        .push(" AND linked_output.unit_uuid = ")
        .push_bind(owner)
        .push(")");
}
