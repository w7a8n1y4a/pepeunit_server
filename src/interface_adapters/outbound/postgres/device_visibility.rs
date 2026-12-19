use sqlx::{Postgres, QueryBuilder};
use uuid::Uuid;

use crate::entities::devices::topics::{Direction, Visibility};
use crate::entities::identity::Agent;
use crate::entities::identity::permissions::{GrantHolder, VisibilityAccess};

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
        query.push("(");
        let mut branches = query.separated(" OR ");
        for visibility in Visibility::ALL {
            let access = VisibilityAccess::for_agent(viewer, visibility);
            if matches!(access, VisibilityAccess::Denied) {
                continue;
            }
            branches
                .push("(")
                .push_unseparated(&level)
                .push_unseparated(" = ")
                .push_bind_unseparated(visibility.as_wire());
            if let VisibilityAccess::OwnerOrGrant(holder) = access {
                let creator = format!("{alias}.creator_uuid");
                let (owner, actor_column, other_actor) = match holder {
                    GrantHolder::User(_) => {
                        (creator.as_str(), "agent_user_uuid", "agent_unit_uuid")
                    }
                    GrantHolder::Unit(_) => (docked_unit, "agent_unit_uuid", "agent_user_uuid"),
                };
                branches
                    .push_unseparated(format!(" AND ({owner} = "))
                    .push_bind_unseparated(holder.uuid())
                    .push_unseparated(format!(
                        " OR EXISTS (SELECT 1 FROM permissions AS access WHERE
                          access.{resource_column} = {alias}.uuid AND access.{other_resource} IS NULL
                          AND access.{actor_column} = "
                    ))
                    .push_bind_unseparated(holder.uuid())
                    .push_unseparated(format!(" AND access.{other_actor} IS NULL))"));
            }
            branches.push_unseparated(")");
        }
        query.push(")");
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
