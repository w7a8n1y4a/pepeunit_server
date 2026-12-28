use sqlx::{Postgres, QueryBuilder};
use uuid::Uuid;

use crate::entities::devices::topics::Direction;
use crate::entities::identity::Agent;

pub(super) enum DeviceTable {
    Unit,
    Io,
    LinkedInput,
}
impl DeviceTable {
    pub(super) fn visible(&self, query: &mut QueryBuilder<Postgres>, viewer: &Agent) {
        match viewer {
            Agent::User(_) => {
                query.push("TRUE");
            }
            Agent::Unit(uuid) => {
                let column = match self {
                    Self::Unit => "unit.uuid",
                    Self::Io => "io.unit_uuid",
                    Self::LinkedInput => "linked_input.unit_uuid",
                };
                query.push(column).push(" = ").push_bind(*uuid);
            }
            _ => {
                query.push("FALSE");
            }
        }
    }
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
