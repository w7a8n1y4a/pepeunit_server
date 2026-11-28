from alembic import op

revision = "1e04be2dc559"
down_revision = "b8ea72ce41c6"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        DELETE FROM permissions AS permission USING units AS unit
        WHERE permission.resource_unit_uuid = unit.uuid
          AND (permission.agent_user_uuid = unit.creator_uuid
               OR permission.agent_unit_uuid = unit.uuid)
        """
    )
    op.execute(
        """
        DELETE FROM permissions AS permission USING units_io AS io
        WHERE permission.resource_unit_io_uuid = io.uuid
          AND (permission.agent_user_uuid = io.creator_uuid
               OR permission.agent_unit_uuid = io.unit_uuid)
        """
    )
    op.execute(
        """
        WITH duplicates AS (
            SELECT uuid, ROW_NUMBER() OVER (
                PARTITION BY agent_user_uuid, agent_unit_uuid,
                             resource_unit_uuid, resource_unit_io_uuid
                ORDER BY uuid
            ) AS position
            FROM permissions
        )
        DELETE FROM permissions
        USING duplicates
        WHERE permissions.uuid = duplicates.uuid AND duplicates.position > 1
        """
    )
    op.create_unique_constraint(
        "uq_permissions_agent_resource",
        "permissions",
        [
            "agent_user_uuid",
            "agent_unit_uuid",
            "resource_unit_uuid",
            "resource_unit_io_uuid",
        ],
        postgresql_nulls_not_distinct=True,
    )


def downgrade() -> None:
    op.execute(
        """
        WITH resources AS (
            SELECT 'Unit' AS resource_type, uuid AS unit_uuid,
                   uuid AS resource_unit_uuid, NULL::uuid AS resource_unit_io_uuid,
                   creator_uuid
            FROM units
            UNION ALL
            SELECT 'UnitIO', unit_uuid, NULL::uuid, uuid, creator_uuid
            FROM units_io
        )
        INSERT INTO permissions (
            uuid, agent_type, agent_user_uuid, agent_unit_uuid,
            resource_type, resource_unit_uuid, resource_unit_io_uuid
        )
        SELECT gen_random_uuid(), agent.type, agent.user_uuid, agent.unit_uuid,
               resource.resource_type, resource.resource_unit_uuid,
               resource.resource_unit_io_uuid
        FROM resources AS resource
        CROSS JOIN LATERAL (
            VALUES ('User', resource.creator_uuid, NULL::uuid),
                   ('Unit', NULL::uuid, resource.unit_uuid)
        ) AS agent(type, user_uuid, unit_uuid)
        WHERE agent.user_uuid IS NOT NULL OR agent.unit_uuid IS NOT NULL
        ON CONFLICT ON CONSTRAINT uq_permissions_agent_resource DO NOTHING
        """
    )
    op.execute(
        """
        WITH endpoints AS (
            SELECT source.unit_uuid AS sender, source.uuid AS output_uuid,
                   target.unit_uuid AS receiver, target.uuid AS input_uuid
            FROM links
            JOIN units_io AS source ON source.uuid = links.output_uuid
            JOIN units_io AS target ON target.uuid = links.input_uuid
            WHERE source.unit_uuid IS NOT NULL AND target.unit_uuid IS NOT NULL
        ), grants AS (
            SELECT sender AS agent_uuid, 'UnitIO' AS resource_type,
                   NULL::uuid AS unit_uuid, input_uuid AS io_uuid
            FROM endpoints
            UNION
            SELECT receiver, 'UnitIO', NULL::uuid, output_uuid FROM endpoints
            UNION
            SELECT sender, 'Unit', receiver, NULL::uuid FROM endpoints
        )
        INSERT INTO permissions (
            uuid, agent_type, agent_unit_uuid, resource_type,
            resource_unit_uuid, resource_unit_io_uuid
        )
        SELECT gen_random_uuid(), 'Unit', agent_uuid, resource_type, unit_uuid, io_uuid
        FROM grants
        ON CONFLICT ON CONSTRAINT uq_permissions_agent_resource DO NOTHING
        """
    )
    op.drop_constraint(
        "uq_permissions_agent_resource", "permissions", type_="unique"
    )
