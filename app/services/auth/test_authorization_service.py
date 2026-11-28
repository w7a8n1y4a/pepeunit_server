import uuid
from unittest.mock import MagicMock

import pytest
from sqlmodel import Session

from app.configs.errors import NoAccessError
from app.domain.unit_io_model import UnitIO
from app.domain.unit_model import Unit
from app.dto.agent.abc import Agent
from app.dto.enum import (
    AgentType,
    OwnershipType,
    UserRole,
    VisibilityLevel,
)
from app.repositories.permission_repository import PermissionRepository
from app.services.auth.authorization_service import AuthorizationService


@pytest.fixture
def permission_db():
    return MagicMock(spec=Session)


@pytest.fixture
def mock_agent():
    return MagicMock(spec=Agent)


@pytest.fixture
def authorization_service(permission_db, mock_agent):
    return AuthorizationService(
        PermissionRepository(permission_db), mock_agent
    )


def test_check_access_allowed_agent_type(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.USER
    authorization_service.check_access([AgentType.USER])


def test_check_access_disallowed_agent_type(authorization_service, mock_agent):
    mock_agent.type = AgentType.BOT
    with pytest.raises(NoAccessError):
        authorization_service.check_access([AgentType.USER])


def test_check_access_allowed_role(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.ADMIN
    authorization_service.check_access([AgentType.USER], [UserRole.ADMIN])


def test_check_access_disallowed_role(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.USER
    with pytest.raises(NoAccessError):
        authorization_service.check_access([AgentType.USER], [UserRole.ADMIN])


def test_check_access_owner_has_admin_access(
    authorization_service, mock_agent
):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.OWNER
    authorization_service.check_access([AgentType.USER], [UserRole.ADMIN])


def test_check_access_owner_default_access(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.OWNER
    authorization_service.check_access([AgentType.USER])


def test_check_access_admin_has_user_access(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.ADMIN
    authorization_service.check_access([AgentType.USER], [UserRole.USER])


def test_check_access_owner_has_user_access(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.OWNER
    authorization_service.check_access([AgentType.USER], [UserRole.USER])


def test_check_access_admin_is_not_owner(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.role = UserRole.ADMIN
    with pytest.raises(NoAccessError):
        authorization_service.check_access([AgentType.USER], [UserRole.OWNER])


def test_check_ownership_creator(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.uuid = uuid.uuid4()
    entity = MagicMock()
    entity.creator_uuid = mock_agent.uuid
    authorization_service.check_ownership(entity, [OwnershipType.CREATOR])


def test_check_ownership_not_creator(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    mock_agent.uuid = uuid.uuid4()
    entity = MagicMock()
    entity.creator_uuid = uuid.uuid4()
    with pytest.raises(NoAccessError):
        authorization_service.check_ownership(entity, [OwnershipType.CREATOR])


def test_check_ownership_unit(authorization_service, mock_agent):
    mock_agent.type = AgentType.UNIT
    mock_agent.uuid = uuid.uuid4()
    entity = MagicMock(spec=Unit)
    entity.uuid = mock_agent.uuid
    authorization_service.check_ownership(entity, [OwnershipType.UNIT])


def test_check_ownership_not_unit(authorization_service, mock_agent):
    mock_agent.type = AgentType.UNIT
    mock_agent.uuid = uuid.uuid4()
    mock_agent.name = "test"
    entity = MagicMock(spec=Unit)
    entity.uuid = uuid.uuid4()
    with pytest.raises(NoAccessError):
        authorization_service.check_ownership(entity, [OwnershipType.UNIT])


def test_check_ownership_unit_to_input_node(authorization_service, mock_agent):
    mock_agent.type = AgentType.UNIT
    entity = MagicMock(spec=UnitIO)
    entity.is_rewritable_input = True
    authorization_service.check_ownership(
        entity, [OwnershipType.UNIT_TO_INPUT_NODE]
    )


def test_check_ownership_not_unit_to_input_node(
    authorization_service, mock_agent
):
    mock_agent.type = AgentType.UNIT
    entity = MagicMock(spec=UnitIO)
    entity.is_rewritable_input = False
    with pytest.raises(NoAccessError):
        authorization_service.check_ownership(
            entity, [OwnershipType.UNIT_TO_INPUT_NODE]
        )


def test_check_visibility_public(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    entity = MagicMock()
    entity.visibility_level = VisibilityLevel.PUBLIC
    authorization_service.check_visibility(entity)


def test_check_visibility_internal_allowed(authorization_service, mock_agent):
    mock_agent.type = AgentType.USER
    entity = MagicMock()
    entity.visibility_level = VisibilityLevel.INTERNAL
    authorization_service.check_visibility(entity)


def test_check_visibility_internal_disallowed(
    authorization_service, mock_agent
):
    mock_agent.type = AgentType.BOT
    entity = MagicMock()
    entity.visibility_level = VisibilityLevel.INTERNAL
    with pytest.raises(NoAccessError):
        authorization_service.check_visibility(entity)


def test_check_visibility_private_allowed(
    authorization_service, mock_agent, permission_db
):
    mock_agent.type = AgentType.USER
    mock_agent.uuid = uuid.uuid4()
    entity = Unit(
        visibility_level=VisibilityLevel.PRIVATE, creator_uuid=uuid.uuid4()
    )
    permission_db.scalar.return_value = True
    authorization_service.check_visibility(entity)


def test_check_visibility_private_disallowed(
    authorization_service, mock_agent, permission_db
):
    mock_agent.type = AgentType.USER
    mock_agent.uuid = uuid.uuid4()
    entity = Unit(
        visibility_level=VisibilityLevel.PRIVATE, creator_uuid=uuid.uuid4()
    )
    permission_db.scalar.return_value = False
    with pytest.raises(NoAccessError):
        authorization_service.check_visibility(entity)


def test_check_visibility_private_bot_disallowed(
    authorization_service, mock_agent
):
    mock_agent.type = AgentType.BOT
    entity = MagicMock()
    entity.visibility_level = VisibilityLevel.PRIVATE
    with pytest.raises(NoAccessError):
        authorization_service.check_visibility(entity)


@pytest.mark.parametrize("resource_type", [Unit, UnitIO])
@pytest.mark.parametrize("agent_type", [AgentType.USER, AgentType.UNIT])
def test_private_owner_does_not_need_grant(
    authorization_service, mock_agent, permission_db, resource_type, agent_type
):
    mock_agent.type = agent_type
    mock_agent.uuid = uuid.uuid4()
    unit_uuid = (
        mock_agent.uuid if agent_type == AgentType.UNIT else uuid.uuid4()
    )
    fields = {
        "visibility_level": VisibilityLevel.PRIVATE,
        "creator_uuid": mock_agent.uuid
        if agent_type == AgentType.USER
        else uuid.uuid4(),
    }
    resource = (
        Unit(uuid=unit_uuid, **fields)
        if resource_type is Unit
        else UnitIO(unit_uuid=unit_uuid, **fields)
    )

    authorization_service.check_visibility(resource)

    permission_db.scalar.assert_not_called()


def test_unit_ownership_requires_own_unit_io(
    authorization_service, mock_agent
):
    mock_agent.type = AgentType.UNIT
    mock_agent.uuid = uuid.uuid4()
    mock_agent.name = "test"
    node = UnitIO(unit_uuid=uuid.uuid4())

    with pytest.raises(NoAccessError):
        authorization_service.check_ownership(node, [OwnershipType.UNIT])
