import uuid as uuid_pkg
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest

from app.entities.devices.unit import Unit
from app.entities.identity.agent import Agent, AgentBot, AgentUser
from app.entities.identity.enums import AgentStatus, UserRole
from app.entities.operations.enums import OperationTaskType
from app.entities.shared.enums import VisibilityLevel
from app.entities.shared.error_codes import ErrorCode
from app.entities.shared.resource_access import ResourceAccess
from app.use_cases.identity.authentication.identity import RequestIdentity
from app.use_cases.operations.api_e2e.launch import ScheduleApiE2ETests
from app.use_cases.operations.shared.job import BackgroundJob
from app.use_cases.operations.tasks.scheduling import StartOperation
from app.use_cases.shared.errors import NoAccessError


@pytest.mark.parametrize(
    ("role", "error_code"),
    [
        (None, ErrorCode.ACCESS_AGENT_TYPE_NOT_ALLOWED),
        (UserRole.USER, ErrorCode.ACCESS_ROLE_NOT_ALLOWED),
        (UserRole.ADMIN, ErrorCode.ACCESS_ROLE_NOT_ALLOWED),
        (UserRole.OWNER, None),
    ],
)
def test_only_owner_schedules_api_e2e(
    role: UserRole | None, error_code: ErrorCode | None
) -> None:
    agent: Agent = AgentBot()
    if role is not None:
        agent = AgentUser(
            uuid=uuid_pkg.uuid4(),
            name="user",
            role=role,
            status=AgentStatus.ACTIVE,
        )
    identity = RequestIdentity(Mock(), Mock(current_agent=agent), Mock())
    scheduler = Mock(spec=StartOperation)
    launch = ScheduleApiE2ETests(identity=identity, start_operation=scheduler)

    if error_code is not None:
        with pytest.raises(NoAccessError) as error:
            launch.execute()
        assert error.value.error_code == error_code
        scheduler.execute.assert_not_called()
        return

    assert launch.execute() is scheduler.execute.return_value
    scheduler.execute.assert_called_once_with(
        BackgroundJob(
            operation=OperationTaskType.INTEGRATION_TESTS, caller=agent
        )
    )


@pytest.mark.parametrize(
    ("visibility", "anonymous_allowed", "other_user_allowed"),
    [
        (VisibilityLevel.PUBLIC, True, True),
        (VisibilityLevel.INTERNAL, False, True),
        (VisibilityLevel.PRIVATE, False, False),
    ],
)
def test_unit_visibility_without_a_grant(
    visibility: VisibilityLevel,
    anonymous_allowed: bool,
    other_user_allowed: bool,
) -> None:
    creator = AgentUser(
        uuid=uuid_pkg.uuid4(),
        name="creator",
        role=UserRole.USER,
        status=AgentStatus.ACTIVE,
    )
    other = AgentUser(
        uuid=uuid_pkg.uuid4(),
        name="other",
        role=UserRole.OWNER,
        status=AgentStatus.ACTIVE,
    )
    timestamp = datetime.now(UTC)
    unit = Unit(
        name="controller",
        create_datetime=timestamp,
        last_update_datetime=timestamp,
        creator_uuid=creator.uuid,
        visibility_level=visibility,
        target_branch="main",
        repo_uuid=uuid_pkg.uuid4(),
    )

    assert ResourceAccess.can_view_without_grant(unit, creator)
    assert (
        ResourceAccess.can_view_without_grant(unit, other)
        is other_user_allowed
    )
    assert (
        ResourceAccess.can_view_without_grant(unit, AgentBot())
        is anonymous_allowed
    )
