import logging
import uuid as uuid_pkg

from app.entities.identity.user import User
from app.use_cases.dashboards.ports.storage import GrafanaGateway
from app.use_cases.devices.ports.messaging import MessageProcessorNotifier
from app.use_cases.devices.ports.unit_storage import UnitIOStore, UnitStore
from app.use_cases.devices.units.history import ClearUnitHistory
from app.use_cases.identity.ports.accounts import UserStore
from app.use_cases.operations.api_e2e.names import ApiE2EDataNames
from app.use_cases.repositories.ports.worktrees import (
    GitWorktrees,
    RepositoryStore,
)
from app.use_cases.shared.errors import ExternalServiceError
from app.use_cases.shared.ports.configuration import InstanceConfiguration
from app.use_cases.shared.queries.filters import RepoQuery, UnitQuery


class TestAccountCleanup:
    GRAFANA_MAIN_ORG_ID = "1"

    def __init__(
        self,
        *,
        clear_unit_history: ClearUnitHistory,
        git_worktrees: GitWorktrees,
        grafana: GrafanaGateway,
        names: ApiE2EDataNames,
        notifier: MessageProcessorNotifier,
        repos: RepositoryStore,
        runtime: InstanceConfiguration,
        unit_ios: UnitIOStore,
        units: UnitStore,
        users: UserStore,
    ) -> None:
        self.clear_unit_history = clear_unit_history
        self.git_worktrees = git_worktrees
        self.grafana = grafana
        self.names = names
        self.notifier = notifier
        self.repos = repos
        self.runtime = runtime
        self.unit_ios = unit_ios
        self.units = units
        self.users = users

    def delete_units(self, account_uuid: uuid_pkg.UUID) -> None:
        _, units = self.units.list(UnitQuery(creator_uuid=account_uuid))
        for unit, _ in units:
            current = self.units.get(unit.uuid, for_update=True)
            if current is None or current.creator_uuid != account_uuid:
                continue
            io_uuids = [
                unit_io.uuid
                for unit_io in self.unit_ios.list_for_unit(unit.uuid)
            ]
            self.clear_unit_history.execute(unit.uuid, io_uuids)
            self.units.delete(unit.uuid)
        if units:
            self.notifier.reload()

    def delete_account(self, account: User, run_id: str | None) -> None:
        _, repos = self.repos.list(RepoQuery(creator_uuid=account.uuid))
        for repo, _ in repos:
            current = self.repos.get(repo.uuid, for_update=True)
            if current is None or current.creator_uuid != account.uuid:
                continue
            count, _ = self.units.list(
                UnitQuery(repo_uuid=current.uuid, limit=0)
            )
            if count == 0:
                self.git_worktrees.delete_repo(current)
                self.repos.delete(current.uuid)
        current = self.users.get(account.uuid, for_update=True)
        if current is None or not self.names.matches_account(current, run_id):
            return
        self.delete_grafana_org(current)
        self.users.delete(current.uuid)

    def delete_grafana_org(self, account: User) -> None:
        org_id = account.grafana_org_id
        if (
            not org_id
            or org_id == self.GRAFANA_MAIN_ORG_ID
            or (not self.runtime.get().pu_ff_grafana_integration_enable)
        ):
            return
        try:
            if self.grafana.get_org_name(org_id) == account.hash_public_key:
                self.grafana.delete_org(org_id)
        except ExternalServiceError as error:
            logging.warning(
                "Could not remove API E2E Grafana organization %s (%s)",
                org_id,
                error,
            )
