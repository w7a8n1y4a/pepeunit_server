use std::future::Future;

use anyhow::{Context, Result};
use uuid::Uuid;

use super::{
    catalog::BotCatalog,
    dispatch::{BotOperations, BotOutcome},
    transport::BotDisplay,
    units::UnitBotOperations,
    views::{BotFilters, BotList, Decree, View},
};
use crate::entities::{
    identity::Agent, instances::PublicMetrics, language::Language, shared::error_code::ErrorCode,
};
use crate::use_cases::{
    dashboards::DashboardStore,
    devices::{
        firmware::revisions::{FirmwareScheduler, ScheduleFirmwareFleet},
        unit::{UnitCatalog, UnitOwners},
        unit_io::UnitIoStore,
        unit_list::UnitListStore,
        unit_logs::{UnitLogHistory, UnitLogTopics},
    },
    errors::{ApplicationError, Fault},
    federation::{
        PeerStore,
        collection::FederationRuntime,
        management::{FederationScheduler, PeerManagement, PeerScan, SchedulePeerScan},
    },
    instances::monitoring::{InstanceMetricCounts, ReadInstanceMetrics},
    notifications::NotificationInbox,
    operations::api_e2e_launch::{ApiE2eScheduler, ScheduleApiE2eTests},
    repositories::{
        RepositoryCatalog, RepositoryCredentialVault,
        mutation::{RepositoryScheduler, ScheduleRepositoryFleetSync, ScheduleRepositorySync},
    },
};

pub struct BotCases<R, V, H, U, J> {
    pub catalog: BotCatalog<R, V, H>,
    pub metrics: ReadInstanceMetrics<R>,
    pub unit: U,
    pub jobs: J,
}

pub struct BotJobCases<R, V, D, E, F, S> {
    pub update_repository: ScheduleRepositorySync<R, V, D>,
    pub update_repositories: ScheduleRepositoryFleetSync<D>,
    pub update_firmware: ScheduleFirmwareFleet<F>,
    pub scan: SchedulePeerScan<R, S>,
    pub test: ScheduleApiE2eTests<E>,
}

pub trait BotJobOperations: Send + Sync {
    fn action(
        &self,
        agent: &Agent,
        view: View,
        params: &str,
        lang: Language,
    ) -> impl Future<Output = Result<BotOutcome, ApplicationError>> + Send;
}

impl<R, V, H, U, J> BotOperations for BotCases<R, V, H, U, J>
where
    R: Clone
        + InstanceMetricCounts
        + RepositoryCatalog
        + UnitCatalog
        + UnitOwners
        + UnitListStore
        + UnitIoStore
        + UnitLogTopics
        + DashboardStore
        + PeerStore
        + PeerManagement
        + FederationRuntime
        + NotificationInbox,
    V: RepositoryCredentialVault + Clone,
    H: UnitLogHistory + Clone,
    U: UnitBotOperations,
    J: BotJobOperations,
{
    async fn metrics(&self, public_only: bool) -> Result<PublicMetrics> {
        self.metrics.execute(public_only).await
    }

    async fn list(
        &self,
        agent: &Agent,
        view: View,
        filters: &BotFilters,
        display: BotDisplay<'_>,
    ) -> Result<BotList, ApplicationError> {
        self.catalog.list(agent, view, filters, display).await
    }

    async fn detail(
        &self,
        agent: &Agent,
        view: View,
        uuid: Uuid,
        page: i64,
        display: BotDisplay<'_>,
        log: bool,
    ) -> Result<BotOutcome, ApplicationError> {
        if view == View::Unit && !log {
            self.unit.card(agent, uuid, page, display).await
        } else {
            self.catalog
                .detail(agent, view, uuid, page, display, log)
                .await
        }
    }

    async fn action(
        &self,
        agent: &Agent,
        view: View,
        params: &str,
        lang: Language,
    ) -> Result<BotOutcome, ApplicationError> {
        if view == View::Unit {
            let (action, uuid) = params
                .rsplit_once('_')
                .context("Telegram Unit action has no Unit UUID")?;
            let uuid = Uuid::try_parse(uuid).map_err(|_| {
                Fault::invalid(
                    ErrorCode::UnitUuidInvalid,
                    format!("Unit '{uuid}' is not a UUID"),
                )
            })?;
            self.unit.action(agent, uuid, action, lang).await
        } else {
            self.jobs.action(agent, view, params, lang).await
        }
    }
}

impl<R, V, D, E, F, S> BotJobOperations for BotJobCases<R, V, D, E, F, S>
where
    R: PeerManagement + FederationRuntime + RepositoryCatalog,
    V: RepositoryCredentialVault,
    D: RepositoryScheduler,
    E: ApiE2eScheduler,
    F: FirmwareScheduler,
    S: FederationScheduler,
{
    async fn action(
        &self,
        agent: &Agent,
        view: View,
        params: &str,
        lang: Language,
    ) -> Result<BotOutcome, ApplicationError> {
        let (action, uuid) = params
            .split_once('_')
            .map_or((params, None), |(action, uuid)| (action, Some(uuid)));
        let Ok(action) = action.parse::<Decree>() else {
            return Ok(BotOutcome::Expired);
        };
        let (label, task) = match (view, action) {
            (View::Control, Decree::IntegrationTests) => (
                lang.text("Operation scheduled", "Операция запланирована"),
                self.test.execute(agent).await?,
            ),
            (View::Control, Decree::ScanAll) => (
                lang.text("Operation scheduled", "Операция запланирована"),
                self.scan.execute(agent, PeerScan::All).await?.uuid,
            ),
            (View::Control, Decree::UpdateAllRepos) => (
                lang.text("Operation scheduled", "Операция запланирована"),
                self.update_repositories.execute(agent).await?,
            ),
            (View::Control, Decree::UpdateAllUnitsFirmware) => (
                lang.text("Operation scheduled", "Операция запланирована"),
                self.update_firmware.execute(agent).await?,
            ),
            (View::Repo, Decree::LocalUpdate) => {
                let uuid = uuid.context("Telegram repository action has no repository UUID")?;
                let uuid = Uuid::try_parse(uuid).map_err(|_| {
                    Fault::invalid(
                        ErrorCode::RepoUuidInvalid,
                        format!("Repo '{uuid}' is not a UUID"),
                    )
                })?;
                (
                    lang.text(
                        "Repository update scheduled",
                        "Обновление репозитория запланировано",
                    ),
                    self.update_repository.execute(agent, uuid).await?,
                )
            }
            (View::Peer, Decree::Scan) => {
                let uuid = Uuid::try_parse(uuid.context("Telegram peer action has no peer UUID")?)
                    .context("Telegram peer UUID is invalid")?;
                (
                    lang.text("Peer scan scheduled", "Опрос инстанса запланирован"),
                    self.scan.execute(agent, PeerScan::One(uuid)).await?.uuid,
                )
            }
            _ => return Ok(BotOutcome::Expired),
        };
        Ok(BotOutcome::Answer(format!(
            "{label}. {} {task}",
            lang.text("Task", "Задача")
        )))
    }
}
