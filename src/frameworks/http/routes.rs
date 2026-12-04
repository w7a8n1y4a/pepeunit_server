use std::{path::PathBuf, sync::Arc};

use anyhow::Result;
use axum::Router;
use tokio_util::sync::CancellationToken;

use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
    firmware_jobs::{FirmwareJobs, RevisionWorkflow},
    lifecycle::RestartRequest,
    repository_jobs::RepositoryJobs,
};
use crate::interface_adapters::inbound::http::{
    PublicApi, PublishedView,
    account_writes::AccountWritesApi,
    dashboards::DashboardsApi,
    e2e_cleanup::ApiE2eCleanupApi,
    federation::FederationApi,
    firmware_downloads::{FirmwareDownloadsApi, UnitLogDownloadsApi},
    firmware_environment::FirmwareEnvironmentApi,
    firmware_updates::FirmwareUpdatesApi,
    grafana_auth::{GrafanaAuthApi, GrafanaSessionCookie},
    icons::IconsApi,
    instance_operations::InstanceOperationsApi,
    instances::InstanceOwnerApi,
    io_writes::UnitIoWritesApi,
    login::LoginApi,
    manifests::ManifestApi,
    mqtt::MqttApi,
    notifications::NotificationsApi,
    permissions::PermissionsApi,
    pipe_configuration::DataPipeConfigApi,
    repositories::RepositoriesApi,
    repository_writes::RepositoryWritesApi,
    routing_timing::RoutingTimingApi,
    sample_archives::SampleArchivesApi,
    samples::DataPipeSamplesApi,
    unit_io::UnitIoApi,
    unit_management::UnitManagementApi,
    units::UnitsApi,
    users::UsersApi,
};
use crate::interface_adapters::instance_settings::SettingsDocuments;
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    documents::{
        data_pipe_config::YamlDataPipe, firmware_archives::LocalFirmwareArchives, images::PngIcons,
        sample_csv::DataPipeCsv, unit_logs::LocalUnitLogWriter,
        unit_manifest::UnitManifestRepository,
    },
    git::{GitWorktrees, hosting::HostingApi},
    grafana::GrafanaApi,
    postgres::PostgresStore,
    processor_configuration::CachedGitDefinitions,
    redis::{
        ProcessorReload, RedisChallenges, RedisTelegramLinks, grafana::RedisGrafanaAccess,
        notifications::RedisNotifications,
    },
    routing_meter::RoutingMeter,
    security::{jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, signatures::Mldsa87},
    telegram::TelegramMenuRefresh,
};
use crate::use_cases::{
    dashboards::{
        datasource::ReadDatasource,
        management::{
            CreateDashboard, CreateDashboardPanel, LinkPanelUnitIo, ListDashboards, ReadDashboard,
            ReadDashboardPanels, RemoveDashboard, RemoveDashboardPanel, UnlinkPanelUnitIo,
        },
        publication::PublishDashboard,
    },
    devices::{
        access::AuthorizeMqttTopic,
        environment::{
            MeasureUnitEnvironment, ReadUnitEnvironment, ResetUnitEnvironment, SaveUnitEnvironment,
        },
        firmware::{
            ReadFirmwareVersion,
            artifacts::DownloadFirmware,
            revisions::{ChangeFirmware, PreviewFirmwareChange, ScheduleFirmwareFleet},
        },
        links::{
            CheckLinkCompatibility, CompareLinkContracts, CreateLink, ReadLinkEndpoints, RemoveLink,
        },
        manifest::{PreviewManifest, ReadManifestDocumentation},
        messages::{InspectInputState, SendInputState},
        unit::{ReadUnit, ReadUnitState, SetUnitState},
        unit_io::{ChangeUnitIoSettings, ListUnitIos, ReadUnitIo},
        unit_list::ListUnits,
        unit_logs::{ExportUnitLogs, ListUnitLogs},
        unit_management::{CreateUnit, ListUnitTopics, RemoveUnit},
    },
    federation::{
        ReadPeerAddresses, ReadPeers,
        management::{
            ChangePeerTrust, FederationScheduler, RegisterPeer, RemovePeer, SchedulePeerScan,
        },
    },
    identity::{
        ResolveAgent,
        accounts::{ChangeLogin, ListUsers, ReadUser},
        grafana::{
            AuthorizeGrafanaClient, ExchangeGrafanaCode, GrafanaClient, IssueGrafanaTicket,
            ReadGrafanaProfile, RedeemGrafanaTicket,
        },
        icons::{ReadIcon, UploadIcon},
        login::{AuthenticateUser, IssueLoginChallenge},
        permissions::{GrantResourcePermission, ListResourcePermissions, RevokeResourcePermission},
        registration::{ChangeAccountAccess, RegisterUser},
        telegram::OfferTelegramVerification,
    },
    instances::{
        manage::ChangeInstanceSettings,
        monitoring::{ReadInstanceResources, ReadInstanceSettings, ReadInstanceTraffic},
    },
    notifications::{
        ChangeNotificationSettings, ListNotifications, MarkAllNotificationsRead,
        MarkNotificationRead, ReadNotification, ReadNotificationSettings, SubscribeNotifications,
    },
    operations::{
        CreateOperation,
        api_e2e_cleanup::{ClearApiE2eData, RemoveTestAccount, TestAccountCleanup},
        api_e2e_launch::ScheduleApiE2eTests,
        restart::RequestInstanceRestart,
    },
    repositories::{
        DescribeRepository, ListFirmwarePlatforms, ListRepositories, ListRepositoryCommits,
        ReadRepositoryCredentials, RemoveRepository,
        mutation::{
            CreateGitRepository, RegisterGitRepository, SaveRepositoryCredentials,
            ScheduleRepositoryFleetSync, ScheduleRepositorySync,
        },
    },
    telemetry::{
        pipe_documents::{
            DownloadDataPipeConfig, PipeConfiguration, PreviewDataPipeConfig, ReadDataPipeOptions,
            SaveDataPipeConfig,
        },
        resources::ReadUnitIoTraffic,
        routing_timing::{ReadRoutingTiming, RemoveRoutingTiming, StartRoutingTiming},
        sample_archives::{ExportDataPipeSamples, ImportDataPipeSamples},
        samples::{ClearDataPipeSamples, ReadDataPipeSamples},
    },
};

type TestCleanup = TestAccountCleanup<
    PostgresStore,
    ClickHouseStore,
    GitWorktrees<PostgresStore>,
    GrafanaApi<PostgresStore>,
    ProcessorReload,
>;
type PipeDocuments = PipeConfiguration<
    PostgresStore,
    GitWorktrees<PostgresStore>,
    Arc<UnitManifestRepository>,
    YamlDataPipe,
>;
type LinkContracts = CompareLinkContracts<
    PostgresStore,
    GitWorktrees<PostgresStore>,
    Arc<UnitManifestRepository>,
    CachedGitDefinitions,
>;

pub(super) struct HttpRoutes<'a> {
    pub(super) prefix: &'a str,
    pub(super) postgres: &'a PostgresStore,
    pub(super) tokens: &'a JwtTokens,
    pub(super) published: &'a Arc<PublishedView>,
    pub(super) domain: &'a str,
    pub(super) resources: &'a ClickHouseStore,
    pub(super) samples: &'a ClickHouseStore,
    pub(super) notifier: &'a ProcessorReload,
}

pub(super) struct DeviceRoutes<'a> {
    pub(super) credentials: &'a EncryptedRepositoryVault,
    pub(super) reserved_inputs: Arc<[String]>,
    pub(super) temporary: PathBuf,
    pub(super) firmware_jobs: &'a FirmwareJobs,
    pub(super) revisions: Arc<RevisionWorkflow>,
    pub(super) link_contracts: Arc<LinkContracts>,
    pub(super) traffic: ClickHouseStore,
}

impl HttpRoutes<'_> {
    fn identity(&self) -> ResolveAgent<JwtTokens, PostgresStore> {
        ResolveAgent {
            accounts: self.postgres.clone(),
            tokens: self.tokens.clone(),
        }
    }

    pub(super) fn instances(
        &self,
        federation_jobs: impl FederationScheduler + 'static,
        cleanup: Arc<TestCleanup>,
        e2e_jobs: &ApiE2eJobs,
        restart: RestartRequest,
        has_grafana_credentials: bool,
    ) -> Result<Router> {
        Ok(PublicApi {
            identity: self.identity(),
            peers: ReadPeers(self.postgres.clone()),
            addresses: ReadPeerAddresses(self.postgres.clone()),
            published: self.published.clone(),
        }
        .router(self.prefix)
        .merge(
            FederationApi {
                identity: self.identity(),
                register: RegisterPeer(self.postgres.clone()),
                change: ChangePeerTrust(self.postgres.clone()),
                remove: RemovePeer(self.postgres.clone()),
                scan: SchedulePeerScan {
                    store: self.postgres.clone(),
                    scheduler: federation_jobs,
                },
            }
            .router(self.prefix),
        )
        .merge(
            ApiE2eCleanupApi {
                identity: self.identity(),
                remove_account: RemoveTestAccount(cleanup.clone()),
                clear: ClearApiE2eData::new(cleanup),
            }
            .router(self.prefix),
        )
        .merge(
            InstanceOperationsApi {
                identity: self.identity(),
                e2e: ScheduleApiE2eTests(e2e_jobs.clone()),
                restart: RequestInstanceRestart {
                    operations: CreateOperation(self.postgres.clone()),
                    restart,
                },
            }
            .router(self.prefix),
        )
        .merge(MqttApi::router(
            AuthorizeMqttTopic {
                identity: self.identity(),
                topics: self.postgres.clone(),
                domain: self.domain.to_owned(),
            },
            self.prefix,
        ))
        .merge(
            InstanceOwnerApi {
                identity: self.identity(),
                settings: ReadInstanceSettings(self.postgres.clone()),
                change: ChangeInstanceSettings {
                    store: self.postgres.clone(),
                    documents: SettingsDocuments::new()?,
                    has_grafana_credentials,
                },
                history: ReadInstanceResources(self.resources.clone()),
                traffic: ReadInstanceTraffic {
                    settings: self.postgres.clone(),
                    resources: self.resources.clone(),
                },
            }
            .router(self.prefix),
        ))
    }

    pub(super) fn accounts(
        &self,
        grafana: &GrafanaApi<PostgresStore>,
        menus: &TelegramMenuRefresh<PostgresStore>,
        telegram_links: RedisTelegramLinks,
        pending: RedisChallenges,
        redis_notifications: &RedisNotifications,
        shutdown: &CancellationToken,
    ) -> Router {
        Router::new()
            .merge(
                IconsApi {
                    read: ReadIcon(self.postgres.clone()),
                    upload: UploadIcon {
                        identity: self.identity(),
                        images: PngIcons,
                        icons: self.postgres.clone(),
                    },
                }
                .router(self.prefix),
            )
            .merge(
                AccountWritesApi {
                    identity: self.identity(),
                    register: RegisterUser {
                        store: self.postgres.clone(),
                        signatures: Mldsa87,
                        images: PngIcons,
                        grafana: grafana.clone(),
                    },
                    access: ChangeAccountAccess {
                        store: self.postgres.clone(),
                        menu: menus.clone(),
                    },
                    verification: OfferTelegramVerification {
                        runtime: self.postgres.clone(),
                        codes: telegram_links,
                    },
                }
                .router(self.prefix),
            )
            .merge(
                UsersApi {
                    identity: self.identity(),
                    read: ReadUser(self.postgres.clone()),
                    list: ListUsers(self.postgres.clone()),
                    change_login: ChangeLogin(self.postgres.clone()),
                    instance: self.published.clone(),
                }
                .router(self.prefix),
            )
            .merge(
                PermissionsApi {
                    identity: self.identity(),
                    grant: GrantResourcePermission(self.postgres.clone()),
                    list: ListResourcePermissions(self.postgres.clone()),
                    revoke: RevokeResourcePermission(self.postgres.clone()),
                    instance: self.published.clone(),
                }
                .router(self.prefix),
            )
            .merge(
                NotificationsApi {
                    identity: self.identity(),
                    read: ReadNotification(self.postgres.clone()),
                    list: ListNotifications(self.postgres.clone()),
                    mark: MarkNotificationRead(self.postgres.clone()),
                    mark_all: MarkAllNotificationsRead(self.postgres.clone()),
                    read_settings: ReadNotificationSettings(self.postgres.clone()),
                    change_settings: ChangeNotificationSettings(self.postgres.clone()),
                    subscribe: SubscribeNotifications {
                        runtime: self.postgres.clone(),
                        stream: redis_notifications.clone(),
                    },
                    instance: self.published.clone(),
                    shutdown: shutdown.clone(),
                }
                .router(self.prefix),
            )
            .merge(
                LoginApi {
                    identity: self.identity(),
                    challenge: IssueLoginChallenge {
                        accounts: self.postgres.clone(),
                        tokens: self.tokens.clone(),
                        pending: pending.clone(),
                        domain: self.domain.to_owned(),
                    },
                    authenticate: AuthenticateUser {
                        accounts: self.postgres.clone(),
                        tokens: self.tokens.clone(),
                        pending,
                        signature: Mldsa87,
                        domain: self.domain.to_owned(),
                    },
                }
                .router(self.prefix),
            )
    }

    pub(super) fn dashboards(
        &self,
        grafana: &GrafanaApi<PostgresStore>,
        grafana_access: RedisGrafanaAccess,
        grafana_redirect: String,
        secure: bool,
        pipe_documents: &YamlDataPipe,
    ) -> Router {
        Router::new()
            .merge(
                GrafanaAuthApi {
                    identity: self.identity(),
                    issue: IssueGrafanaTicket {
                        runtime: self.postgres.clone(),
                        tokens: self.tokens.clone(),
                        tickets: grafana_access.clone(),
                    },
                    redeem: RedeemGrafanaTicket {
                        runtime: self.postgres.clone(),
                        tickets: grafana_access.clone(),
                    },
                    authorize: AuthorizeGrafanaClient {
                        configured: GrafanaClient {
                            client_id: GrafanaClient::ID.into(),
                            redirect_uri: grafana_redirect,
                        },
                        accounts: self.postgres.clone(),
                        users: ReadUser(self.postgres.clone()),
                        grafana: grafana.clone(),
                        grants: grafana_access.clone(),
                    },
                    token: ExchangeGrafanaCode(grafana_access.clone()),
                    profile: ReadGrafanaProfile {
                        runtime: self.postgres.clone(),
                        grants: grafana_access,
                    },
                    cookie: GrafanaSessionCookie::new(self.prefix, secure),
                }
                .router(self.prefix),
            )
            .merge(
                DashboardsApi {
                    identity: self.identity(),
                    instance: self.published.clone(),
                    create: CreateDashboard(self.postgres.clone()),
                    read: ReadDashboard(self.postgres.clone()),
                    list: ListDashboards(self.postgres.clone()),
                    delete: RemoveDashboard(self.postgres.clone()),
                    create_panel: CreateDashboardPanel(self.postgres.clone()),
                    panels: ReadDashboardPanels(self.postgres.clone()),
                    delete_panel: RemoveDashboardPanel(self.postgres.clone()),
                    link: LinkPanelUnitIo(self.postgres.clone()),
                    unlink: UnlinkPanelUnitIo(self.postgres.clone()),
                    publish: PublishDashboard {
                        store: self.postgres.clone(),
                        grafana: grafana.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents.clone(),
                        tokens: self.tokens.clone(),
                    },
                    datasource: ReadDatasource {
                        store: self.postgres.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents.clone(),
                    },
                }
                .router(self.prefix),
            )
    }

    pub(super) fn repositories(
        &self,
        manifests: Arc<UnitManifestRepository>,
        worktrees: &GitWorktrees<PostgresStore>,
        platforms: HostingApi<PostgresStore>,
        credentials: &EncryptedRepositoryVault,
        repository_jobs: &RepositoryJobs,
    ) -> Router {
        Router::new()
            .merge(
                ManifestApi {
                    identity: self.identity(),
                    preview: PreviewManifest(manifests.clone()),
                    readme: ReadManifestDocumentation(manifests.clone()),
                }
                .router(self.prefix),
            )
            .merge(
                RepositoryWritesApi {
                    identity: self.identity(),
                    worktrees: worktrees.clone(),
                    register: RegisterGitRepository {
                        creation: CreateGitRepository {
                            store: self.postgres.clone(),
                            platforms: platforms.clone(),
                            vault: credentials.clone(),
                            images: PngIcons,
                        },
                        dispatcher: repository_jobs.clone(),
                    },
                    credentials: SaveRepositoryCredentials {
                        store: self.postgres.clone(),
                        platforms,
                        vault: credentials.clone(),
                    },
                    sync: ScheduleRepositorySync {
                        store: self.postgres.clone(),
                        vault: credentials.clone(),
                        dispatcher: repository_jobs.clone(),
                    },
                    fleet: ScheduleRepositoryFleetSync(repository_jobs.clone()),
                }
                .router(self.prefix),
            )
            .merge(
                RepositoriesApi {
                    identity: self.identity(),
                    describe: DescribeRepository {
                        catalog: self.postgres.clone(),
                        worktrees: worktrees.clone(),
                    },
                    list: ListRepositories {
                        catalog: self.postgres.clone(),
                        worktrees: worktrees.clone(),
                    },
                    commits: ListRepositoryCommits {
                        catalog: self.postgres.clone(),
                        worktrees: worktrees.clone(),
                    },
                    platforms: ListFirmwarePlatforms {
                        catalog: self.postgres.clone(),
                        worktrees: worktrees.clone(),
                    },
                    remove: RemoveRepository {
                        catalog: self.postgres.clone(),
                        worktrees: worktrees.clone(),
                    },
                    credentials: ReadRepositoryCredentials {
                        catalog: self.postgres.clone(),
                        credentials: credentials.clone(),
                    },
                    instance: self.published.clone(),
                }
                .router(self.prefix),
            )
    }

    pub(super) fn telemetry(
        &self,
        pipe_configs: Arc<PipeDocuments>,
        pipe_documents: YamlDataPipe,
        sample_csv: DataPipeCsv,
        routing_meter: RoutingMeter,
    ) -> Router {
        Router::new()
            .merge(
                RoutingTimingApi {
                    identity: self.identity(),
                    start: StartRoutingTiming(routing_meter.clone()),
                    read: ReadRoutingTiming(routing_meter.clone()),
                    remove: RemoveRoutingTiming(routing_meter),
                }
                .router(self.prefix),
            )
            .merge(
                DataPipeSamplesApi {
                    identity: self.identity(),
                    read: ReadDataPipeSamples {
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                    },
                    clear: ClearDataPipeSamples {
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                    },
                    instance: self.published.clone(),
                }
                .router(self.prefix),
            )
            .merge(
                DataPipeConfigApi {
                    identity: self.identity(),
                    options: ReadDataPipeOptions(pipe_configs.clone()),
                    preview: PreviewDataPipeConfig(pipe_configs.clone()),
                    save: SaveDataPipeConfig {
                        configs: pipe_configs,
                        notifier: self.notifier.clone(),
                    },
                    download: DownloadDataPipeConfig {
                        store: self.postgres.clone(),
                        documents: pipe_documents.clone(),
                    },
                }
                .router(self.prefix),
            )
            .merge(
                SampleArchivesApi {
                    identity: self.identity(),
                    export: ExportDataPipeSamples {
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents.clone(),
                        csv: sample_csv.clone(),
                    },
                    import: ImportDataPipeSamples {
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents,
                        csv: sample_csv,
                    },
                }
                .router(self.prefix),
            )
    }

    pub(super) fn devices(&self, dependencies: DeviceRoutes<'_>) -> Router {
        let DeviceRoutes {
            credentials,
            reserved_inputs,
            temporary,
            firmware_jobs,
            revisions,
            link_contracts,
            traffic,
        } = dependencies;
        let link_endpoints = ReadLinkEndpoints {
            store: self.postgres.clone(),
            reserved_inputs: reserved_inputs.clone(),
        };
        let environments = revisions.environments.clone();
        let selected = &environments.selected;
        let commands = revisions.commands.clone();
        Router::new()
            .merge(
                UnitIoApi {
                    identity: self.identity(),
                    list: ListUnitIos {
                        units: self.postgres.clone(),
                        reserved_inputs: reserved_inputs.clone(),
                    },
                    instance: self.published.clone(),
                    traffic: ReadUnitIoTraffic {
                        unit_io: ReadUnitIo(self.postgres.clone()),
                        history: traffic,
                    },
                }
                .router(self.prefix),
            )
            .merge(
                UnitIoWritesApi {
                    identity: self.identity(),
                    settings: ChangeUnitIoSettings {
                        store: self.postgres.clone(),
                        notifier: self.notifier.clone(),
                    },
                    compare: CheckLinkCompatibility {
                        endpoints: link_endpoints.clone(),
                        compare: link_contracts.clone(),
                    },
                    create_link: CreateLink {
                        endpoints: link_endpoints,
                        compare: link_contracts,
                        notifier: self.notifier.clone(),
                    },
                    remove_link: RemoveLink {
                        store: self.postgres.clone(),
                        notifier: self.notifier.clone(),
                    },
                    input: SendInputState {
                        inspect: InspectInputState {
                            store: self.postgres.clone(),
                            selected: selected.clone(),
                            reserved_inputs: reserved_inputs.clone(),
                        },
                        publisher: commands.publisher.clone(),
                        domain: self.domain.to_owned(),
                    },
                }
                .router(self.prefix),
            )
            .merge(
                FirmwareEnvironmentApi {
                    identity: self.identity(),
                    read: ReadUnitEnvironment(environments.clone()),
                    measure: MeasureUnitEnvironment(environments.clone()),
                    save: SaveUnitEnvironment(environments.clone()),
                    reset: ResetUnitEnvironment(self.postgres.clone()),
                }
                .router(self.prefix),
            )
            .merge(
                FirmwareDownloadsApi {
                    identity: self.identity(),
                    download: DownloadFirmware {
                        environments: environments.clone(),
                        archives: LocalFirmwareArchives {
                            directory: temporary.clone(),
                            sources: selected.worktrees.clone(),
                        },
                    },
                }
                .router(self.prefix),
            )
            .merge(
                FirmwareUpdatesApi {
                    identity: self.identity(),
                    change: ChangeFirmware(revisions.clone()),
                    preview: PreviewFirmwareChange(revisions),
                    command: commands,
                    fleet: ScheduleFirmwareFleet(firmware_jobs.clone()),
                }
                .router(self.prefix),
            )
            .merge(
                UnitLogDownloadsApi {
                    identity: self.identity(),
                    export: ExportUnitLogs {
                        units: self.postgres.clone(),
                        history: self.resources.clone(),
                        writer: LocalUnitLogWriter(temporary),
                    },
                }
                .router(self.prefix),
            )
            .merge(
                UnitManagementApi {
                    identity: self.identity(),
                    create: CreateUnit {
                        store: self.postgres.clone(),
                        images: PngIcons,
                        vault: credentials.clone(),
                        notifier: self.notifier.clone(),
                        selected: selected.clone(),
                    },
                    remove: RemoveUnit {
                        store: self.postgres.clone(),
                        history: self.resources.clone(),
                        notifier: self.notifier.clone(),
                    },
                    topics: ListUnitTopics {
                        store: self.postgres.clone(),
                        domain: self.domain.to_owned(),
                        selected: selected.clone(),
                    },
                }
                .router(self.prefix),
            )
            .merge(
                UnitsApi {
                    identity: self.identity(),
                    details: ReadUnit(self.postgres.clone()),
                    list: ListUnits {
                        units: self.postgres.clone(),
                        reserved_inputs,
                    },
                    read_state: ReadUnitState {
                        units: self.postgres.clone(),
                        cipher: environments.cipher.clone(),
                    },
                    set_state: SetUnitState {
                        units: self.postgres.clone(),
                        cipher: environments.cipher.clone(),
                    },
                    logs: ListUnitLogs {
                        units: self.postgres.clone(),
                        history: self.resources.clone(),
                    },
                    firmware: ReadFirmwareVersion {
                        catalog: self.postgres.clone(),
                        worktrees: selected.worktrees.clone(),
                    },
                    instance: self.published.clone(),
                }
                .router(self.prefix),
            )
    }
}
