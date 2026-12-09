use std::{path::PathBuf, sync::Arc};

use anyhow::Result;
use axum::Router;
use tokio_util::sync::CancellationToken;

use crate::entities::instances::http_limits::HttpLimits;
use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
    firmware_jobs::{FirmwareJobs, RevisionWorkflow},
    lifecycle::RestartRequest,
    repository_jobs::RepositoryJobs,
};
use crate::interface_adapters::inbound::http::{
    API_V1_PATH, PublicApi, PublishedView,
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
use crate::interface_adapters::inbound::mqtt::MqttPublisher;
use crate::interface_adapters::instance_settings::SettingsDocuments;
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    documents::{
        data_pipe_config::YamlDataPipe, images::PngIcons, sample_csv::DataPipeCsv,
        unit_logs::LocalUnitLogWriter, unit_manifest::UnitManifestRepository,
    },
    git::hosting::HostingApi,
    grafana::GrafanaApi,
    postgres::PostgresStore,
    processor_configuration::PostgresDefinitions,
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
            ReadFirmwareTag,
            artifacts::DownloadFirmware,
            revisions::{
                ChangeFirmware, PreviewFirmwareChange, ScheduleFirmwareFleet,
                SendLatestFirmwareUpdate,
            },
        },
        links::{
            CheckLinkCompatibility, CompareLinkContracts, CreateLink, ReadLinkEndpoints, RemoveLink,
        },
        manifest::{PreviewManifest, ReadManifestDocumentation},
        messages::{SendInputMessage, SendInputState},
        unit::{ReadUnit, ReadUnitState, SetUnitState},
        unit_io::{ChangeUnitIoSettings, ListUnitIos, ReadUnitIo, ReadUnitIoSchema},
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
        ListFirmwareAssets, ListRepositoryTags, ReadRepository, ReadRepositoryCredentials,
        RemoveRepository,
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

type TestCleanup =
    TestAccountCleanup<PostgresStore, ClickHouseStore, GrafanaApi<PostgresStore>, ProcessorReload>;
type PipeDocuments =
    PipeConfiguration<PostgresStore, PostgresStore, Arc<UnitManifestRepository>, YamlDataPipe>;
type InputMessages =
    SendInputMessage<PostgresStore, PostgresStore, Arc<UnitManifestRepository>, MqttPublisher>;
type LinkContracts = CompareLinkContracts<
    PostgresStore,
    PostgresStore,
    Arc<UnitManifestRepository>,
    PostgresDefinitions,
>;

pub(super) struct HttpRoutes<'a> {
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
    pub(super) platforms: HostingApi<PostgresStore>,
    pub(super) reserved_inputs: Arc<[String]>,
    pub(super) temporary: PathBuf,
    pub(super) firmware_jobs: &'a FirmwareJobs,
    pub(super) revisions: Arc<RevisionWorkflow>,
    pub(super) messages: Arc<InputMessages>,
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
        .router(API_V1_PATH)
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
            .router(API_V1_PATH),
        )
        .merge(
            ApiE2eCleanupApi {
                identity: self.identity(),
                remove_account: RemoveTestAccount(cleanup.clone()),
                clear: ClearApiE2eData::new(cleanup),
            }
            .router(API_V1_PATH),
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
            .router(API_V1_PATH),
        )
        .merge(MqttApi::router(
            AuthorizeMqttTopic {
                identity: self.identity(),
                topics: self.postgres.clone(),
                domain: self.domain.to_owned(),
            },
            API_V1_PATH,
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
            .router(API_V1_PATH),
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
                .router(API_V1_PATH),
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
                .router(API_V1_PATH),
            )
            .merge(
                UsersApi {
                    identity: self.identity(),
                    read: ReadUser(self.postgres.clone()),
                    list: ListUsers(self.postgres.clone()),
                    change_login: ChangeLogin(self.postgres.clone()),
                    instance: self.published.clone(),
                }
                .router(API_V1_PATH),
            )
            .merge(
                PermissionsApi {
                    identity: self.identity(),
                    grant: GrantResourcePermission(self.postgres.clone()),
                    list: ListResourcePermissions(self.postgres.clone()),
                    revoke: RevokeResourcePermission(self.postgres.clone()),
                    instance: self.published.clone(),
                }
                .router(API_V1_PATH),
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
                .router(API_V1_PATH),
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
                .router(API_V1_PATH),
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
                    cookie: GrafanaSessionCookie::new(API_V1_PATH, secure),
                }
                .router(API_V1_PATH),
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
                        maximum_days: HttpLimits::HISTORY_MAX_DAYS,
                        store: self.postgres.clone(),
                        grafana: grafana.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents.clone(),
                        tokens: self.tokens.clone(),
                    },
                    datasource: ReadDatasource {
                        maximum_days: HttpLimits::HISTORY_MAX_DAYS,
                        store: self.postgres.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents.clone(),
                    },
                }
                .router(API_V1_PATH),
            )
    }

    pub(super) fn repositories(
        &self,
        manifests: Arc<UnitManifestRepository>,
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
                .router(API_V1_PATH),
            )
            .merge(
                RepositoryWritesApi {
                    identity: self.identity(),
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
                .router(API_V1_PATH),
            )
            .merge(
                RepositoriesApi {
                    identity: self.identity(),
                    read: ReadRepository(self.postgres.clone()),
                    tags: ListRepositoryTags(self.postgres.clone()),
                    assets: ListFirmwareAssets(self.postgres.clone()),
                    remove: RemoveRepository(self.postgres.clone()),
                    credentials: ReadRepositoryCredentials {
                        catalog: self.postgres.clone(),
                        credentials: credentials.clone(),
                    },
                    instance: self.published.clone(),
                }
                .router(API_V1_PATH),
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
                .router(API_V1_PATH),
            )
            .merge(
                DataPipeSamplesApi {
                    identity: self.identity(),
                    read: ReadDataPipeSamples {
                        maximum_days: HttpLimits::HISTORY_MAX_DAYS,
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                    },
                    clear: ClearDataPipeSamples {
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                    },
                    instance: self.published.clone(),
                }
                .router(API_V1_PATH),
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
                .router(API_V1_PATH),
            )
            .merge(
                SampleArchivesApi {
                    identity: self.identity(),
                    export: ExportDataPipeSamples {
                        maximum_rows: HttpLimits::EXPORT_MAX_ROWS,
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents.clone(),
                        csv: sample_csv.clone(),
                    },
                    import: ImportDataPipeSamples {
                        maximum_rows: HttpLimits::EXPORT_MAX_ROWS,
                        units: self.postgres.clone(),
                        history: self.samples.clone(),
                        documents: pipe_documents,
                        csv: sample_csv,
                    },
                }
                .router(API_V1_PATH),
            )
    }

    pub(super) fn devices(&self, dependencies: DeviceRoutes<'_>) -> Router {
        let DeviceRoutes {
            credentials,
            platforms,
            reserved_inputs,
            temporary,
            firmware_jobs,
            revisions,
            messages,
            link_contracts,
            traffic,
        } = dependencies;
        let link_endpoints = ReadLinkEndpoints {
            store: self.postgres.clone(),
            reserved_inputs: reserved_inputs.clone(),
        };
        let environments = revisions.environments.clone();
        let selected = &environments.selected;
        let firmware_update = revisions.firmware_update.clone();
        Router::new()
            .merge(
                UnitIoApi {
                    identity: self.identity(),
                    list: ListUnitIos {
                        units: self.postgres.clone(),
                        reserved_inputs: reserved_inputs.clone(),
                    },
                    instance: self.published.clone(),
                    schema: ReadUnitIoSchema {
                        unit_io: ReadUnitIo(self.postgres.clone()),
                        tags: selected.tags.clone(),
                        documents: selected.documents.clone(),
                    },
                    traffic: ReadUnitIoTraffic {
                        unit_io: ReadUnitIo(self.postgres.clone()),
                        history: traffic,
                    },
                }
                .router(API_V1_PATH),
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
                    input: SendInputState(messages),
                    instance: self.published.clone(),
                }
                .router(API_V1_PATH),
            )
            .merge(
                FirmwareEnvironmentApi {
                    identity: self.identity(),
                    read: ReadUnitEnvironment(environments.clone()),
                    measure: MeasureUnitEnvironment(environments.clone()),
                    save: SaveUnitEnvironment(environments.clone()),
                    reset: ResetUnitEnvironment(self.postgres.clone()),
                }
                .router(API_V1_PATH),
            )
            .merge(
                FirmwareDownloadsApi {
                    identity: self.identity(),
                    download: DownloadFirmware {
                        catalog: self.postgres.clone(),
                        vault: credentials.clone(),
                        assets: platforms,
                    },
                }
                .router(API_V1_PATH),
            )
            .merge(
                FirmwareUpdatesApi {
                    identity: self.identity(),
                    change: ChangeFirmware(revisions.clone()),
                    preview: PreviewFirmwareChange(revisions.clone()),
                    update: firmware_update,
                    latest: SendLatestFirmwareUpdate(revisions),
                    fleet: ScheduleFirmwareFleet(firmware_jobs.clone()),
                }
                .router(API_V1_PATH),
            )
            .merge(
                UnitLogDownloadsApi {
                    identity: self.identity(),
                    export: ExportUnitLogs {
                        maximum_rows: HttpLimits::EXPORT_MAX_ROWS,
                        units: self.postgres.clone(),
                        history: self.resources.clone(),
                        writer: LocalUnitLogWriter(temporary),
                    },
                }
                .router(API_V1_PATH),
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
                .router(API_V1_PATH),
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
                    firmware: ReadFirmwareTag {
                        catalog: self.postgres.clone(),
                    },
                    instance: self.published.clone(),
                }
                .router(API_V1_PATH),
            )
    }
}
