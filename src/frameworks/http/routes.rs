use std::{path::PathBuf, sync::Arc};

use crate::interface_adapters::{
    inbound::http::account_migration::AccountMigrationApi,
    outbound::documents::account_archive::AccountDocuments,
};
use crate::use_cases::account_migration::{
    ExportAccount, FinishTransfer, ImportAccount, StartTransfer,
};
use anyhow::Result;
use axum::Router;
use tokio_util::sync::CancellationToken;

use crate::entities::instances::http_limits::HttpLimits;
use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
    firmware_jobs::{FirmwareJobs, RevisionWorkflow},
    lifecycle::RestartRequest,
    repository_jobs::RepositoryJobs,
    settings::MonitoringEnvironment,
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
    icons::IconsApi,
    instance_dashboard::InstanceDashboardApi,
    instance_operations::InstanceOperationsApi,
    instances::{InstanceOwnerApi, PublicInstanceResourcesApi},
    io_writes::UnitIoWritesApi,
    login::LoginApi,
    manifests::ManifestApi,
    mqtt::MqttApi,
    notifications::NotificationsApi,
    pipe_configuration::DataPipeConfigApi,
    public_dashboard::PublicDashboardApi,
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
    monitoring::{loki::Loki, prometheus::Prometheus},
    postgres::PostgresStore,
    processor_configuration::PostgresDefinitions,
    redis::{
        ProcessorReload, RedisChallenges, RedisTelegramLinks, notifications::RedisNotifications,
    },
    routing_meter::RoutingMeter,
    security::{jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, signatures::Mldsa87},
    telegram::TelegramMenuRefresh,
};
use crate::use_cases::{
    dashboards::{
        bindings::ReadDashboardBinding,
        datasource::ReadDashboardData,
        management::{
            CreateDashboard, ImportDashboard, ListDashboards, ReadDashboard, RemoveDashboard,
            UpdateDashboard,
        },
        unit::CreateUnitDashboard,
    },
    devices::{
        access::AuthorizeMqttTopic,
        environment::{
            MeasureUnitEnvironment, ReadUnitEnvironment, ReadUnitEnvironmentSchema,
            ResetUnitEnvironment, SaveUnitEnvironment,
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
        messages::{InspectInputState, SendInputMessage, SendInputState},
        unit::{ReadUnit, ReadUnitState, SetUnitState},
        unit_io::{ChangeUnitIoSettings, ListUnitIos, ReadUnitIo, ReadUnitIoSchema},
        unit_list::ListUnits,
        unit_logs::{ExportUnitLogs, ListUnitLogs},
        unit_management::{CreateUnit, ListUnitTopics, ReadUnitDocumentation, RemoveUnit},
    },
    federation::{
        ReadPeerAddresses, ReadPeers,
        management::{ChangePeerTrust, RegisterPeer, RemovePeer, SchedulePeerScan},
    },
    identity::{
        ResolveAgent,
        accounts::{ChangeProfile, ListUsers, ReadUser},
        icons::{ReadIcon, ReadIcons, UploadIcon},
        login::{AuthenticateUser, IssueLoginChallenge},
        registration::{ChangeAccountAccess, RegisterUser},
        telegram::OfferTelegramVerification,
    },
    instances::{
        manage::ChangeInstanceSettings,
        monitoring::{
            ReadInstanceResources, ReadInstanceSettings, ReadInstanceStorage, ReadInstanceTraffic,
            dashboard::{ReadDashboardLogs, ReadDashboardMonitoring},
        },
        public_dashboard::{ReadDashboardDevices, ReadDashboardVersions, ReadPublicDashboard},
        public_resources::ReadPublicInstanceResources,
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

type TestCleanup = TestAccountCleanup<PostgresStore, ClickHouseStore, ProcessorReload>;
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
    pub(super) publication_requested: &'a Arc<tokio::sync::Notify>,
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
    pub(super) migration_jobs: tokio_util::task::TaskTracker,
    pub(super) shutdown: CancellationToken,
    pub(super) firmware_jobs: &'a FirmwareJobs,
    pub(super) revisions: Arc<RevisionWorkflow>,
    pub(super) messages: Arc<InputMessages>,
    pub(super) link_contracts: Arc<LinkContracts>,
    pub(super) traffic: ClickHouseStore,
}

impl HttpRoutes<'_> {
    pub(super) fn public_dashboard(&self, local_address: String) -> Router {
        let router = PublicDashboardApi {
            dashboard: ReadPublicDashboard::new(self.postgres.clone(), local_address),
            versions: ReadDashboardVersions::new(self.postgres.clone()),
            devices: ReadDashboardDevices::new(self.postgres.clone()),
            published: self.published.clone(),
        }
        .router(API_V1_PATH)
        .merge(
            PublicInstanceResourcesApi(ReadPublicInstanceResources::new(self.resources.clone()))
                .router(API_V1_PATH),
        );
        crate::interface_adapters::inbound::http::authenticated(router, self.identity())
    }

    fn identity(&self) -> ResolveAgent<JwtTokens, PostgresStore> {
        ResolveAgent {
            accounts: self.postgres.clone(),
            tokens: self.tokens.clone(),
        }
    }

    pub(super) fn instance_dashboard(&self, environment: &MonitoringEnvironment) -> Router {
        InstanceDashboardApi {
            identity: self.identity(),
            monitoring: ReadDashboardMonitoring(Prometheus {
                base_url: environment.prometheus_url.clone(),
                runtime: self.postgres.clone(),
            }),
            logs: ReadDashboardLogs(Loki {
                base_url: environment.loki_url.clone(),
                runtime: self.postgres.clone(),
            }),
        }
        .router(API_V1_PATH)
    }

    pub(super) fn instances(
        &self,
        federation_jobs: crate::frameworks::federation_jobs::FederationJobs,
        cleanup: Arc<TestCleanup>,
        e2e_jobs: &ApiE2eJobs,
        restart: RestartRequest,
    ) -> Result<Router> {
        Ok(PublicApi {
            network: federation_jobs.node.clone(),
            identity: self.identity(),
            peers: ReadPeers(self.postgres.clone()),
            addresses: ReadPeerAddresses(self.postgres.clone()),
            published: self.published.clone(),
        }
        .router(API_V1_PATH)
        .merge(
            FederationApi {
                network: federation_jobs.node.clone(),
                identity: self.identity(),
                register: RegisterPeer(self.postgres.clone()),
                change: ChangePeerTrust(self.postgres.clone()),
                remove: RemovePeer(self.postgres.clone()),
                scan: SchedulePeerScan {
                    store: self.postgres.clone(),
                    scheduler: federation_jobs.clone(),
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
            self.tokens.mqtt_broker_secret(),
        ))
        .merge(
            InstanceOwnerApi {
                network: federation_jobs.node,
                publication_requested: self.publication_requested.clone(),
                identity: self.identity(),
                settings: ReadInstanceSettings(self.postgres.clone()),
                change: ChangeInstanceSettings {
                    store: self.postgres.clone(),
                    documents: SettingsDocuments::new()?,
                    notifier: self.notifier.clone(),
                },
                history: ReadInstanceResources(self.resources.clone()),
                storage: ReadInstanceStorage {
                    postgres: self.postgres.clone(),
                    clickhouse: self.resources.clone(),
                },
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
        menus: &TelegramMenuRefresh<PostgresStore>,
        telegram_links: RedisTelegramLinks,
        pending: RedisChallenges,
        redis_notifications: &RedisNotifications,
        shutdown: &CancellationToken,
    ) -> Router {
        Router::new()
            .merge(
                crate::interface_adapters::inbound::http::ethereum::WalletApi {
                    identity: self.identity(),
                    wallet: crate::use_cases::ethereum::EthereumWallet {
                        accounts: self.postgres.clone(),
                        proofs:
                            crate::interface_adapters::outbound::ethereum::WalletProofs::default(),
                        domain: self.domain.to_owned(),
                    },
                }
                .router(API_V1_PATH),
            )
            .merge(
                IconsApi {
                    read: ReadIcon(self.postgres.clone()),
                    batch: ReadIcons(self.postgres.clone()),
                    publication_requested: self.publication_requested.clone(),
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
                    change_profile: ChangeProfile(self.postgres.clone()),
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
        pipe_documents: &YamlDataPipe,
        inputs: InspectInputState<PostgresStore, PostgresStore, Arc<UnitManifestRepository>>,
    ) -> Router {
        DashboardsApi {
            identity: self.identity(),
            instance: self.published.clone(),
            create: CreateDashboard(self.postgres.clone()),
            import: ImportDashboard(inputs.clone()),
            create_from_unit: CreateUnitDashboard {
                store: self.postgres.clone(),
                selected: inputs.selected.clone(),
            },
            read: ReadDashboard(self.postgres.clone()),
            binding: ReadDashboardBinding(inputs.clone()),
            list: ListDashboards(self.postgres.clone()),
            delete: RemoveDashboard(self.postgres.clone()),
            update: UpdateDashboard {
                store: self.postgres.clone(),
                inputs,
            },
            datasource: ReadDashboardData {
                maximum_days: HttpLimits::HISTORY_MAX_DAYS,
                store: self.postgres.clone(),
                history: self.samples.clone(),
                documents: pipe_documents.clone(),
            },
        }
        .router(API_V1_PATH)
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
            migration_jobs,
            shutdown,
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
                        compare: link_contracts.clone(),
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
                AccountMigrationApi {
                    identity: self.identity(),
                    slots: Default::default(),
                    start: StartTransfer(self.postgres.clone()),
                    finish: FinishTransfer(self.postgres.clone()),
                    export: ExportAccount {
                        store: self.postgres.clone(),
                        archive: AccountDocuments,
                        cipher: environments.cipher.clone(),
                        vault: credentials.clone(),
                    },
                    import: ImportAccount {
                        store: self.postgres.clone(),
                        archive: AccountDocuments,
                        vault: credentials.clone(),
                        git: platforms.clone(),
                        manifests: selected.documents.clone(),
                        environments: environments.clone(),
                        images: PngIcons,
                        definitions: link_contracts.definitions.clone(),
                        notifier: self.notifier.clone(),
                    },
                    shutdown,
                    jobs: migration_jobs,
                }
                .router(API_V1_PATH),
            )
            .merge(
                FirmwareEnvironmentApi {
                    identity: self.identity(),
                    read: ReadUnitEnvironment(environments.clone()),
                    save_override: crate::use_cases::devices::environment::SaveEnvironmentOverride(
                        environments.clone(),
                    ),
                    clear_override:
                        crate::use_cases::devices::environment::ClearEnvironmentOverride(
                            self.postgres.clone(),
                        ),
                    measure: MeasureUnitEnvironment(environments.clone()),
                    save: SaveUnitEnvironment(environments.clone()),
                    reset: ResetUnitEnvironment(self.postgres.clone()),
                    schema: ReadUnitEnvironmentSchema {
                        store: self.postgres.clone(),
                        tags: selected.tags.clone(),
                        documents: selected.documents.clone(),
                    },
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
                    documentation: ReadUnitDocumentation {
                        unit: ReadUnit(self.postgres.clone()),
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
