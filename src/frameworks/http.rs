use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicI32, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use tokio::{net::TcpListener, sync::Notify};
use tokio_util::sync::CancellationToken;

use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
    federation_jobs::FederationJobs,
    firmware_jobs::FirmwareJobs,
    lifecycle::{self, RestartRequest},
    monitoring_jobs::MonitoringJobs,
    notification_jobs::NotificationJobs,
    repository_jobs::RepositoryJobs,
    settings::{ApiE2eEnvironment, HttpEnvironment},
    telegram_jobs::TelegramBotJob,
};
use crate::interface_adapters::inbound::http::{
    PublicApi, PublishedView, access_log,
    account_writes::AccountWritesApi,
    dashboards::DashboardsApi,
    documentation::ApiDocumentation,
    e2e_cleanup::ApiE2eCleanupApi,
    federation::FederationApi,
    firmware_downloads::{FirmwareDownloadsApi, UnitLogDownloadsApi},
    firmware_environment::FirmwareEnvironmentApi,
    firmware_updates::FirmwareUpdatesApi,
    grafana_auth::{GrafanaAuthApi, GrafanaSessionCookie},
    groups::UnitGroupsApi,
    icons::IconsApi,
    instance_operations::InstanceOperationsApi,
    instances::InstanceOwnerApi,
    io_writes::UnitIoWritesApi,
    login::LoginApi,
    manifests::ManifestApi,
    metrics,
    mqtt::MqttApi,
    notifications::NotificationsApi,
    permissions::PermissionsApi,
    pipe_configuration::DataPipeConfigApi,
    repositories::RepositoriesApi,
    repository_writes::RepositoryWritesApi,
    routing_timing::RoutingTimingApi,
    sample_archives::SampleArchivesApi,
    samples::DataPipeSamplesApi,
    telegram_webhook::{TELEGRAM_WEBHOOK_PATH, TelegramWebhook},
    unit_io::UnitIoApi,
    unit_management::UnitManagementApi,
    units::UnitsApi,
    users::UsersApi,
};
use crate::interface_adapters::inbound::mqtt::BrokerSettings;
use crate::interface_adapters::inbound::presentation::startup::print_startup_banner;
use crate::interface_adapters::inbound::telegram::{
    cases::{BotCases, BotJobCases},
    catalog::BotCatalog,
    dispatch::{BotPresentation, DispatchBot},
    protocol::BotIdentity,
    units::UnitOperations,
};
use crate::interface_adapters::instance_settings::SettingsDocuments;
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    documents::{
        data_pipe_config::YamlDataPipe, firmware_archives::LocalFirmwareArchives, images::PngIcons,
        sample_csv::DataPipeCsv, unit_logs::LocalUnitLogWriter,
        unit_manifest::UnitManifestRepository,
    },
    federation::PeerHttp,
    git::{GitWorktrees, hosting::HostingApi},
    grafana::GrafanaApi,
    postgres::PostgresStore,
    processor_configuration::CachedGitDefinitions,
    redis::{
        ProcessorReload, RedisChallenges, RedisTelegramLinks, grafana::RedisGrafanaAccess,
        notifications::RedisNotifications, telegram_state::RedisTelegramState,
    },
    security::{
        jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, signatures::Mldsa87,
        text_cipher::AesGcmTextCipher,
    },
    telegram::{TelegramApi, TelegramMenuRefresh},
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
            UnitEnvironments,
        },
        firmware::{
            ReadFirmwareVersion,
            artifacts::DownloadFirmware,
            commands::{ListUnitCommands, SendUnitCommand},
            revisions::{
                ChangeFirmware, FirmwareRevisions, PreviewFirmwareChange, ScheduleFirmwareFleet,
            },
        },
        groups::{
            AddGroupUnit, ChangeUnitGroup, CreateUnitGroup, ListGroupUnits, ListUnitGroups,
            ReadUnitGroup, RemoveGroupUnit, RemoveUnitGroup,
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
        unit_management::{CreateUnit, ListUnitTopics, ReadSelectedManifest, RemoveUnit},
    },
    federation::{
        ReadPeerAddresses, ReadPeers,
        collection::CollectPeer,
        management::{
            ChangePeerTrust, RegisterPeer, RemovePeer, SchedulePeerScan, normalize_peer_address,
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
        telegram::{OfferTelegramVerification, TelegramRuntime},
    },
    instances::{
        PublishInstance,
        manage::ChangeInstanceSettings,
        monitoring::{
            ReadInstanceMetrics, ReadInstanceResources, ReadInstanceSettings, ReadInstanceTraffic,
        },
    },
    notifications::{
        ChangeNotificationSettings, ListNotifications, MarkAllNotificationsRead,
        MarkNotificationRead, ReadNotification, ReadNotificationSettings, SubscribeNotifications,
    },
    operations::{
        CreateOperation,
        api_e2e_cleanup::{ApiE2eNames, ClearApiE2eData, RemoveTestAccount, TestAccountCleanup},
        api_e2e_launch::ScheduleApiE2eTests,
        restart::{RecordInstanceStarted, RequestInstanceRestart},
    },
    repositories::{
        DescribeRepository, ListFirmwarePlatforms, ListRepositories, ListRepositoryCommits,
        ReadRepositoryCredentials, RemoveRepository,
        mutation::{
            CreateGitRepository, ImportPublicRepository, RefreshRepository, RegisterGitRepository,
            SaveRepositoryCredentials, ScheduleRepositoryFleetSync, ScheduleRepositorySync,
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

pub struct HttpServer {
    pub environment: HttpEnvironment,
    pub postgres: PostgresStore,
    pub clickhouse_dsn: String,
    pub redis_dsn: String,
    pub temporary: PathBuf,
    pub tokens: JwtTokens,
    pub routing_meter: crate::interface_adapters::outbound::routing_meter::RoutingMeter,
    pub restart: RestartRequest,
    pub started: Arc<Notify>,
    pub listener: TcpListener,
}

impl HttpServer {
    const PUBLICATION_INTERVAL: Duration = Duration::from_secs(60);
    const SETTINGS_INTERVAL: Duration = Duration::from_secs(5);

    pub async fn serve(self, shutdown: CancellationToken) -> Result<()> {
        let address = self
            .listener
            .local_addr()
            .context("Read the HTTP listener address")?;
        let started_at = Instant::now();
        tracing::info!(%address, "Preparing HTTP routes and services");
        let publication_requested = Arc::new(Notify::new());
        let e2e_jobs = ApiE2eJobs::new(
            self.postgres.clone(),
            ApiE2eEnvironment::for_server(&self.environment)?,
            self.tokens.clone(),
            shutdown.clone(),
            publication_requested.clone(),
        );
        let mqtt_endpoint = self.environment.mqtt_endpoint.clone();
        let swagger = self.environment.descriptor.swagger.clone();
        let grafana_url = self.environment.descriptor.grafana.clone();
        let mut publisher =
            PublishInstance::new(self.postgres.clone(), self.environment.descriptor);
        let first = tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            first = publisher.execute() => first.context("Build the initial published instance")?,
        };
        let maximum = first
            .instance
            .settings
            .instance
            .pu_instance_max_pagination_size;
        let metrics_enabled = first.instance.feature_flags.pu_ff_prometheus_enable;
        let grafana_enabled = first
            .instance
            .feature_flags
            .pu_ff_grafana_integration_enable;
        let mqtt_keep_alive = first
            .instance
            .settings
            .instance
            .pu_mqtt_keepalive
            .try_into()
            .context("Invalid MQTT keepalive")?;
        let published = Arc::new(PublishedView {
            snapshot: Arc::new(ArcSwap::from_pointee(first)),
            page_limit: AtomicI32::new(maximum),
        });
        let identity = ResolveAgent {
            accounts: self.postgres.clone(),
            tokens: self.tokens.clone(),
        };
        let app_prefix = self.environment.firmware.app_prefix.clone();
        let pending = RedisChallenges::new(&self.redis_dsn)?;
        let resources = ClickHouseStore::new(&self.clickhouse_dsn)?;
        let samples = ClickHouseStore::new(&self.clickhouse_dsn)?;
        let manifests = Arc::new(UnitManifestRepository::new()?);
        let reserved_inputs: Arc<[String]> =
            manifests.reserved_inputs().map(str::to_owned).collect();
        let encryption = self
            .environment
            .encryption_key
            .as_deref()
            .map(AesGcmTextCipher::new)
            .transpose()?;
        let credentials = EncryptedRepositoryVault::new(encryption.clone());
        let definitions = CachedGitDefinitions::new(self.environment.repo_cache.clone())?;
        let worktrees = GitWorktrees::new(
            self.environment.repo_cache,
            self.postgres.clone(),
            credentials.clone(),
        );
        let platforms = HostingApi::new(self.postgres.clone());
        let refresh_repository = Arc::new(RefreshRepository {
            store: self.postgres.clone(),
            platforms: platforms.clone(),
            worktree: worktrees.clone(),
            vault: credentials.clone(),
            manifests: manifests.clone(),
        });
        let repository_jobs = RepositoryJobs::new(refresh_repository.clone(), shutdown.clone());
        repository_jobs
            .hydrate()
            .await
            .context("Synchronize missing repository worktrees")?;
        if shutdown.is_cancelled() {
            return Ok(());
        }
        let domain = self.environment.domain;
        let frontend = format!("{}://{domain}", self.environment.firmware.http_type);
        let instance_address = format!("{frontend}{}/instances/current", self.environment.prefix);
        let federation_jobs = FederationJobs::new(
            CollectPeer {
                store: self.postgres.clone(),
                client: PeerHttp::new(self.postgres.clone(), published.snapshot.clone()),
                discovery: ImportPublicRepository {
                    creation: CreateGitRepository {
                        store: self.postgres.clone(),
                        platforms: platforms.clone(),
                        vault: credentials.clone(),
                        images: PngIcons,
                    },
                    refresh: refresh_repository,
                },
                local_address: normalize_peer_address(&instance_address)?,
            },
            publication_requested.clone(),
            shutdown.clone(),
        );
        let notifier = ProcessorReload::new(&self.redis_dsn)?;
        let has_grafana_credentials = !self.environment.grafana.admin.is_empty()
            && !self.environment.grafana.password.is_empty();
        let grafana_access = RedisGrafanaAccess::new(&self.redis_dsn)?;
        let secure = self.environment.firmware.http_type == "https";
        let grafana_redirect = format!(
            "{}://{}{}",
            self.environment.firmware.http_type,
            domain,
            GrafanaSessionCookie::CALLBACK
        );
        let grafana = GrafanaApi::new(self.environment.grafana, self.postgres.clone());
        let telegram = TelegramApi::new(self.postgres.clone());
        let menus = TelegramMenuRefresh::new(self.postgres.clone(), telegram.clone());
        let redis_notifications = RedisNotifications::new(&self.redis_dsn)?;
        let telegram_links = RedisTelegramLinks::new(&self.redis_dsn)?;
        let legacy_hash =
            openssl::hash::hash(openssl::hash::MessageDigest::md5(), domain.as_bytes())
                .context("Build legacy API E2E account name prefix")?
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>();
        let cleanup = Arc::new(TestAccountCleanup {
            store: self.postgres.clone(),
            history: resources.clone(),
            worktrees: worktrees.clone(),
            grafana: grafana.clone(),
            notifier: notifier.clone(),
            names: ApiE2eNames::new(
                &legacy_hash[..ApiE2eNames::LEGACY_HASH_LENGTH],
                instance_address,
            )?,
        });
        let (mqtt, mqtt_connection) = BrokerSettings {
            domain: &domain,
            host: &mqtt_endpoint.host,
            port: mqtt_endpoint.port,
            keep_alive: mqtt_keep_alive,
            token: &self.tokens.issue_backend(&domain)?,
        }
        .publisher()?;
        let link_endpoints = ReadLinkEndpoints {
            store: self.postgres.clone(),
            reserved_inputs: reserved_inputs.clone(),
        };
        let link_contracts = Arc::new(CompareLinkContracts {
            store: self.postgres.clone(),
            selected: ReadSelectedManifest {
                worktrees: worktrees.clone(),
                documents: manifests.clone(),
            },
            definitions,
        });
        let environments = Arc::new(UnitEnvironments {
            store: self.postgres.clone(),
            selected: ReadSelectedManifest {
                worktrees: worktrees.clone(),
                documents: manifests.clone(),
            },
            instance: self.environment.firmware.clone(),
            cipher: encryption.clone(),
            credentials: self.tokens.clone(),
        });
        let commands = Arc::new(SendUnitCommand {
            store: self.postgres.clone(),
            selected: ReadSelectedManifest {
                worktrees: worktrees.clone(),
                documents: manifests.clone(),
            },
            logs: resources.clone(),
            publisher: mqtt.clone(),
            domain: domain.clone(),
        });
        let revisions = Arc::new(FirmwareRevisions {
            environments: environments.clone(),
            commands: commands.clone(),
            notifier: notifier.clone(),
        });
        let firmware_jobs = FirmwareJobs::new(revisions.clone(), shutdown.clone());
        let temporary = self.temporary;
        let pipe_documents = YamlDataPipe::new(temporary.clone())?;
        let pipe_configs = Arc::new(PipeConfiguration {
            store: self.postgres.clone(),
            read: ReadUnitIo(self.postgres.clone()),
            selected: ReadSelectedManifest {
                worktrees: worktrees.clone(),
                documents: manifests.clone(),
            },
            documents: pipe_documents.clone(),
        });
        let sample_csv = DataPipeCsv {
            directory: temporary.clone(),
            minimum_window: crate::entities::instances::PublicSettings::TIME_WINDOW_SIZES[0],
        };
        let bot_settings = self.postgres.telegram_settings().await?;
        let bot_identity = bot_settings
            .enabled
            .then(|| BotIdentity::from_token(&bot_settings.token))
            .flatten();
        let (bot_routes, bot_job) = if let Some(bot) = bot_identity {
            let presentation = Arc::new(BotPresentation {
                version: env!("CARGO_PKG_VERSION"),
                frontend: frontend.clone(),
                swagger,
                grafana: grafana_url,
            });
            let dispatcher = Arc::new(DispatchBot::new(
                self.postgres.clone(),
                telegram.clone(),
                RedisTelegramState::new(&self.redis_dsn)?,
                telegram_links.clone(),
                BotCases {
                    catalog: BotCatalog {
                        store: self.postgres.clone(),
                        vault: credentials.clone(),
                        history: resources.clone(),
                        reserved_inputs: reserved_inputs.clone(),
                        presentation: presentation.clone(),
                    },
                    metrics: ReadInstanceMetrics::new(self.postgres.clone()),
                    unit: UnitOperations {
                        read: ReadUnit(self.postgres.clone()),
                        version: ReadFirmwareVersion {
                            catalog: self.postgres.clone(),
                            worktrees: worktrees.clone(),
                        },
                        list_commands: ListUnitCommands(self.postgres.clone()),
                        commands: commands.clone(),
                        environment: ReadUnitEnvironment(environments.clone()),
                        firmware: DownloadFirmware {
                            environments: environments.clone(),
                            archives: LocalFirmwareArchives {
                                directory: temporary.clone(),
                                sources: worktrees.clone(),
                            },
                        },
                        presentation: presentation.clone(),
                    },
                    jobs: BotJobCases {
                        update_repository: ScheduleRepositorySync {
                            store: self.postgres.clone(),
                            vault: credentials.clone(),
                            dispatcher: repository_jobs.clone(),
                        },
                        update_repositories: ScheduleRepositoryFleetSync(repository_jobs.clone()),
                        update_firmware: ScheduleFirmwareFleet(firmware_jobs.clone()),
                        scan: SchedulePeerScan {
                            store: self.postgres.clone(),
                            scheduler: federation_jobs.clone(),
                        },
                        test: ScheduleApiE2eTests(e2e_jobs.clone()),
                    },
                },
                presentation,
            ));
            let secret = self.tokens.telegram_webhook_secret(&bot_settings.token);
            let routes = TelegramWebhook {
                runtime: self.postgres.clone(),
                dispatcher: dispatcher.clone(),
                settings: bot_settings.clone(),
                bot,
                secret: secret.clone(),
            }
            .router(&self.environment.prefix);
            let job = TelegramBotJob {
                runtime: self.postgres.clone(),
                api: telegram.clone(),
                dispatcher,
                settings: bot_settings,
                bot,
                webhook: format!(
                    "{}://{domain}{}{TELEGRAM_WEBHOOK_PATH}",
                    self.environment.firmware.http_type, self.environment.prefix
                ),
                secret,
            };
            (routes, Some(job))
        } else {
            (axum::Router::new(), None)
        };
        let router = PublicApi {
            identity: identity.clone(),
            peers: ReadPeers(self.postgres.clone()),
            addresses: ReadPeerAddresses(self.postgres.clone()),
            published: published.clone(),
        }
        .router(&self.environment.prefix)
        .merge(ApiDocumentation::router(
            &self.environment.prefix,
            &app_prefix,
            bot_identity.is_some(),
        )?)
        .merge(bot_routes)
        .merge(
            ManifestApi {
                identity: identity.clone(),
                preview: PreviewManifest(manifests.clone()),
                readme: ReadManifestDocumentation(manifests.clone()),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            FederationApi {
                identity: identity.clone(),
                register: RegisterPeer(self.postgres.clone()),
                change: ChangePeerTrust(self.postgres.clone()),
                remove: RemovePeer(self.postgres.clone()),
                scan: SchedulePeerScan {
                    store: self.postgres.clone(),
                    scheduler: federation_jobs.clone(),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            IconsApi {
                read: ReadIcon(self.postgres.clone()),
                upload: UploadIcon {
                    identity: identity.clone(),
                    images: PngIcons,
                    icons: self.postgres.clone(),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            GrafanaAuthApi {
                identity: identity.clone(),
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
                cookie: GrafanaSessionCookie::new(&self.environment.prefix, secure),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            DashboardsApi {
                identity: identity.clone(),
                instance: published.clone(),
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
                    history: samples.clone(),
                    documents: pipe_documents.clone(),
                    tokens: self.tokens.clone(),
                },
                datasource: ReadDatasource {
                    store: self.postgres.clone(),
                    history: samples.clone(),
                    documents: pipe_documents.clone(),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            AccountWritesApi {
                identity: identity.clone(),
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
            .router(&self.environment.prefix),
        )
        .merge(
            ApiE2eCleanupApi {
                identity: identity.clone(),
                remove_account: RemoveTestAccount(cleanup.clone()),
                clear: ClearApiE2eData(cleanup),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            RoutingTimingApi {
                identity: identity.clone(),
                start: StartRoutingTiming(self.routing_meter.clone()),
                read: ReadRoutingTiming(self.routing_meter.clone()),
                remove: RemoveRoutingTiming(self.routing_meter),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            InstanceOperationsApi {
                identity: identity.clone(),
                e2e: ScheduleApiE2eTests(e2e_jobs.clone()),
                restart: RequestInstanceRestart {
                    operations: CreateOperation(self.postgres.clone()),
                    restart: self.restart,
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(MqttApi::router(
            AuthorizeMqttTopic {
                identity: identity.clone(),
                topics: self.postgres.clone(),
                domain: domain.clone(),
            },
            &self.environment.prefix,
        ))
        .merge(
            UnitIoApi {
                identity: identity.clone(),
                list: ListUnitIos {
                    units: self.postgres.clone(),
                    reserved_inputs: reserved_inputs.clone(),
                },
                instance: published.clone(),
                traffic: ReadUnitIoTraffic {
                    unit_io: ReadUnitIo(self.postgres.clone()),
                    history: ClickHouseStore::new(&self.clickhouse_dsn)?,
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            UnitIoWritesApi {
                identity: identity.clone(),
                settings: ChangeUnitIoSettings {
                    store: self.postgres.clone(),
                    notifier: notifier.clone(),
                },
                compare: CheckLinkCompatibility {
                    endpoints: link_endpoints.clone(),
                    compare: link_contracts.clone(),
                },
                create_link: CreateLink {
                    endpoints: link_endpoints,
                    compare: link_contracts,
                    notifier: notifier.clone(),
                },
                remove_link: RemoveLink {
                    store: self.postgres.clone(),
                    notifier: notifier.clone(),
                },
                input: SendInputState {
                    inspect: InspectInputState {
                        store: self.postgres.clone(),
                        selected: ReadSelectedManifest {
                            worktrees: worktrees.clone(),
                            documents: manifests.clone(),
                        },
                        reserved_inputs: reserved_inputs.clone(),
                    },
                    publisher: mqtt,
                    domain: domain.clone(),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            DataPipeSamplesApi {
                identity: identity.clone(),
                read: ReadDataPipeSamples {
                    units: self.postgres.clone(),
                    history: samples.clone(),
                },
                clear: ClearDataPipeSamples {
                    units: self.postgres.clone(),
                    history: samples.clone(),
                },
                instance: published.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            DataPipeConfigApi {
                identity: identity.clone(),
                options: ReadDataPipeOptions(pipe_configs.clone()),
                preview: PreviewDataPipeConfig(pipe_configs.clone()),
                save: SaveDataPipeConfig {
                    configs: pipe_configs,
                    notifier: notifier.clone(),
                },
                download: DownloadDataPipeConfig {
                    store: self.postgres.clone(),
                    documents: pipe_documents.clone(),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            SampleArchivesApi {
                identity: identity.clone(),
                export: ExportDataPipeSamples {
                    units: self.postgres.clone(),
                    history: samples.clone(),
                    documents: pipe_documents.clone(),
                    csv: sample_csv.clone(),
                },
                import: ImportDataPipeSamples {
                    units: self.postgres.clone(),
                    history: samples,
                    documents: pipe_documents,
                    csv: sample_csv,
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            FirmwareEnvironmentApi {
                identity: identity.clone(),
                read: ReadUnitEnvironment(environments.clone()),
                measure: MeasureUnitEnvironment(environments.clone()),
                save: SaveUnitEnvironment(environments.clone()),
                reset: ResetUnitEnvironment(self.postgres.clone()),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            FirmwareDownloadsApi {
                identity: identity.clone(),
                download: DownloadFirmware {
                    environments,
                    archives: LocalFirmwareArchives {
                        directory: temporary.clone(),
                        sources: worktrees.clone(),
                    },
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            FirmwareUpdatesApi {
                identity: identity.clone(),
                change: ChangeFirmware(revisions.clone()),
                preview: PreviewFirmwareChange(revisions),
                command: commands,
                fleet: ScheduleFirmwareFleet(firmware_jobs.clone()),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            UnitLogDownloadsApi {
                identity: identity.clone(),
                export: ExportUnitLogs {
                    units: self.postgres.clone(),
                    history: resources.clone(),
                    writer: LocalUnitLogWriter(temporary),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            UnitManagementApi {
                identity: identity.clone(),
                create: CreateUnit {
                    store: self.postgres.clone(),
                    images: PngIcons,
                    vault: credentials.clone(),
                    notifier: notifier.clone(),
                    selected: ReadSelectedManifest {
                        worktrees: worktrees.clone(),
                        documents: manifests.clone(),
                    },
                },
                remove: RemoveUnit {
                    store: self.postgres.clone(),
                    history: resources.clone(),
                    notifier,
                },
                topics: ListUnitTopics {
                    store: self.postgres.clone(),
                    domain: domain.clone(),
                    selected: ReadSelectedManifest {
                        worktrees: worktrees.clone(),
                        documents: manifests,
                    },
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            UnitsApi {
                identity: identity.clone(),
                details: ReadUnit(self.postgres.clone()),
                list: ListUnits {
                    units: self.postgres.clone(),
                    reserved_inputs,
                },
                read_state: ReadUnitState {
                    units: self.postgres.clone(),
                    cipher: encryption.clone(),
                },
                set_state: SetUnitState {
                    units: self.postgres.clone(),
                    cipher: encryption,
                },
                logs: ListUnitLogs {
                    units: self.postgres.clone(),
                    history: resources.clone(),
                },
                firmware: ReadFirmwareVersion {
                    catalog: self.postgres.clone(),
                    worktrees: worktrees.clone(),
                },
                instance: published.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            UnitGroupsApi {
                identity: identity.clone(),
                create: CreateUnitGroup {
                    groups: self.postgres.clone(),
                    images: PngIcons,
                },
                list: ListUnitGroups(self.postgres.clone()),
                read: ReadUnitGroup(self.postgres.clone()),
                change: ChangeUnitGroup(self.postgres.clone()),
                remove: RemoveUnitGroup(self.postgres.clone()),
                members: ListGroupUnits(self.postgres.clone()),
                add_member: AddGroupUnit(self.postgres.clone()),
                remove_member: RemoveGroupUnit(self.postgres.clone()),
                instance: published.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            UsersApi {
                identity: identity.clone(),
                read: ReadUser(self.postgres.clone()),
                list: ListUsers(self.postgres.clone()),
                change_login: ChangeLogin(self.postgres.clone()),
                instance: published.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            PermissionsApi {
                identity: identity.clone(),
                grant: GrantResourcePermission(self.postgres.clone()),
                list: ListResourcePermissions(self.postgres.clone()),
                revoke: RevokeResourcePermission(self.postgres.clone()),
                instance: published.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            NotificationsApi {
                identity: identity.clone(),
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
                instance: published.clone(),
                shutdown: shutdown.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            RepositoryWritesApi {
                identity: identity.clone(),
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
            .router(&self.environment.prefix),
        )
        .merge(
            RepositoriesApi {
                identity: identity.clone(),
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
                    worktrees,
                },
                credentials: ReadRepositoryCredentials {
                    catalog: self.postgres.clone(),
                    credentials,
                },
                instance: published.clone(),
            }
            .router(&self.environment.prefix),
        )
        .merge(
            InstanceOwnerApi {
                identity: identity.clone(),
                settings: ReadInstanceSettings(self.postgres.clone()),
                change: ChangeInstanceSettings {
                    store: self.postgres.clone(),
                    documents: SettingsDocuments::new()?,
                    has_grafana_credentials,
                },
                history: ReadInstanceResources(resources.clone()),
                traffic: ReadInstanceTraffic {
                    settings: self.postgres.clone(),
                    resources: resources.clone(),
                },
            }
            .router(&self.environment.prefix),
        )
        .merge(
            LoginApi {
                identity,
                challenge: IssueLoginChallenge {
                    accounts: self.postgres.clone(),
                    tokens: self.tokens.clone(),
                    pending: pending.clone(),
                    domain: domain.clone(),
                },
                authenticate: AuthenticateUser {
                    accounts: self.postgres.clone(),
                    tokens: self.tokens,
                    pending,
                    signature: Mldsa87,
                    domain,
                },
            }
            .router(&self.environment.prefix),
        );
        let router = if metrics_enabled {
            metrics::instrument(router, &app_prefix)
        } else {
            router
        };
        RecordInstanceStarted(self.postgres.clone())
            .execute()
            .await?;
        publication_requested.notify_one();
        self.started.notify_one();
        federation_jobs.start_periodic();
        firmware_jobs.start_periodic();
        repository_jobs.start_periodic();
        let grafana_shutdown = shutdown.clone();
        let grafana_task = tokio::spawn(async move {
            if grafana_enabled {
                tokio::select! {
                    () = grafana_shutdown.cancelled() => {}
                    result = grafana.configure_admin_dashboards() => {
                        if let Err(error) = result {
                            tracing::warn!(%error, "Grafana startup configuration failed");
                        }
                    }
                }
            }
        });
        let notification_jobs = NotificationJobs::start(
            self.postgres.clone(),
            redis_notifications,
            telegram,
            shutdown.clone(),
        );
        let bot_task = bot_job.map(|job| job.spawn(shutdown.clone()));
        let monitoring_jobs = MonitoringJobs::start(
            self.environment.monitoring,
            self.postgres.clone(),
            resources.clone(),
            shutdown.clone(),
        );
        let mqtt_shutdown = CancellationToken::new();
        let _mqtt_guard = mqtt_shutdown.clone().drop_guard();
        let mqtt_loop = tokio::spawn(mqtt_connection.run(mqtt_shutdown.clone()));
        tracing::info!(%address, elapsed_ms = started_at.elapsed().as_millis() as u64, "HTTP server listening");
        if let Err(error) = print_startup_banner(&frontend, &published.snapshot.load().instance) {
            tracing::warn!(%error, "Cannot write the startup banner");
        }
        let refresh = tokio::spawn(Self::refresh(
            publisher,
            self.postgres,
            published,
            publication_requested,
            shutdown.clone(),
        ));
        let result = axum::serve(self.listener, access_log::instrument(router, &app_prefix))
            .with_graceful_shutdown(shutdown.clone().cancelled_owned())
            .await;
        shutdown.cancel();
        mqtt_shutdown.cancel();
        tokio::join!(
            repository_jobs.drain(),
            firmware_jobs.drain(),
            menus.drain(),
            e2e_jobs.drain(),
            federation_jobs.drain(),
            notification_jobs.drain(),
            monitoring_jobs.drain(),
        );
        mqtt_loop.await.context("Join HTTP MQTT publisher")??;
        refresh.await.context("Join the publication refresh task")?;
        grafana_task
            .await
            .context("Join the Grafana startup task")?;
        if let Some(task) = bot_task {
            task.await.context("Join the Telegram bot task")?;
        }
        result.context("Serve HTTP")
    }

    async fn refresh(
        mut publisher: PublishInstance<PostgresStore>,
        postgres: PostgresStore,
        published: Arc<PublishedView>,
        publication_requested: Arc<Notify>,
        shutdown: CancellationToken,
    ) {
        let mut publications = lifecycle::interval(Self::PUBLICATION_INTERVAL);
        let mut limits = lifecycle::interval(Self::SETTINGS_INTERVAL);
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                _ = async {
                    tokio::select! {
                        _ = publications.tick() => {}
                        _ = publication_requested.notified() => {}
                    }
                } => {
                    match publisher.execute().await {
                        Ok(snapshot) => published.snapshot.store(Arc::new(snapshot)),
                        Err(error) => tracing::error!(%error, "Cannot refresh instance publication"),
                    }
                }
                _ = limits.tick() => {
                    match postgres.public_pagination_limit().await {
                        Ok(limit) => published.page_limit.store(limit, Ordering::Relaxed),
                        Err(error) => tracing::warn!(%error, "Cannot refresh the public pagination limit"),
                    }
                }
            }
        }
    }
}
