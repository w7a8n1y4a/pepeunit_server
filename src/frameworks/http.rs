mod routes;

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use chrono::Utc;
use tokio::{net::TcpListener, sync::Notify};
use tokio_util::sync::CancellationToken;

use self::routes::{DeviceRoutes, HttpRoutes};
use crate::entities::federation::PeerAddress;

use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
    data_pipe::{DeviceLogHistory, LogHistoryWriter},
    federation_jobs::FederationJobs,
    firmware_jobs::FirmwareJobs,
    job_limits::JobLimits,
    lifecycle::{self, RestartRequest},
    monitoring_jobs::MonitoringJobs,
    notification_jobs::NotificationJobs,
    repository_jobs::RepositoryJobs,
    settings::{ApiE2eEnvironment, HttpEnvironment},
    telegram_jobs::TelegramBotJob,
};
use crate::interface_adapters::federation::Identity;
use crate::interface_adapters::inbound::{
    http::{
        API_V1_PATH, PublishedView, access_log,
        documentation::ApiDocumentation,
        metrics::HttpMetrics,
        public_cache, rate_limit,
        telegram_webhook::{TELEGRAM_WEBHOOK_PATH, TelegramWebhook},
    },
    mqtt::{BrokerSettings, metrics::MqttMetrics},
    presentation::startup::print_startup_banner,
    telegram::{
        cases::{BotCases, BotJobCases},
        catalog::BotCatalog,
        dispatch::{BotPresentation, DispatchBot},
        protocol::BotIdentity,
        units::UnitOperations,
    },
};
use crate::interface_adapters::outbound::{
    clickhouse::ClickHouseStore,
    documents::{
        data_pipe_config::YamlDataPipe, images::PngIcons, sample_csv::DataPipeCsv,
        unit_manifest::UnitManifestRepository,
    },
    git::hosting::HostingApi,
    http_budget::HttpBudget,
    outbound_network::OutboundNetwork,
    postgres::PostgresStore,
    processor_configuration::PostgresDefinitions,
    redis::{
        ProcessorReload, RedisChallenges, RedisTelegramLinks, notifications::RedisNotifications,
        telegram_state::RedisTelegramState,
    },
    routing_meter::RoutingMeter,
    security::{
        jwt::JwtTokens, repository_vault::EncryptedRepositoryVault, text_cipher::AesGcmTextCipher,
    },
    telegram::{TelegramApi, TelegramMenuRefresh},
};
use crate::use_cases::instances::monitoring::InstanceSettingsStore;
use crate::use_cases::{
    devices::{
        environment::{ReadUnitEnvironment, UnitEnvironments},
        firmware::{
            ReadFirmwareTag,
            revisions::{FirmwareRevisions, ScheduleFirmwareFleet},
            update::SendFirmwareUpdate,
        },
        links::CompareLinkContracts,
        messages::{InspectInputState, SendInputMessage},
        unit::ReadUnit,
        unit_io::ReadUnitIo,
        unit_management::{ListUnitTopics, ReadSelectedManifest},
    },
    federation::management::{SchedulePeerScan, normalize_peer_address},
    identity::telegram::{ReadTelegramUpdateSettings, TelegramRuntime},
    instances::{
        PublishInstance,
        monitoring::ReadInstanceMetrics,
        public_dashboard::{RecordDashboardDevices, RecordDashboardVersions},
    },
    operations::{
        api_e2e_cleanup::{ApiE2eNames, TestAccountCleanup},
        api_e2e_launch::ScheduleApiE2eTests,
        restart::RecordInstanceStarted,
    },
    repositories::mutation::{
        CreateGitRepository, ImportPublicRepository, RefreshRepository,
        ScheduleRepositoryFleetSync, ScheduleRepositorySync,
    },
    telemetry::pipe_documents::PipeConfiguration,
};

pub struct HttpServer {
    pub(crate) federation_identity: Arc<Identity>,
    pub(crate) link_workers: crate::frameworks::link_jobs::LinkWorkers,
    pub environment: HttpEnvironment,
    pub postgres: PostgresStore,
    pub clickhouse_dsn: String,
    pub redis_dsn: String,
    pub temporary: PathBuf,
    pub tokens: JwtTokens,
    pub routing_meter: RoutingMeter,
    pub mqtt_metrics: Arc<MqttMetrics>,
    pub(crate) log_writer: LogHistoryWriter,
    pub restart: RestartRequest,
    pub started: Arc<Notify>,
    pub listener: TcpListener,
}

impl HttpServer {
    const PUBLICATION_INTERVAL: Duration = Duration::from_secs(60);
    const SETTINGS_INTERVAL: Duration = Duration::from_secs(5);
    const DASHBOARD_HISTORY_MINUTE: u32 = 0;

    pub async fn serve(self, shutdown: CancellationToken) -> Result<()> {
        let address = self
            .listener
            .local_addr()
            .context("Read the HTTP listener address")?;
        let started_at = Instant::now();
        tracing::info!(%address, "Preparing HTTP routes and services");
        let http_limits = self
            .postgres
            .settings()
            .await?
            .context("Read HTTP limits from instance settings")?
            .http_limits()
            .clone();
        let publication_requested = Arc::new(Notify::new());
        let job_limits = JobLimits::new();
        let e2e_jobs = ApiE2eJobs::new(
            self.postgres.clone(),
            ApiE2eEnvironment::for_server(&self.environment)?,
            self.tokens.clone(),
            shutdown.clone(),
            publication_requested.clone(),
            job_limits.clone(),
        );
        let mqtt_endpoint = self.environment.mqtt_endpoint.clone();
        let swagger = self.environment.descriptor.swagger.clone();
        let domain = self.environment.domain;
        let frontend = format!("{}://{domain}", self.environment.firmware.http_type);
        let instance_address =
            normalize_peer_address(&format!("{frontend}{}", PeerAddress::CURRENT_PATH))?;
        let mut publisher = PublishInstance::new(
            self.postgres.clone(),
            self.environment.descriptor,
            instance_address.clone(),
        );
        let first = tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            first = publisher.execute() => first.context("Build the initial published instance")?,
        };
        let maximum = first
            .instance
            .settings
            .instance
            .pu_instance_max_pagination_size;
        let mqtt_keep_alive = first
            .instance
            .settings
            .instance
            .pu_mqtt_keepalive
            .try_into()
            .context("Invalid MQTT keepalive")?;
        let calibration_limits =
            crate::entities::operations::calibration::CalibrationLimits::from_settings(
                &first.instance.settings.instance,
            );
        let published = Arc::new(PublishedView::new(first, maximum)?);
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
        let definitions = PostgresDefinitions::new(self.postgres.clone())?;
        let outbound_http = HttpBudget::new();
        let platforms = HostingApi::new(
            self.postgres.clone(),
            outbound_http.clone(),
            OutboundNetwork::new(None),
        );

        let notifier = ProcessorReload::new(&self.redis_dsn)?;
        let refresh_repository = Arc::new(RefreshRepository {
            store: self.postgres.clone(),
            platforms: platforms.clone(),
            vault: credentials.clone(),
            manifests: manifests.clone(),
            notifier: notifier.clone(),
        });
        let repository_jobs = RepositoryJobs::new(
            refresh_repository.clone(),
            shutdown.clone(),
            job_limits.clone(),
        );
        let federation = crate::interface_adapters::federation::Federation::new(
            crate::interface_adapters::federation::Configuration {
                store: self.postgres.clone(),
                published: published.clone(),
                manifests: manifests.clone(),
                shutdown: shutdown.clone(),
                ntp: self.environment.federation_ntp,
                url: if self.environment.federation_local {
                    None
                } else {
                    Some(crate::use_cases::federation::protocol::public_address(
                        &frontend,
                    )?)
                },
            },
            self.federation_identity,
            ImportPublicRepository {
                creation: CreateGitRepository {
                    store: self.postgres.clone(),
                    platforms: platforms.clone(),
                    vault: credentials.clone(),
                    images: PngIcons,
                },
                refresh: refresh_repository,
            },
        )
        .await?;
        let federation_jobs = FederationJobs::new(
            federation.clone(),
            self.postgres.clone(),
            shutdown.clone(),
            job_limits.clone(),
        );
        let telegram = TelegramApi::new(self.postgres.clone());
        let menus = TelegramMenuRefresh::new(self.postgres.clone(), telegram.clone());
        let redis_notifications = RedisNotifications::new(&self.redis_dsn)?;
        let telegram_links = RedisTelegramLinks::new(&self.redis_dsn)?;
        let cleanup = Arc::new(TestAccountCleanup {
            store: self.postgres.clone(),
            history: resources.clone(),
            notifier: notifier.clone(),
            names: ApiE2eNames::new(instance_address.clone())?,
        });
        let (mqtt, mqtt_connection) = BrokerSettings {
            domain: &domain,
            host: &mqtt_endpoint.host,
            port: mqtt_endpoint.port,
            keep_alive: mqtt_keep_alive,
            token: &self.tokens.issue_backend(&domain)?,
        }
        .publisher()?;
        let selected = ReadSelectedManifest {
            tags: self.postgres.clone(),
            documents: manifests.clone(),
        };
        let link_contracts = Arc::new(CompareLinkContracts {
            store: self.postgres.clone(),
            selected: selected.clone(),
            definitions,
        });
        let link_service = Arc::new(crate::interface_adapters::federation_links::ActiveLinks {
            links: Arc::new(crate::use_cases::federation::links::Links {
                store: self.postgres.clone(),
                transport: federation.clone(),
                signatures: crate::interface_adapters::outbound::security::signatures::Mldsa87,
                schemas: link_contracts.clone(),
                notifier: notifier.clone(),
            }),
            publisher: mqtt.clone(),
            state: Default::default(),
        });
        federation.install_links(Arc::new(
            crate::interface_adapters::federation_links::IncomingLinks(Arc::downgrade(
                &link_service,
            )),
        ));
        let link_workers = self
            .link_workers
            .start(link_service.clone(), shutdown.clone());
        let federation_links =
            crate::interface_adapters::inbound::http::federation_links::FederatedLinksApi {
                identity: crate::use_cases::identity::ResolveAgent {
                    accounts: self.postgres.clone(),
                    tokens: self.tokens.clone(),
                },
                service: link_service,
                instance: published.clone(),
            }
            .router(API_V1_PATH);
        let environments = Arc::new(UnitEnvironments {
            store: self.postgres.clone(),
            selected: selected.clone(),
            instance: self.environment.firmware.clone(),
            cipher: encryption,
            credentials: self.tokens.clone(),
        });
        let messages = Arc::new(SendInputMessage {
            inspect: InspectInputState {
                store: self.postgres.clone(),
                selected: selected.clone(),
                reserved_inputs: reserved_inputs.clone(),
            },
            publisher: mqtt.clone(),
            logs: Arc::new(DeviceLogHistory {
                postgres: self.postgres.clone(),
                clickhouse: samples.clone(),
                writer: self.log_writer,
            }),
            domain: domain.clone(),
        });
        let firmware_update = Arc::new(SendFirmwareUpdate {
            store: self.postgres.clone(),
            selected: selected.clone(),
            publisher: mqtt,
            domain: domain.clone(),
            api_base_url: format!("{frontend}{API_V1_PATH}"),
        });
        let revisions = Arc::new(FirmwareRevisions {
            environments: environments.clone(),
            firmware_update: firmware_update.clone(),
            notifier: notifier.clone(),
        });
        let firmware_jobs = FirmwareJobs::new(revisions.clone(), shutdown.clone(), job_limits);
        let temporary = self.temporary;
        let pipe_documents = YamlDataPipe::new(temporary.clone())?;
        let pipe_configs = Arc::new(PipeConfiguration {
            store: self.postgres.clone(),
            read: ReadUnitIo(self.postgres.clone()),
            selected: selected.clone(),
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
                        version: ReadFirmwareTag {
                            catalog: self.postgres.clone(),
                        },
                        topics: ListUnitTopics {
                            store: self.postgres.clone(),
                            selected,
                            domain: domain.clone(),
                        },
                        messages: messages.clone(),
                        firmware_update,
                        environment: ReadUnitEnvironment(environments.clone()),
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
                update_settings: ReadTelegramUpdateSettings(self.postgres.clone()),
                dispatcher: dispatcher.clone(),
                settings: bot_settings.clone(),
                bot,
                secret: secret.clone(),
            }
            .router(API_V1_PATH);
            let job = TelegramBotJob {
                update_settings: ReadTelegramUpdateSettings(self.postgres.clone()),
                api: telegram.clone(),
                dispatcher,
                settings: bot_settings,
                bot,
                webhook: format!("{frontend}{API_V1_PATH}{TELEGRAM_WEBHOOK_PATH}"),
                secret,
            };
            (routes, Some(job))
        } else {
            (axum::Router::new(), None)
        };
        let routes = HttpRoutes {
            postgres: &self.postgres,
            tokens: &self.tokens,
            published: &published,
            publication_requested: &publication_requested,
            domain: &domain,
            resources: &resources,
            samples: &samples,
            notifier: &notifier,
        };
        let migration_jobs = tokio_util::task::TaskTracker::new();
        let calibration = super::calibration::CalibrationJobs {
            limits: calibration_limits,
            emqx: self.environment.emqx.management.clone(),
            routing_meter: self.routing_meter.clone(),
            active: Default::default(),
            store: self.postgres.clone(),
            tokens: self.tokens.clone(),
            tasks: migration_jobs.clone(),
            shutdown: shutdown.clone(),
            endpoint: mqtt_endpoint,
            domain: domain.clone(),
            proc_root: self.environment.monitoring.host_proc_root.clone(),
        };
        let router = routes
            .instances(federation_jobs.clone(), cleanup, &e2e_jobs, self.restart)?
            .merge(
                crate::interface_adapters::inbound::http::billing::BillingApi {
                    identity: crate::use_cases::identity::ResolveAgent {
                        accounts: self.postgres.clone(),
                        tokens: self.tokens.clone(),
                    },
                    published: published.clone(),
                    accounts: self.postgres.clone(),
                    history: resources.clone(),
                    calibration,
                }
                .router(crate::interface_adapters::inbound::http::API_V1_PATH),
            )
            .merge(federation_links)
            .merge(routes.public_dashboard(instance_address.clone()))
            .merge(ApiDocumentation::router()?)
            .merge(routes.instance_dashboard(&self.environment.monitoring))
            .merge(bot_routes)
            .merge(routes.accounts(
                &menus,
                telegram_links,
                pending,
                &redis_notifications,
                &shutdown,
            ))
            .merge(routes.dashboards(&pipe_documents, messages.inspect.clone()))
            .merge(routes.repositories(
                manifests,
                platforms.clone(),
                &credentials,
                &repository_jobs,
            ))
            .merge(routes.devices(DeviceRoutes {
                credentials: &credentials,
                platforms,
                reserved_inputs,
                temporary,
                migration_jobs: migration_jobs.clone(),
                shutdown: shutdown.clone(),
                firmware_jobs: &firmware_jobs,
                revisions,
                messages,
                link_contracts,
                traffic: ClickHouseStore::new(&self.clickhouse_dsn)?,
            }))
            .merge(routes.telemetry(pipe_configs, pipe_documents, sample_csv, self.routing_meter));
        let metrics = HttpMetrics::new(
            self.mqtt_metrics,
            Some((instance_address, published.clone())),
        );
        let router = rate_limit::layer(
            public_cache::layer(router.merge(metrics.router())),
            API_V1_PATH,
            self.environment.trusted_proxies,
            http_limits,
            self.tokens.clone(),
        );
        let router = metrics
            .observe_router(router.layer(axum::middleware::from_fn(
                crate::interface_adapters::inbound::http::localized_response,
            )))
            .merge(federation.grpc_router());
        RecordInstanceStarted(self.postgres.clone())
            .execute()
            .await?;
        let record_history = {
            let versions = RecordDashboardVersions(self.postgres.clone());
            let devices = RecordDashboardDevices(self.postgres.clone());
            let published = published.clone();
            move || {
                let snapshot = published.snapshot.load_full();
                let versions = versions.clone();
                let devices = devices.clone();
                async move {
                    let now = Utc::now();
                    let (versions, devices) =
                        tokio::join!(versions.execute(&snapshot, now), devices.execute(now),);
                    if let Err(error) = versions {
                        tracing::warn!(%error, "Cannot record federation version history");
                    }
                    if let Err(error) = devices {
                        tracing::warn!(%error, "Cannot record federation device history");
                    }
                }
            }
        };
        tokio::select! {
            () = shutdown.cancelled() => return Ok(()),
            () = record_history() => {}
        }
        let dashboard_history = tokio::spawn(lifecycle::hourly(
            Self::DASHBOARD_HISTORY_MINUTE,
            shutdown.clone(),
            record_history,
        ));
        publication_requested.notify_one();
        self.started.notify_one();
        federation_jobs.start_periodic();
        firmware_jobs.start_periodic();
        repository_jobs.start_periodic();
        let notification_jobs = NotificationJobs::start(
            self.postgres.clone(),
            redis_notifications,
            telegram,
            domain,
            shutdown.clone(),
        );
        let bot_task = bot_job.map(|job| job.spawn(shutdown.clone()));
        let ethereum_jobs = crate::frameworks::ethereum::EthereumJobs::start(
            self.postgres.clone(),
            shutdown.clone(),
        )?;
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
        let app =
            access_log::instrument(router).into_make_service_with_connect_info::<SocketAddr>();
        use axum::serve::ListenerExt;
        let listener = self.listener.tap_io(|stream| {
            if let Err(error) = stream.set_nodelay(true) {
                tracing::debug!(%error,"TCP_NODELAY unavailable");
            }
        });
        let result = axum::serve(listener, app)
            .with_graceful_shutdown(shutdown.clone().cancelled_owned())
            .await;
        shutdown.cancel();
        mqtt_shutdown.cancel();
        migration_jobs.close();
        migration_jobs.wait().await;
        tokio::join!(
            link_workers.join_all(),
            repository_jobs.drain(),
            firmware_jobs.drain(),
            menus.drain(),
            e2e_jobs.drain(),
            federation_jobs.drain(),
            notification_jobs.drain(),
            monitoring_jobs.drain(),
            ethereum_jobs.drain(),
        );
        mqtt_loop.await.context("Join HTTP MQTT publisher")??;
        refresh.await.context("Join the publication refresh task")?;
        dashboard_history
            .await
            .context("Join the public dashboard history task")?;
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
                    if let Err(error) = publisher.execute().await.and_then(|snapshot| published.replace(snapshot)) {
                        tracing::error!(%error, "Cannot refresh instance publication");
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
