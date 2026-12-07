mod routes;

use std::{
    net::SocketAddr,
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

use self::routes::{DeviceRoutes, HttpRoutes};
use crate::entities::instances::http_limits::HttpLimits;
use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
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
use crate::interface_adapters::inbound::{
    http::{
        PublishedView, access_log,
        documentation::ApiDocumentation,
        grafana_auth::GrafanaSessionCookie,
        metrics, rate_limit,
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
    federation::PeerHttp,
    git::hosting::HostingApi,
    grafana::GrafanaApi,
    http_budget::HttpBudget,
    postgres::PostgresStore,
    processor_configuration::PostgresDefinitions,
    redis::{
        ProcessorReload, RedisChallenges, RedisTelegramLinks, grafana::RedisGrafanaAccess,
        notifications::RedisNotifications, telegram_state::RedisTelegramState,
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
    federation::{
        collection::CollectPeer,
        management::{SchedulePeerScan, normalize_peer_address},
    },
    identity::telegram::{ReadTelegramUpdateSettings, TelegramRuntime},
    instances::{PublishInstance, monitoring::ReadInstanceMetrics},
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
    pub environment: HttpEnvironment,
    pub postgres: PostgresStore,
    pub clickhouse_dsn: String,
    pub redis_dsn: String,
    pub temporary: PathBuf,
    pub tokens: JwtTokens,
    pub routing_meter: RoutingMeter,
    pub mqtt_metrics: Option<Arc<MqttMetrics>>,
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
            ApiE2eEnvironment::for_server(&self.environment, address.port())?,
            self.tokens.clone(),
            shutdown.clone(),
            publication_requested.clone(),
            job_limits.clone(),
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
        let definitions = PostgresDefinitions::new(self.postgres.clone())?;
        let outbound_http = HttpBudget::new();
        let platforms = HostingApi::new(self.postgres.clone(), outbound_http.clone());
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
        let domain = self.environment.domain;
        let frontend = format!("{}://{domain}", self.environment.firmware.http_type);
        let instance_address = format!("{frontend}{}/instances/current", self.environment.prefix);
        let federation_jobs = FederationJobs::new(
            CollectPeer {
                parallel_scans: HttpLimits::UPSTREAM_MAX_IN_FLIGHT / 3,
                store: self.postgres.clone(),
                client: PeerHttp::new(
                    self.postgres.clone(),
                    published.snapshot.clone(),
                    outbound_http,
                ),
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
            job_limits.clone(),
        );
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
        let selected = ReadSelectedManifest {
            tags: self.postgres.clone(),
            documents: manifests.clone(),
        };
        let link_contracts = Arc::new(CompareLinkContracts {
            store: self.postgres.clone(),
            selected: selected.clone(),
            definitions,
        });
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
            domain: domain.clone(),
        });
        let firmware_update = Arc::new(SendFirmwareUpdate {
            store: self.postgres.clone(),
            selected: selected.clone(),
            publisher: mqtt,
            domain: domain.clone(),
            api_base_url: format!(
                "{}://{}{}",
                self.environment.firmware.http_type, domain, self.environment.prefix
            ),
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
            .router(&self.environment.prefix);
            let job = TelegramBotJob {
                update_settings: ReadTelegramUpdateSettings(self.postgres.clone()),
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
        let routes = HttpRoutes {
            prefix: &self.environment.prefix,
            postgres: &self.postgres,
            tokens: &self.tokens,
            published: &published,
            domain: &domain,
            resources: &resources,
            samples: &samples,
            notifier: &notifier,
        };
        let router = routes
            .instances(
                federation_jobs.clone(),
                cleanup,
                &e2e_jobs,
                self.restart,
                has_grafana_credentials,
            )?
            .merge(ApiDocumentation::router(
                &self.environment.prefix,
                &app_prefix,
                bot_identity.is_some(),
            )?)
            .merge(bot_routes)
            .merge(routes.accounts(
                &grafana,
                &menus,
                telegram_links,
                pending,
                &redis_notifications,
                &shutdown,
            ))
            .merge(routes.dashboards(
                &grafana,
                grafana_access,
                grafana_redirect,
                secure,
                &pipe_documents,
            ))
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
                firmware_jobs: &firmware_jobs,
                revisions,
                messages,
                link_contracts,
                traffic: ClickHouseStore::new(&self.clickhouse_dsn)?,
            }))
            .merge(routes.telemetry(pipe_configs, pipe_documents, sample_csv, self.routing_meter));
        let router = rate_limit::layer(
            router,
            &self.environment.prefix,
            self.environment.trusted_proxies,
            http_limits,
            self.tokens.clone(),
        );
        let router = if let Some(mqtt_metrics) = self.mqtt_metrics {
            metrics::instrument(router, &app_prefix, mqtt_metrics)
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
        let app = access_log::instrument(router, &app_prefix)
            .into_make_service_with_connect_info::<SocketAddr>();
        let result = axum::serve(self.listener, app)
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
