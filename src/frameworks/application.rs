use std::ffi::{OsStr, OsString};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::num::NonZeroU16;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::{net::TcpListener, sync::Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::frameworks::{
    api_e2e_jobs::ApiE2eJobs,
    data_pipe::DataPipe,
    http::HttpServer,
    lifecycle,
    logging::Logging,
    migrations::{Migrations, Target as MigrationTarget},
    settings::{
        DataPipeEnvironment, DatabaseEnvironment, HttpEnvironment, HttpOverrides, http_origin,
    },
};
use crate::interface_adapters::federation::Identity;
use crate::interface_adapters::inbound::mqtt::metrics::MqttMetrics;
use crate::interface_adapters::outbound::{
    emqx::EmqxProvisioning, postgres::PostgresStore, routing_meter::RoutingMeter,
    security::jwt::JwtTokens,
};
use crate::tests::{self, api_e2e::Suite};
use crate::use_cases::instances::{InstanceHttpRuntime, PublicationStore};
use crate::use_cases::{errors::ApplicationError, identity::accounts::AssignInstanceOwner};

pub struct Application;

enum Command {
    Serve(u16, HttpOverrides),
    FederationKey(Option<PathBuf>),
    MigrationCreate(String, MigrationTarget),
    MigrationUpgrade(MigrationTarget),
    MigrationRollback(MigrationTarget),
    SetOwner(Vec<OsString>),
    ModuleTests,
    IntegrationTests,
    ApiE2e(Vec<OsString>),
    ApiE2eChild(Vec<OsString>),
    RestLoad(Vec<OsString>),
    MqttLoad,
    CalibrationWorker,
    Help,
    Version,
}

enum StopReason {
    Signal(Result<()>),
    Restart,
    Http(Result<()>),
    Processor,
}

impl Application {
    const MIN_CONNECTIONS: u32 = 4;
    const MAX_CONNECTIONS: u32 = 32;
    const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(12);
    const TEMPORARY_ROOT: &str = "tmp/rust";

    pub fn run() -> Result<()> {
        let command = Command::parse()?;
        match command {
            Command::Help => {
                println!(
                    concat!(
                        "Usage: pepeunit [serve] [--port <port>]\n",
                        "       pepeunit <command> [options]\n\n",
                        "  serve [--port <port>]                Start the instance (default port {})\n",
                        "    --trusted-proxy <ip-or-cidr>       Accept X-Real-IP from this proxy (repeatable)\n",
                        "    --mqtt-management-origin <url>    Reach EMQX at this HTTP origin\n",
                        "    --mqtt-auth-origin <url>          Advertise this Backend origin to EMQX\n",
                        "  federation-key [path]               Create a missing ML-DSA-87 federation key\n",
                        "  migration-create <name> [target]     Create upgrade and rollback SQL\n",
                        "  migration-upgrade [target]           Apply pending migrations\n",
                        "  migration-rollback [target]          Roll back the latest migration\n",
                        "  set-owner <uuid>                    Assign the instance Owner\n",
                        "  test-module                         Run unit tests\n",
                        "  test-integration --isolated-instance Run tests with disposable databases\n",
                        "  test-api-e2e                        Exercise the configured instance\n",
                        "  test-load-rest [--rps <rate>]        Run HTTP load\n",
                        "  test-load-mqtt                      Run MQTT load\n\n",
                        "Migration targets: both (default), postgres, clickhouse"
                    ),
                    Command::DEFAULT_PORT
                );
                return Ok(());
            }
            Command::Version => {
                println!("pepeunit {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            Command::MigrationCreate(name, target) => return Migrations::create(&name, target),
            Command::CalibrationWorker => return super::calibration::worker(),
            Command::ModuleTests => return Self::finish_test(tests::run_module()),
            Command::IntegrationTests => return Self::finish_test(tests::run_integration()),
            _ => {}
        }
        if !matches!(command, Command::ApiE2eChild(_)) {
            let _ = dotenvy::dotenv();
        }
        if let Command::FederationKey(path) = command {
            let path = path.unwrap_or_else(HttpEnvironment::federation_key_path);
            let created = Identity::generate(&path)
                .with_context(|| format!("Cannot prepare federation key at {}", path.display()))?;
            if created {
                println!("Created federation key at {}", path.display());
            } else {
                println!("Kept existing federation key at {}", path.display());
            }
            return Ok(());
        }
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let (port, overrides) = match command {
            Command::Serve(port, overrides) => (port, overrides),
            Command::MigrationUpgrade(target) => {
                return runtime.block_on(Migrations::upgrade(target));
            }
            Command::MigrationRollback(target) => {
                return runtime.block_on(Migrations::rollback(target));
            }
            Command::SetOwner(args) => {
                let status = runtime.block_on(Self::assign_owner(&args))?;
                if status != 0 {
                    std::process::exit(status);
                }
                return Ok(());
            }
            Command::ApiE2e(args) => {
                return Self::finish_test(runtime.block_on(ApiE2eJobs::run_cli(args))?);
            }
            Command::ApiE2eChild(args) => {
                return Self::finish_test(runtime.block_on(Suite::execute(args))?);
            }
            Command::RestLoad(args) => return runtime.block_on(ApiE2eJobs::run_rest_load(&args)),
            Command::MqttLoad => return runtime.block_on(ApiE2eJobs::run_mqtt_load()),
            _ => unreachable!("Command handled before runtime initialization"),
        };
        let network = DataPipeEnvironment::load()?;
        let http = HttpEnvironment::load(&network, overrides)?;
        let result = runtime.block_on(Self::serve(network, http, port));
        runtime.shutdown_timeout(Self::SHUTDOWN_TIMEOUT);
        result
    }

    fn finish_test(status: i32) -> Result<()> {
        if status != 0 {
            std::process::exit(status);
        }
        Ok(())
    }

    async fn serve(network: DataPipeEnvironment, http: HttpEnvironment, port: u16) -> Result<()> {
        let federation_identity = Arc::new(Identity::load(&http.federation_key)?);
        let signal = lifecycle::termination()?;
        tokio::pin!(signal);
        let init = async {
            let connections = std::thread::available_parallelism()
                .map_or(Self::MIN_CONNECTIONS, |n| {
                    (n.get() as u32).clamp(Self::MIN_CONNECTIONS, Self::MAX_CONNECTIONS)
                });
            let postgres =
                PostgresStore::wait_until_ready(&network.postgres_dsn, connections).await?;
            let migrations = Migrations::upgrade_postgres(&postgres, Some(&network.domain)).await?;
            let postgres =
                PostgresStore::connect_runtime(&network.postgres_dsn, connections).await?;
            postgres.refresh_billing().await?;
            let logger = Logging::install(&postgres).await?;
            if !migrations.is_empty() {
                tracing::info!(?migrations, "Applied PostgreSQL migrations");
            }
            let tokens = JwtTokens::new(&network.secret)?;
            Ok::<_, anyhow::Error>((postgres, logger, tokens))
        };
        let (postgres, logger, tokens) = tokio::select! {
            result = &mut signal => return result,
            result = init => result?,
        };
        let logging_lifetime = CancellationToken::new();
        let _stop_logging = logging_lifetime.clone().drop_guard();
        drop(tokio::spawn(
            logger.watch(postgres.clone(), logging_lifetime),
        ));
        let prepare_storage = async {
            let applied =
                Migrations::upgrade_clickhouse(&postgres, &network.clickhouse_dsn).await?;
            if !applied.is_empty() {
                tracing::info!(?applied, "Applied ClickHouse migrations");
            }
            tokio::fs::create_dir_all(Self::TEMPORARY_ROOT)
                .await
                .context("Prepare the temporary file root")?;
            tokio::task::spawn_blocking(|| tempfile::tempdir_in(Self::TEMPORARY_ROOT))
                .await
                .context("Join temporary directory setup")?
                .context("Create the instance temporary directory")
        };
        let temporary = tokio::select! {
            result = &mut signal => return result,
            result = prepare_storage => result?,
        };

        loop {
            let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port))
                .await
                .context("Bind the HTTP server")?;
            let prepare_broker = async {
                let publication = postgres.instance_settings().await?;
                let backend_token = tokens.issue_backend(&network.domain)?;
                let broker_secret = tokens.mqtt_broker_secret();
                EmqxProvisioning {
                    environment: &http.emqx,
                    domain: &network.domain,
                    redis: &network.redis_dsn,
                    backend_token: &backend_token,
                    broker_secret: &broker_secret,
                    settings: &publication.settings,
                    timeouts: postgres.http_timeouts().await?,
                }
                .execute()
                .await
            };
            tokio::select! {
                result = &mut signal => return result,
                result = prepare_broker => result?,
            };
            let mqtt_metrics = Arc::new(MqttMetrics::new(&network.domain));
            let shutdown = CancellationToken::new();
            let started = Arc::new(Notify::new());
            let restart = lifecycle::RestartRequest::default();
            let routing_meter = RoutingMeter::default();
            let log_writer = crate::frameworks::data_pipe::LogHistoryWriter::default();
            let (external_links, link_workers) = crate::frameworks::link_jobs::LinkQueue::new();
            let pipe = DataPipe {
                external_links,
                environment: network.clone(),
                postgres: postgres.clone(),
                tokens: tokens.clone(),
                routing_meter: routing_meter.clone(),
                mqtt_metrics: mqtt_metrics.clone(),
                log_writer: log_writer.clone(),
            };
            let data_pipe = async {
                tokio::select! {
                    () = started.notified() => {}
                    () = shutdown.cancelled() => return,
                }
                pipe.serve(shutdown.clone()).await;
            };
            let server = HttpServer {
                federation_identity: federation_identity.clone(),
                link_workers,
                postgres: postgres.clone(),
                clickhouse_dsn: network.clickhouse_dsn.clone(),
                redis_dsn: network.redis_dsn.clone(),
                temporary: temporary.path().to_path_buf(),
                environment: http.clone(),
                tokens: tokens.clone(),
                routing_meter,
                mqtt_metrics,
                log_writer,
                restart: restart.clone(),
                started: started.clone(),
                listener,
            }
            .serve(shutdown.clone());
            tokio::pin!(data_pipe, server);
            let reason = tokio::select! {
                result = &mut signal => StopReason::Signal(result),
                () = restart.requested() => StopReason::Restart,
                result = &mut server => StopReason::Http(result),
                () = &mut data_pipe => StopReason::Processor,
            };
            shutdown.cancel();
            match reason {
                StopReason::Http(result) => {
                    (&mut data_pipe).await;
                    return result;
                }
                StopReason::Processor => return (&mut server).await,
                StopReason::Signal(_) | StopReason::Restart => {
                    let drained = tokio::time::timeout(Self::SHUTDOWN_TIMEOUT, async {
                        tokio::join!(&mut data_pipe, &mut server)
                    })
                    .await;
                    match drained {
                        Ok(((), request_result)) => request_result?,
                        Err(error) => tracing::warn!(%error, "Backend shutdown timed out"),
                    }
                }
            }
            if let StopReason::Signal(result) = reason {
                return result;
            }
            tracing::info!("Restarting the instance");
        }
    }

    async fn assign_owner(args: &[OsString]) -> Result<i32> {
        let [argument] = args else {
            eprintln!("Usage: pepeunit set-owner <user-uuid>");
            return Ok(2);
        };
        let Some(uuid) = argument
            .to_str()
            .and_then(|value| Uuid::try_parse(value).ok())
        else {
            eprintln!("User uuid is not valid");
            return Ok(2);
        };
        let store = PostgresStore::connect(&DatabaseEnvironment::postgres_dsn()?, 1).await?;
        match AssignInstanceOwner(store).execute(uuid).await {
            Ok(user) => {
                println!(
                    "Owner set: {} {}",
                    user.login.as_deref().unwrap_or("None"),
                    user.uuid
                );
                Ok(0)
            }
            Err(ApplicationError::Fault(error)) => {
                eprintln!("{}", error.message);
                Ok(1)
            }
            Err(ApplicationError::Internal(error)) => Err(error),
        }
    }
}

impl Command {
    const DEFAULT_PORT: u16 = 5000;

    fn parse() -> Result<Self> {
        let args: Vec<_> = std::env::args_os().skip(1).collect();
        match args.as_slice() {
            [command] if command == "calibration-worker" => Ok(Self::CalibrationWorker),
            [] => Self::parse_serve(&args),
            [command, options @ ..] if command == "serve" => Self::parse_serve(options),
            [command] if command == "federation-key" => Ok(Self::FederationKey(None)),
            [command, path]
                if command == "federation-key"
                    && !path.is_empty()
                    && !path.as_encoded_bytes().starts_with(b"-") =>
            {
                Ok(Self::FederationKey(Some(PathBuf::from(path))))
            }
            [command, ..] if command == "federation-key" => {
                bail!("Usage: pepeunit federation-key [path]")
            }
            [option, ..]
                if option == "--port"
                    || option
                        .to_str()
                        .is_some_and(|arg| arg.starts_with("--port=")) =>
            {
                Self::parse_serve(&args)
            }
            [command, name, target @ ..] if command == "migration-create" && target.len() <= 1 => {
                let name = name.to_str().context("Migration name must be UTF-8")?;
                Ok(Self::MigrationCreate(
                    name.to_owned(),
                    MigrationTarget::parse(target.first().map(OsString::as_os_str))?,
                ))
            }
            [command, target @ ..] if command == "migration-upgrade" && target.len() <= 1 => {
                Ok(Self::MigrationUpgrade(MigrationTarget::parse(
                    target.first().map(OsString::as_os_str),
                )?))
            }
            [command, target @ ..] if command == "migration-rollback" && target.len() <= 1 => {
                Ok(Self::MigrationRollback(MigrationTarget::parse(
                    target.first().map(OsString::as_os_str),
                )?))
            }
            [command] if command == "migration-create" => {
                bail!("Usage: pepeunit migration-create <name> [target]")
            }
            [arg, args @ ..] if arg == OsStr::new("set-owner") => Ok(Self::SetOwner(args.to_vec())),
            [arg] if arg == "test-module" => Ok(Self::ModuleTests),
            [arg, flag] if arg == "test-integration" && flag == "--isolated-instance" => {
                Ok(Self::IntegrationTests)
            }
            [arg, ..] if arg == "test-integration" => {
                bail!("Usage: pepeunit test-integration --isolated-instance")
            }
            [arg, args @ ..] if arg == OsStr::new("test-api-e2e") => {
                Ok(Self::ApiE2e(args.to_vec()))
            }
            [arg, args @ ..] if arg == "test-api-e2e-run" => Ok(Self::ApiE2eChild(args.to_vec())),
            [arg, args @ ..] if arg == "test-load-rest" => Ok(Self::RestLoad(args.to_vec())),
            [arg] if arg == "test-load-mqtt" => Ok(Self::MqttLoad),
            [arg] if arg == OsStr::new("--version") => Ok(Self::Version),
            [arg] if arg == OsStr::new("--help") || arg == OsStr::new("-h") => Ok(Self::Help),
            _ => bail!("Unknown command. Run pepeunit --help."),
        }
    }

    fn parse_serve(options: &[OsString]) -> Result<Self> {
        let mut port = Self::DEFAULT_PORT;
        let mut overrides = HttpOverrides::default();
        let mut options = options.iter();
        while let Some(option) = options.next() {
            let option = option.to_str().context("Serve option must be UTF-8")?;
            let (flag, value) = match option.split_once('=') {
                Some(parts) => parts,
                None => (
                    option,
                    options
                        .next()
                        .and_then(|value| value.to_str())
                        .with_context(|| format!("Specify the value for {option}"))?,
                ),
            };
            match flag {
                "--port" => {
                    port = value
                        .parse::<NonZeroU16>()
                        .context("--port must be an integer from 1 to 65535")?
                        .get();
                }
                "--trusted-proxy" => overrides.trust_proxy(value)?,
                "--mqtt-management-origin" => {
                    overrides.mqtt_management_origin =
                        Some(http_origin(value)?.origin().ascii_serialization());
                }
                "--mqtt-auth-origin" => {
                    overrides.mqtt_auth_origin =
                        Some(http_origin(value)?.origin().ascii_serialization());
                }
                _ => bail!("Unknown serve option {flag}"),
            }
        }
        Ok(Self::Serve(port, overrides))
    }
}
