use std::{env, ffi::OsString, process::Stdio, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use chrono::Utc;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncSeekExt, BufReader},
    process::Command,
    sync::Notify,
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::job_limits::{Job, JobLimits};
use crate::entities::operations::OperationKind;
use crate::entities::shared::error_code::ErrorCode;
use crate::frameworks::settings::{ApiE2eEnvironment, DatabaseEnvironment, MqttLoadEnvironment};
use crate::interface_adapters::outbound::{
    monitoring::readiness::ApiReadiness, postgres::PostgresStore, security::jwt::JwtTokens,
};
use crate::tests::api_e2e::{
    MqttLoad, RestLoad,
    client::{Api, UserKey},
};
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::identity::login::LoginTokens;
use crate::use_cases::identity::{OwnerAccount, accounts::AssignInstanceOwner};
use crate::use_cases::operations::{
    CreateOperation, FinishOperation, api_e2e_launch::ApiE2eScheduler,
};

#[derive(Clone)]
pub struct ApiE2eJobs {
    store: PostgresStore,
    runner: Arc<SuiteLauncher>,
    tasks: TaskTracker,
    shutdown: CancellationToken,
    publications: Arc<Notify>,
    limits: JobLimits,
}

struct SuiteLauncher {
    environment: ApiE2eEnvironment,
    tokens: JwtTokens,
}

struct SuiteExecution {
    command: Command,
    owner: String,
    backend: String,
}

impl SuiteExecution {
    fn new(owner: String, backend: String) -> Result<Self> {
        let mut command = super::lifecycle::child_command()?;
        command.arg("test-api-e2e-run").stdin(Stdio::null());
        Ok(Self {
            command,
            owner,
            backend,
        })
    }

    fn child(&mut self) -> &mut Command {
        self.command
            .env(ApiE2eEnvironment::OWNER_TOKEN, &self.owner)
            .env(ApiE2eEnvironment::BACKEND_TOKEN, &self.backend)
            .env("RUST_BACKTRACE", "1")
            .env("RUST_LIB_BACKTRACE", "1")
    }

    fn redact(&self, line: &str) -> String {
        [&self.owner, &self.backend]
            .into_iter()
            .filter(|token| !token.is_empty())
            .fold(line.to_owned(), |text, token| {
                text.replace(token, "[redacted]")
            })
    }

    async fn print(mut self, args: Vec<OsString>) -> Result<i32> {
        let mut child = self
            .child()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("Launch API E2E tests")?;
        let stdout = child.stdout.take().context("Open API E2E output")?;
        let stderr = child.stderr.take().context("Open API E2E diagnostics")?;
        tokio::try_join!(
            self.forward(stdout, |line| println!("{line}")),
            self.forward(stderr, |line| eprintln!("{line}")),
        )?;
        Ok(child.wait().await?.code().unwrap_or(1))
    }

    async fn forward(&self, output: impl AsyncRead + Unpin, write: impl Fn(&str)) -> Result<()> {
        let mut lines = BufReader::new(output).lines();
        while let Some(line) = lines.next_line().await? {
            write(&self.redact(&line));
        }
        Ok(())
    }
}

impl ApiE2eJobs {
    pub async fn run_cli(mut args: Vec<OsString>) -> Result<i32> {
        let wait = args.iter().any(|arg| arg == "--wait");
        let bootstrap = args.iter().any(|arg| arg == "--bootstrap-owner");
        args.retain(|arg| arg != "--wait" && arg != "--bootstrap-owner");
        if !bootstrap
            && let (Ok(owner), Ok(backend)) = (
                env::var(ApiE2eEnvironment::OWNER_TOKEN),
                env::var(ApiE2eEnvironment::BACKEND_TOKEN),
            )
        {
            return SuiteExecution::new(owner, backend)?.print(args).await;
        }
        let (environment, secret) = ApiE2eEnvironment::for_command()?;
        println!(
            "Preparing API E2E against {}",
            Api::display_url(&environment.base_url)
        );
        let runner = SuiteLauncher {
            environment,
            tokens: JwtTokens::new(&secret)?,
        };
        if wait {
            println!("[setup] Waiting for the API to respond");
            runner.wait_for_api().await?;
        }
        let dsn = DatabaseEnvironment::postgres_dsn()?;
        if bootstrap {
            ensure!(
                args.is_empty(),
                "Use --bootstrap-owner by itself or with --wait"
            );
            println!("[setup] Preparing the isolated instance Owner");
            let status = Self::bootstrap_owner(&runner.environment, &dsn).await?;
            println!("Isolated instance Owner is ready");
            return Ok(status);
        }
        println!("[setup] Getting the instance Owner for the test run");
        let owner = Self::owner_uuid(&dsn).await?;
        let mut execution = runner.command(owner)?;
        if args.iter().any(|arg| arg == "--isolated-instance")
            && runner.environment.domain == ApiE2eEnvironment::ISOLATED_DOMAIN
            && DatabaseEnvironment::isolated_postgres(&dsn)
        {
            execution.command.env(DatabaseEnvironment::POSTGRES, dsn);
        }
        execution.print(args).await
    }

    async fn owner_uuid(dsn: &str) -> Result<Uuid> {
        PostgresStore::connect(dsn, 1)
            .await?
            .owner_uuid()
            .await?
            .context("The configured instance has no active Owner")
    }

    pub async fn run_rest_load(args: &[OsString]) -> Result<()> {
        let load = RestLoad::parse(args)?;
        if let Ok(token) = env::var(ApiE2eEnvironment::OWNER_TOKEN) {
            return load.execute(Api::from_env()?, token).await;
        }
        let (environment, secret) = ApiE2eEnvironment::for_command()?;
        let owner = Self::owner_uuid(&DatabaseEnvironment::postgres_dsn()?).await?;
        let expires =
            Utc::now().timestamp() + load.duration_seconds() + SuiteLauncher::LIFETIME_SECONDS;
        let token = JwtTokens::new(&secret)?.issue_session(owner, expires)?;
        load.execute(Api::new(environment.base_url)?, token).await
    }

    pub async fn run_mqtt_load() -> Result<()> {
        let (environment, secret) = ApiE2eEnvironment::for_command()?;
        let load = MqttLoadEnvironment::load()?;
        let duration = i64::try_from(load.duration.as_secs())
            .context("PU_TEST_LOAD_MQTT_DURATION is too large")?;
        let expires = (Utc::now().timestamp() + SuiteLauncher::LIFETIME_SECONDS)
            .checked_add(duration)
            .context("PU_TEST_LOAD_MQTT_DURATION is too large")?;
        let backend =
            JwtTokens::new(&secret)?.issue_backend_session(&environment.domain, expires)?;
        MqttLoad::execute(Api::new(environment.base_url)?, backend, load).await
    }

    async fn bootstrap_owner(environment: &ApiE2eEnvironment, dsn: &str) -> Result<i32> {
        let database = url::Url::parse(dsn)?;
        ensure!(
            database.host_str() == Some("postgres")
                && matches!(
                    (environment.domain.as_str(), database.path()),
                    (ApiE2eEnvironment::ISOLATED_DOMAIN, "/pepeunit_test")
                        | (ApiE2eEnvironment::ISOLATED_GATEWAY, "/pepeunit_peer")
                ),
            "Owner fixture setup requires the isolated test instance"
        );
        let postgres = PostgresStore::connect(dsn, 1).await?;
        if postgres.owner_uuid().await?.is_some() {
            return Ok(0);
        }
        let user = Api::new(environment.base_url.clone())?
            .register(&UserKey::generate()?)
            .await?;
        let uuid = Uuid::parse_str(Api::field(&user, "uuid")?)?;
        AssignInstanceOwner(postgres).execute(uuid).await?;
        Ok(0)
    }

    pub(super) fn new(
        store: PostgresStore,
        environment: ApiE2eEnvironment,
        tokens: JwtTokens,
        shutdown: CancellationToken,
        publications: Arc<Notify>,
        limits: JobLimits,
    ) -> Self {
        Self {
            store,
            runner: Arc::new(SuiteLauncher {
                environment,
                tokens,
            }),
            tasks: TaskTracker::new(),
            shutdown,
            publications,
            limits,
        }
    }

    pub async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }
}

impl ApiE2eScheduler for ApiE2eJobs {
    async fn schedule(&self, owner: Uuid) -> Result<Uuid, ApplicationError> {
        let permit = self.limits.enter(Job::ApiE2e)?;
        let uuid = CreateOperation(self.store.clone())
            .execute(owner, OperationKind::IntegrationTests)
            .await?;
        let runner = self.runner.clone();
        let finish = FinishOperation(self.store.clone());
        let shutdown = self.shutdown.clone();
        let publications = self.publications.clone();
        publications.notify_one();
        drop(self.tasks.spawn(async move {
            let outcome = tokio::select! {
                () = shutdown.cancelled() => Err(Fault::instance_invalid(ErrorCode::InstanceIntegrationTestsFailed, "Instance stopped during API E2E tests").into()),
                outcome = permit.execute(runner.run(owner)) => outcome,
            };
            if let Err(error) = finish.execute(uuid, outcome).await {
                tracing::error!(%uuid, %error, "Cannot record API E2E results");
            }
            publications.notify_one();
        }));
        Ok(uuid)
    }
}

impl SuiteLauncher {
    const LIFETIME_SECONDS: i64 = 3600;
    const SYSTEM_ENVIRONMENT: &[&str] = &[
        "PATH",
        "LANG",
        "LC_ALL",
        "TMPDIR",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
        "PU_TEST_MQTT_TLS",
    ];

    async fn run(&self, owner: Uuid) -> Result<String, ApplicationError> {
        let mut execution = self.command(owner)?;
        let log = tempfile::tempfile().context("Open temporary API E2E log")?;
        let status = execution
            .child()
            .stdout(Stdio::from(
                log.try_clone().context("Attach API E2E standard output")?,
            ))
            .stderr(Stdio::from(
                log.try_clone().context("Attach API E2E standard error")?,
            ))
            .status()
            .await
            .context("Launch the existing API E2E suite")?;
        let mut log = tokio::fs::File::from_std(log);
        log.rewind().await.context("Rewind API E2E test log")?;
        let mut output = Vec::new();
        log.read_to_end(&mut output)
            .await
            .context("Read API E2E test log")?;
        let text = execution.redact(&String::from_utf8_lossy(&output));
        let output = text.trim().to_owned();
        if status.success() {
            return Ok(output);
        }
        let message = if output.is_empty() {
            "API E2E tests failed".into()
        } else {
            output
        };
        Err(Fault::instance_invalid(ErrorCode::InstanceIntegrationTestsFailed, message).into())
    }

    fn command(&self, owner: Uuid) -> Result<SuiteExecution> {
        let expires = Utc::now().timestamp() + Self::LIFETIME_SECONDS;
        let owner = self.tokens.issue_session(owner, expires)?;
        let backend = self
            .tokens
            .issue_backend_session(&self.environment.domain, expires)?;
        let mut execution = SuiteExecution::new(owner, backend)?;
        execution
            .command
            .env_clear()
            .envs(
                Self::SYSTEM_ENVIRONMENT
                    .iter()
                    .filter_map(|name| env::var_os(name).map(|value| (*name, value))),
            )
            .env(ApiE2eEnvironment::BASE_URL, &self.environment.base_url)
            .env(
                ApiE2eEnvironment::CLEAR_DATA,
                if self.environment.clear_after {
                    "True"
                } else {
                    "False"
                },
            )
            .envs(
                self.environment
                    .repositories
                    .iter()
                    .map(|(name, value)| (*name, value)),
            );
        Ok(execution)
    }

    async fn wait_for_api(&self) -> Result<()> {
        const DEADLINE: Duration = Duration::from_secs(60);
        const POLL_INTERVAL: Duration = Duration::from_secs(1);
        let readiness = ApiReadiness::new(&self.environment.base_url)?;
        tokio::time::timeout(DEADLINE, async {
            while !readiness.is_ready().await {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        })
        .await
        .context("The configured API did not become ready")
    }
}
