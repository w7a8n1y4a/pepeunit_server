use std::{
    env,
    ffi::OsString,
    panic::AssertUnwindSafe,
    sync::Mutex,
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::FutureExt;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;

use crate::frameworks::settings::ApiE2eEnvironment;
use crate::interface_adapters::inbound::http::API_V1_PATH;

mod account_migration;
mod accounts;
mod billing;
mod billing_wallet;
pub(crate) mod client;
mod data_pipe;
mod device_client;
mod devices;
mod federation;
mod firmware;
mod instance;
mod links;
mod mqtt;
#[path = "../load/mqtt.rs"]
pub(super) mod mqtt_load;
mod notifications;
mod peers;
mod permissions;
mod repositories;
#[path = "../load/rest.rs"]
mod rest_load;
mod telemetry;
mod units;

pub(crate) use mqtt_load::MqttLoad;
pub(crate) use rest_load::RestLoad;

use self::client::{Account, Api, Repo, UserKey};

const LOAD_REPORT_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) struct Suite;

struct Run {
    api: Api,
    instance: Value,
    owner: String,
    backend: String,
    id: String,
    sequence: AtomicU32,
    cleanup: Mutex<Vec<Cleanup>>,
}

enum Cleanup {
    Resource { path: String, token: String },
    Account { uuid: String, hash: String },
    Admin { uuid: String },
    Peer(Uuid),
    RoutingTiming(Uuid),
}

#[derive(Default)]
struct Options {
    launcher: bool,
    isolated: bool,
    require_all: bool,
    required: Vec<String>,
    filters: Vec<String>,
}

#[derive(Clone, Copy)]
enum Case {
    Instance,
    Account,
    Billing,
    BillingWallet,
    Calibration,
    Roles,
    Manifest,
    Repositories,
    PrivateRepository,
    Units,
    ReleaseDelivery,
    FirmwareAsset,
    Permissions,
    Device,
    DataPipe,
    LastValue,
    DataPipeCsv,
    Links,
    LinkChain,
    Federation,
    FederationPrivatePeer,
    FederationExchange,
    AccountMigration,
    Notifications,
    Telegram,
    Dashboards,
    DataPipeAlert,
    Prometheus,
    FirmwareFleet,
    Launcher,
}

enum Outcome {
    Passed,
    Skipped(&'static str),
}

impl Suite {
    pub async fn execute(args: Vec<OsString>) -> Result<i32> {
        Api::paced(Self::run(args)).await
    }

    async fn run(args: Vec<OsString>) -> Result<i32> {
        let options = Options::parse(&args)?;
        let api = Api::from_env()?;
        let available: &[Case] = if options.isolated
            && api.target()
                == format!(
                    "http://{}{API_V1_PATH}",
                    ApiE2eEnvironment::ISOLATED_GATEWAY
                ) {
            &[Case::FederationExchange]
        } else {
            &Case::ALL
        };
        for filter in &options.filters {
            ensure!(
                !filter.is_empty() && available.iter().any(|case| case.name().contains(filter)),
                "No API E2E scenario matches {filter:?}"
            );
        }
        let cases = available
            .iter()
            .copied()
            .filter(|case| options.selects(case.name()))
            .collect::<Vec<_>>();
        ensure!(!cases.is_empty(), "No API E2E scenarios match the filter");
        for required in &options.required {
            ensure!(
                cases.iter().any(|case| case.name() == required),
                "Required API E2E scenario {required:?} is not selected"
            );
        }
        let clear = Api::enabled(ApiE2eEnvironment::CLEAR_DATA);
        println!("\nAPI E2E profile");
        println!("  API                {}", api.target());
        println!(
            "  Case filter        {}",
            if options.filters.is_empty() {
                "all".to_owned()
            } else {
                options.filters.join(", ")
            }
        );
        println!("  Isolated instance  {}", options.isolated);
        println!("  Check launcher     {}", options.launcher);
        println!("  Require all cases  {}", options.require_all);
        if !options.required.is_empty() {
            println!("  Required cases     {}", options.required.join(", "));
        }
        println!("  Cleanup after case {clear}");
        println!("collected {} items", cases.len());
        let run = Run::new(api).await?;
        let start = Instant::now();
        let (mut passed, mut failed, mut skipped) = (0, 0, 0);
        let mut results = Vec::with_capacity(cases.len());
        let total = cases.len();
        for (index, case) in cases.into_iter().enumerate() {
            let name = case.name();
            let started = Instant::now();
            println!("[{}/{total}] RUNNING {name}", index + 1);
            let checkpoint = run.cleanup.lock().expect("Test cleanup lock").len();
            let outcome = AssertUnwindSafe(case.execute(&run, &options))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err(anyhow!("API E2E scenario panicked")))
                .and_then(|outcome| match outcome {
                    Outcome::Skipped(reason) if options.requires(name) => {
                        Err(anyhow!("Required scenario {name} was skipped: {reason}"))
                    }
                    _ => Ok(outcome),
                });
            if let Err(error) = &outcome {
                println!("{name} FAILED\n{error:?}");
            }
            let cleanup = run.clean_from(checkpoint, clear).await;
            if let Err(error) = &cleanup {
                println!("{name} cleanup failed\n{error:?}");
            }
            let cleanup_failed = cleanup.is_err();
            let outcome = outcome.and_then(|outcome| cleanup.map(|()| outcome));
            let status = match outcome {
                Ok(Outcome::Passed) => {
                    passed += 1;
                    println!("{name} PASSED");
                    "PASSED"
                }
                Ok(Outcome::Skipped(reason)) => {
                    skipped += 1;
                    println!("{name} SKIPPED ({reason})");
                    "SKIPPED"
                }
                Err(_) => {
                    failed += 1;
                    "FAILED"
                }
            };
            results.push((name, status, started.elapsed()));
            if cleanup_failed {
                break;
            }
        }
        let not_run = total - results.len();
        println!("\nAPI E2E results");
        println!("{:<52} {:<9} {:>9}", "Scenario", "Result", "Time (s)");
        for (name, status, elapsed) in results {
            println!("{name:<52} {status:<9} {:>9.2}", elapsed.as_secs_f64());
        }
        println!(
            "=== {passed} passed, {failed} failed, {skipped} skipped, {not_run} not run in {:.2}s ===",
            start.elapsed().as_secs_f64()
        );
        Ok(i32::from(failed != 0))
    }
}

impl Options {
    fn parse(args: &[OsString]) -> Result<Self> {
        let mut options = Self::default();
        let mut arguments = args.iter();
        while let Some(argument) = arguments.next().and_then(|arg| arg.to_str()) {
            match argument {
                "--check-launcher" => options.launcher = true,
                "--isolated-instance" => options.isolated = true,
                "--require-all" => options.require_all = true,
                "--case" | "--require-case" => {
                    let name = arguments
                        .next()
                        .and_then(|arg| arg.to_str())
                        .context("Specify the API E2E case")?;
                    if argument == "--case" {
                        options.filters.push(name.to_owned());
                    } else {
                        options.required.push(name.to_owned());
                    }
                }
                _ => bail!("Unknown API E2E option {argument}"),
            }
        }
        Ok(options)
    }

    fn selects(&self, name: &str) -> bool {
        self.filters.is_empty() || self.filters.iter().any(|filter| name.contains(filter))
    }

    fn requires(&self, name: &str) -> bool {
        (self.require_all && self.selects(name)) || self.required.iter().any(|case| case == name)
    }
}

impl Run {
    const CLEANUP_TIMEOUT: Duration = Duration::from_secs(130);
    const PRE_RUN_CLEANUP_ATTEMPTS: usize = 8;
    const RUN_CLEANUP_ATTEMPTS: usize = 2;

    async fn new(api: Api) -> Result<Self> {
        let owner = env::var(ApiE2eEnvironment::OWNER_TOKEN).context("Missing test Owner token")?;
        let backend =
            env::var(ApiE2eEnvironment::BACKEND_TOKEN).context("Missing test Backend token")?;
        println!("[setup] Removing data from previous API E2E runs");
        Api::expect_cleanup(
            api.request(Method::DELETE, "/maintenance/test-data", Some(&owner))
                .timeout(Self::CLEANUP_TIMEOUT),
            Self::PRE_RUN_CLEANUP_ATTEMPTS,
        )
        .await
        .context("Clean data from previous API E2E runs")?;
        println!("[setup] Reading instance capabilities");
        let mut run = Self::with_tokens(api, owner, backend);
        run.instance = run.api.get(Api::INSTANCE, Some(&run.owner)).await?;
        Ok(run)
    }

    fn with_tokens(api: Api, owner: String, backend: String) -> Self {
        Self {
            api,
            instance: Value::Null,
            owner,
            backend,
            id: Uuid::new_v4().simple().to_string()[..7].to_owned(),
            sequence: AtomicU32::new(0),
            cleanup: Mutex::new(Vec::new()),
        }
    }

    fn feature(&self, name: &str) -> bool {
        self.instance["feature_flags"][name] == true
    }

    fn name(&self, label: char) -> String {
        let counter = self.sequence.fetch_add(1, Ordering::Relaxed);
        format!("api_e2e_{}_{label}{counter:03x}", self.id)
    }

    async fn account(&self, label: char) -> Result<Account> {
        let key = UserKey::generate()?;
        let user = self.api.register(&key).await?;
        let uuid = Api::field(&user, "uuid")?.to_owned();
        self.track(Cleanup::Account {
            uuid: uuid.clone(),
            hash: key.hash.clone(),
        });
        ensure!(
            user["login"].is_null()
                && user["hash_public_key"] == key.hash
                && user["role"] == "User"
                && user["status"] == "Active",
            "Registration returned unexpected identity fields"
        );
        let signed = self
            .api
            .authenticate(&key, &self.api.challenge(&key).await?)?;
        let reply = Api::json(signed, StatusCode::OK).await?;
        let token = Api::field(&reply, "token")?.to_owned();
        let login = self.name(label);
        let request = self
            .api
            .request(Method::PATCH, &format!("/users/{uuid}"), Some(&token))
            .json(&json!({"login": login}));
        let changed = Api::json(request, StatusCode::OK).await?;
        ensure!(changed["login"] == login, "The account login was not saved");
        Ok(Account {
            uuid,
            token,
            login,
            key,
        })
    }

    async fn admin(&self) -> Result<Account> {
        let account = self.account('a').await?;
        let path = format!("/users/{}/admin", account.uuid);
        let promoted = Api::json(
            self.api.request(Method::PUT, &path, Some(&self.owner)),
            StatusCode::OK,
        )
        .await?;
        self.track(Cleanup::Admin {
            uuid: account.uuid.clone(),
        });
        ensure!(promoted["role"] == "Admin", "Owner could not grant Admin");
        Ok(account)
    }

    async fn create(&self, path: &str, token: &str, body: &Value) -> Result<Value> {
        let result = Api::json(
            self.api.request(Method::POST, path, Some(token)).json(body),
            StatusCode::CREATED,
        )
        .await?;
        self.track(Cleanup::Resource {
            path: format!("{path}/{}", Api::field(&result, "uuid")?),
            token: token.to_owned(),
        });
        Ok(result)
    }

    async fn create_peer(&self, url: &str, token: &str) -> Result<Uuid> {
        let result = Api::json(
            self.api
                .request(Method::POST, "/peers", Some(token))
                .json(&json!({"url": url})),
            StatusCode::CREATED,
        )
        .await?;
        let uuid = Uuid::parse_str(Api::field(&result, "uuid")?).context("Read test peer UUID")?;
        self.track(Cleanup::Peer(uuid));
        Ok(uuid)
    }

    async fn repo(
        &self,
        token: &str,
        url: &str,
        platform: &str,
        credentials: Option<&Value>,
    ) -> Result<Repo> {
        let parsed = reqwest::Url::parse(url).context("Read test firmware repository URL")?;
        let host = parsed
            .host_str()
            .context("Missing test firmware repository host")?;
        let tld = host.trim_end_matches('.').rsplit('.').next();
        ensure!(
            !matches!(tld, Some("invalid" | "test" | "example")),
            "Use a real firmware repository for API E2E tests"
        );
        let entries = Api::json(
            self.api
                .request(Method::GET, "/repos", Some(token))
                .query(&[("search_string", url)]),
            StatusCode::OK,
        )
        .await?;
        let existing = entries["repos"]
            .as_array()
            .context("Missing repository page")?
            .iter()
            .find(|row| row["repository_url"] == url);
        let created = existing.is_none();
        let row = match existing {
            Some(row) => row.clone(),
            None => {
                self.create(
                    "/repos",
                    token,
                    &json!({
                        "repository_url": url, "is_public_repository": credentials.is_none(),
                        "platform": platform, "credentials": credentials,
                    }),
                )
                .await?
            }
        };
        let uuid = Api::field(&row, "uuid")?.to_owned();
        let mut synced = self.wait_for_repo_sync(token, &uuid, None).await?;
        if !created && let Some(credentials) = credentials {
            ensure!(
                synced["platform"] == platform && synced["is_public_repository"] == false,
                "Existing test repository {uuid} is not private on {platform}"
            );
            self.save_repo_credentials(token, &uuid, credentials)
                .await?;
            let path = format!("/repos/{uuid}/sync");
            Api::expect(
                self.api.request(Method::POST, &path, Some(token)),
                StatusCode::NO_CONTENT,
            )
            .await?;
            synced = self
                .wait_for_repo_sync(token, &uuid, Some(&synced["sync_last_datetime"]))
                .await?;
        }
        ensure!(
            synced["sync_status"] == "Updated",
            "Synchronization failed for the configured {platform} test repository {uuid}: {}",
            synced["sync_error"]
                .as_str()
                .unwrap_or("Unknown sync error")
        );
        let tags = Api::json(
            self.api
                .request(Method::GET, &format!("/repos/{uuid}/tags"), Some(token))
                .query(&[("releases_only", "true"), ("limit", "20")]),
            StatusCode::OK,
        )
        .await?;
        let tagged = tags["tags"].as_array().into_iter().flatten().find(|item| {
            item["asset_count"].as_u64().unwrap_or_default() > 0
                && item["available_branches"][0].is_string()
        });
        let branch = tagged
            .and_then(|item| item["available_branches"][0].as_str())
            .or_else(|| synced["branches"][0].as_str())
            .unwrap_or_default()
            .into();
        let mut repo = Repo {
            uuid,
            branch,
            tag: String::new(),
            tag_uuid: String::new(),
            asset: String::new(),
            created,
        };
        if let Some(tag) = tagged {
            repo.take_tag(tag)?;
            repo.asset = self.fixture_asset(token, &repo).await?;
        }
        Ok(repo)
    }

    async fn save_repo_credentials(
        &self,
        token: &str,
        uuid: &str,
        credentials: &Value,
    ) -> Result<()> {
        let path = format!("/repos/{uuid}/credentials");
        Api::expect(
            self.api
                .request(Method::PUT, &path, Some(token))
                .json(credentials),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Ok(())
    }

    async fn wait_for_repo_sync(
        &self,
        token: &str,
        uuid: &str,
        after: Option<&Value>,
    ) -> Result<Value> {
        let path = format!("/repos/{uuid}");
        Api::wait(
            Duration::from_secs(180),
            "Repository synchronization did not finish",
            || self.api.get(&path, Some(token)),
            |row| {
                matches!(row["sync_status"].as_str(), Some("Updated" | "Error"))
                    && after.is_none_or(|previous| row["sync_last_datetime"] != *previous)
            },
        )
        .await
    }

    async fn universal(&self, token: &str) -> Result<Repo> {
        let url = Self::repository_url(
            "PU_TEST_API_E2E_UNIVERSAL_REPO_URL",
            "https://git.pepemoss.com/pepe/pepeunit/units/universal_test_unit.git",
        );
        let repo = self.repo(token, &url, "Gitlab", None).await?;
        ensure!(
            !repo.tag.is_empty(),
            "The universal fixture needs a tagged unit.yml and a published release asset on a branch"
        );
        Ok(repo)
    }

    fn repository_url(setting: &str, default: &str) -> String {
        env::var(setting)
            .ok()
            .filter(|url| !url.is_empty())
            .unwrap_or_else(|| default.into())
    }

    fn unit_body(repo: &Repo, name: &str, visibility: &str) -> Value {
        json!({
            "name": name, "repo_uuid": repo.uuid, "target_branch": repo.branch,
            "repository_tag_uuid": repo.tag_uuid, "target_firmware_asset": repo.asset, "visibility_level": visibility,
            "is_auto_update_unit": false,
        })
    }

    async fn unit(&self, user: &Account, repo: &Repo, visibility: &str) -> Result<Value> {
        self.named_unit(user, repo, visibility, &self.name('u'))
            .await
    }

    async fn named_unit(
        &self,
        user: &Account,
        repo: &Repo,
        visibility: &str,
        name: &str,
    ) -> Result<Value> {
        self.create(
            "/units",
            &user.token,
            &Self::unit_body(repo, name, visibility),
        )
        .await
    }

    fn track(&self, resource: Cleanup) {
        self.cleanup
            .lock()
            .expect("Test cleanup lock")
            .push(resource);
    }

    async fn clean_load(&self) -> Result<()> {
        self.cleanup
            .lock()
            .expect("Test cleanup lock")
            .retain(|record| matches!(record, Cleanup::Account { .. } | Cleanup::RoutingTiming(_)));
        self.clean_from(0, true).await
    }

    async fn clean_from(&self, checkpoint: usize, clear: bool) -> Result<()> {
        let requests = self
            .cleanup
            .lock()
            .expect("Test cleanup lock")
            .split_off(checkpoint);
        let mut failures = Vec::new();
        for record in requests.into_iter().rev() {
            let retryable = matches!(record, Cleanup::Account { .. } | Cleanup::RoutingTiming(_));
            let (request, status) = match record {
                Cleanup::Resource { path, token } if clear => (
                    self.api.request(Method::DELETE, &path, Some(&token)),
                    StatusCode::NO_CONTENT,
                ),
                Cleanup::Account { uuid, hash } if clear => (
                    self.api
                        .request(
                            Method::DELETE,
                            &format!("/maintenance/test-users/{uuid}"),
                            Some(&self.backend),
                        )
                        .query(&[("hash_public_key", hash)]),
                    StatusCode::NO_CONTENT,
                ),
                Cleanup::Peer(uuid) => (
                    self.api
                        .request(Method::DELETE, &format!("/peers/{uuid}"), Some(&self.owner)),
                    StatusCode::NO_CONTENT,
                ),
                Cleanup::RoutingTiming(run) => (
                    self.api.request(
                        Method::DELETE,
                        &crate::interface_adapters::inbound::http::routing_timing::path(run),
                        Some(&self.backend),
                    ),
                    StatusCode::NO_CONTENT,
                ),
                Cleanup::Admin { uuid } => (
                    self.api.request(
                        Method::DELETE,
                        &format!("/users/{uuid}/admin"),
                        Some(&self.owner),
                    ),
                    StatusCode::OK,
                ),
                _ => continue,
            };
            let request = request.timeout(Self::CLEANUP_TIMEOUT);
            let removed = if retryable {
                Api::expect_cleanup(request, Self::RUN_CLEANUP_ATTEMPTS).await
            } else {
                Api::expect(request, status).await
            };
            if let Err(error) = removed {
                failures.push(format!("{error:#}"));
            }
        }
        ensure!(
            failures.is_empty(),
            "API E2E cleanup failed: {}",
            failures.join(", ")
        );
        Ok(())
    }
}

impl Case {
    const ALL: [Self; 29] = [
        Self::Instance,
        Self::Account,
        Self::Billing,
        Self::BillingWallet,
        Self::Calibration,
        Self::Roles,
        Self::Manifest,
        Self::Repositories,
        Self::PrivateRepository,
        Self::Units,
        Self::ReleaseDelivery,
        Self::FirmwareAsset,
        Self::Permissions,
        Self::Device,
        Self::DataPipe,
        Self::LastValue,
        Self::DataPipeCsv,
        Self::Links,
        Self::LinkChain,
        Self::Federation,
        Self::FederationPrivatePeer,
        Self::AccountMigration,
        Self::Notifications,
        Self::Telegram,
        Self::Dashboards,
        Self::DataPipeAlert,
        Self::Prometheus,
        Self::FirmwareFleet,
        Self::Launcher,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::Instance => "instance_portrait_openapi_and_error_catalog",
            Self::Account => "accounts_keys_challenges_and_pagination",
            Self::Billing => "billing_owner_controls_balances_and_registration",
            Self::BillingWallet => "billing_wallet_proof_and_replay",
            Self::Calibration => "calibration_mqtt_delivery_and_storage",
            Self::Roles => "owner_controls_admin_role",
            Self::Manifest => "manifest_validation_and_readme",
            Self::Repositories => "git_repositories_tags_and_pagination",
            Self::PrivateRepository => "private_repository_credentials",
            Self::Units => "unit_lifecycle_and_configuration_files",
            Self::ReleaseDelivery => "firmware_release_delivery",
            Self::FirmwareAsset => "firmware_asset_and_mqtt_command",
            Self::Permissions => "unit_and_io_permissions",
            Self::Device => "mqtt_device_workflow",
            Self::DataPipe => "mqtt_to_data_pipe_storage",
            Self::LastValue => "mqtt_last_value_updates_unit_io",
            Self::DataPipeCsv => "data_pipe_csv_and_config_validation",
            Self::Links => "typed_links_and_mqtt_routing",
            Self::LinkChain => "mqtt_link_chain_stops_after_unlink",
            Self::Federation => "federation_pages_and_peer_scan",
            Self::FederationPrivatePeer => "federation_rejects_private_peer",
            Self::FederationExchange => "federation_exchange_with_local_instance",
            Self::AccountMigration => "federation_account_migration",
            Self::Notifications => "repository_notifications_stream_and_read_status",
            Self::Telegram => "telegram_webhook_authentication",
            Self::Dashboards => "native_dashboard_configuration_and_data",
            Self::DataPipeAlert => "mqtt_data_pipe_alert_reaches_its_recipient",
            Self::Prometheus => "prometheus_dashboard_metrics",
            Self::FirmwareFleet => "bulk_firmware",
            Self::Launcher => "owner_launches_rust_suite",
        }
    }

    async fn execute(self, run: &Run, options: &Options) -> Result<Outcome> {
        match self {
            Self::Instance => run.check_instance(options.isolated).await?,
            Self::Account => run.check_accounts().await?,
            Self::Billing | Self::BillingWallet | Self::Calibration if !options.isolated => {
                return Ok(Outcome::Skipped("requires a disposable instance"));
            }
            Self::Calibration
                if !options
                    .filters
                    .iter()
                    .any(|name| name.contains("calibration")) =>
            {
                return Ok(Outcome::Skipped(
                    "run with --case calibration on a disposable instance",
                ));
            }
            Self::Calibration => run.check_calibration().await?,
            Self::Billing => run.check_billing().await?,
            Self::BillingWallet => run.check_billing_wallet().await?,
            Self::Roles => run.check_roles().await?,
            Self::Manifest => run.check_manifest().await?,
            Self::Repositories => run.check_repositories().await?,
            Self::PrivateRepository => return run.check_private_repository().await,
            Self::Units => run.check_units().await?,
            Self::ReleaseDelivery => return run.check_firmware_release().await,
            Self::FirmwareAsset => return run.check_firmware_asset().await,
            Self::Permissions => run.check_permissions().await?,
            Self::Device => run.check_device().await?,
            Self::DataPipe | Self::LastValue | Self::DataPipeCsv
                if !run.feature("pu_ff_datapipe_enable") =>
            {
                return Ok(Outcome::Skipped("DataPipe is disabled"));
            }
            Self::DataPipe => run.check_data_pipe().await?,
            Self::LastValue => run.check_last_value().await?,
            Self::DataPipeCsv => run.check_csv().await?,
            Self::Links => run.check_links().await?,
            Self::LinkChain => run.check_link_chain().await?,
            Self::Federation => run.check_federation(options.isolated).await?,
            Self::FederationPrivatePeer
                if !options.isolated
                    || run.api.base()?.host_str() != Some(ApiE2eEnvironment::ISOLATED_DOMAIN) =>
            {
                return Ok(Outcome::Skipped(
                    "requires the second disposable Compose instance",
                ));
            }
            Self::FederationPrivatePeer => run.check_federation_private_peer().await?,
            Self::FederationExchange => run.check_federation_exchange().await?,
            Self::AccountMigration if !options.isolated => {
                return Ok(Outcome::Skipped("requires a disposable instance"));
            }
            Self::AccountMigration => run.check_account_migration().await?,
            Self::Notifications => run.check_notifications().await?,
            Self::Telegram if !run.feature("pu_ff_telegram_bot_enable") => {
                return Ok(Outcome::Skipped("Telegram is disabled"));
            }
            Self::Telegram => run.check_telegram().await?,
            Self::Dashboards if !run.feature("pu_ff_datapipe_enable") => {
                return Ok(Outcome::Skipped("requires DataPipe"));
            }
            Self::Dashboards => run.check_dashboards().await?,
            Self::DataPipeAlert if !run.feature("pu_ff_datapipe_enable") => {
                return Ok(Outcome::Skipped("requires DataPipe"));
            }
            Self::DataPipeAlert => run.check_data_pipe_alert().await?,
            Self::Prometheus => run.check_prometheus().await?,
            Self::FirmwareFleet if !options.isolated => {
                return Ok(Outcome::Skipped("requires a disposable instance"));
            }
            Self::FirmwareFleet => run.check_fleet().await?,
            Self::Launcher if !options.launcher => {
                return Ok(Outcome::Skipped("use --check-launcher from the CLI"));
            }
            Self::Launcher => {
                run.check_launcher().await?;
            }
        }
        Ok(Outcome::Passed)
    }
}
