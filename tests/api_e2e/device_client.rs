use std::{io::ErrorKind, process::Stdio};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdout, Command},
    time::timeout,
};

use crate::entities::devices::firmware::BackendCommand;

use super::{
    Outcome, Run,
    client::Api,
    devices::{Device, PREVIOUS_FIRMWARE},
};

pub(super) struct DeviceClient {
    child: Child,
    events: Lines<BufReader<ChildStdout>>,
    directory: TempDir,
}

impl DeviceClient {
    const SCRIPT: &str = include_str!("device_client.py");
    pub(super) const MISSING_REASON: &str = "the official Python device client is not installed";

    async fn available() -> Result<bool> {
        let status = Command::new("python3")
            .args(["-I", "-c", "import importlib.util, sys; sys.exit(0 if importlib.util.find_spec('pepeunit_client') else 3)"])
            .kill_on_drop(true)
            .status()
            .await;
        match status {
            Ok(status) if status.success() => Ok(true),
            Ok(status) if status.code() == Some(3) => Ok(false),
            Ok(status) => bail!("Device client availability check exited with {status}"),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error).context("Start Python device client"),
        }
    }

    async fn start(environment: &[u8]) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        tokio::fs::write(directory.path().join(".env"), environment).await?;
        let transport = if Api::enabled("PU_TEST_MQTT_TLS") {
            "tls"
        } else {
            "auto"
        };
        let mut command = Command::new("python3");
        command
            .args(["-I", "-u", "-c", Self::SCRIPT, transport])
            .current_dir(directory.path())
            .env_remove("PU_TEST_API_E2E_OWNER_TOKEN")
            .env_remove("PU_TEST_API_E2E_BACKEND_TOKEN")
            .env_remove("PU_TEST_API_E2E_PRIVATE_REPO_JSON")
            .env_remove("PU_TEST_API_E2E_COMPILED_REPO_JSON")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let mut child = command
            .spawn()
            .context("Start the Pepeunit device client")?;
        let stdout = child
            .stdout
            .take()
            .context("Read the device client events")?;
        Ok(Self {
            child,
            events: BufReader::new(stdout).lines(),
            directory,
        })
    }

    async fn event(&mut self, name: &str) -> Result<Value> {
        let line = timeout(Api::EVENT_TIMEOUT, self.events.next_line())
            .await
            .with_context(|| format!("Device client did not report {name}"))??
            .context("Device client exited while running the firmware scenario")?;
        let event: Value = serde_json::from_str(&line).context("Decode device client event")?;
        if let Some(error) = event["error"].as_str() {
            bail!("Device client error: {error}");
        }
        ensure!(
            event["event"] == name,
            "Expected device client event {name}, received {event}"
        );
        Ok(event)
    }

    async fn report_state(&mut self) -> Result<()> {
        self.child
            .stdin
            .as_mut()
            .context("Device client input is closed")?
            .write_all(b"state\n")
            .await
            .context("Request device state")
    }

    fn installed(&self, key: &str) -> Result<String> {
        dotenvy::from_path_iter(self.directory.path().join(".env"))?
            .find_map(|entry| match entry {
                Ok((name, value)) => (name == key).then_some(Ok(value)),
                Err(error) => Some(Err(error)),
            })
            .with_context(|| format!("Installed environment is missing {key}"))?
            .context("Read installed environment")
    }

    async fn stop(mut self) -> Result<()> {
        drop(self.child.stdin.take());
        let status = timeout(Api::EVENT_TIMEOUT, self.child.wait())
            .await
            .context("Wait for the device client to disconnect")??;
        ensure!(status.success(), "The device client exited with {status}");
        Ok(())
    }
}

impl Run {
    pub(super) async fn check_firmware_client(&self) -> Result<Outcome> {
        if !DeviceClient::available().await? {
            return Ok(Outcome::Skipped(DeviceClient::MISSING_REASON));
        }
        let user = self.account('f').await?;
        let mut repo = self.universal(&user.token).await?;
        let target = std::mem::replace(&mut repo.commit, PREVIOUS_FIRMWARE.to_owned());
        ensure!(
            target != PREVIOUS_FIRMWARE,
            "The firmware fixture must have a newer commit"
        );
        let row = self.unit(&user, &repo, "Private").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        let env_path = format!("/units/env/{}", device.uuid);
        let environment = Api::expect(
            self.api
                .request(Method::GET, &env_path, Some(device.token()?)),
            StatusCode::OK,
        )
        .await?
        .bytes()
        .await?;
        let mut client = DeviceClient::start(&environment).await?;
        let ready = client.event("ready").await?;
        ensure!(
            ready["commit"] == PREVIOUS_FIRMWARE && ready["delay"] == 1,
            "The device client started with an unexpected environment"
        );
        ensure!(
            !ready["inputs"]
                .as_array()
                .context("Missing installed input topics")?
                .contains(&json!("bounded_counter")),
            "The previous fixture already contains the new input"
        );

        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": json!({"DELAY_PUB_MSG": 37}).to_string()})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        device
            .command(&self.api, &user.token, BackendCommand::EnvUpdate.as_wire())
            .await?;
        let env_update = client.event("env_update").await?;
        ensure!(
            env_update["delay"] == 37
                && env_update["commit"] == PREVIOUS_FIRMWARE
                && client.installed("DELAY_PUB_MSG")? == "37",
            "EnvUpdate did not apply the new value while preserving the installed commit"
        );

        let path = format!("/units/{}", device.uuid);
        let row = Api::json(
            self.api
                .request(Method::PATCH, &path, Some(&user.token))
                .json(&json!({"target_commit": target})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            row["target_commit"] == target,
            "The target commit was not saved"
        );
        let update = client.event("update").await?;
        ensure!(
            update["commit"] == target
                && update["inputs"]
                    .as_array()
                    .context("Missing refreshed input topics")?
                    .contains(&json!("bounded_counter"))
                && client.installed("PU_COMMIT_VERSION")? == target
                && client.directory.path().join("unit.yml").is_file(),
            "The device client did not install the requested firmware and refresh its topics"
        );
        let token = device.token()?;
        let deadline = tokio::time::Instant::now() + Api::EVENT_TIMEOUT;
        loop {
            client.report_state().await?;
            let current = self.api.get(&path, Some(token)).await?;
            if current["current_commit_version"] == target
                && current["firmware_update_status"] == "Success"
            {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "The instance did not confirm the installed firmware"
            );
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        client.stop().await?;
        Ok(Outcome::Passed)
    }
}
