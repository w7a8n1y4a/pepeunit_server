use anyhow::{Context, Result, ensure};
use pepeunit_client::{
    BaseInputTopic, MqttOptions, MqttTls, PepeunitClient, RestartMode, file_manager,
};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::{sync::mpsc, time::timeout};

use crate::entities::devices::firmware::BackendCommand;

use super::{
    Outcome, Run,
    client::Api,
    devices::{Device, PREVIOUS_FIRMWARE},
};

struct DeviceClient {
    client: PepeunitClient,
    events: mpsc::Receiver<(BaseInputTopic, DeviceSnapshot)>,
    directory: TempDir,
}

struct DeviceSnapshot {
    commit: String,
    delay: Option<i64>,
    has_bounded_counter: bool,
}

impl DeviceSnapshot {
    fn capture(client: &PepeunitClient) -> Self {
        let settings = client.settings();
        Self {
            commit: settings.pu_commit_version.clone(),
            delay: settings.get("DELAY_PUB_MSG").and_then(Value::as_i64),
            has_bounded_counter: client.io_topics().input.contains_key("bounded_counter"),
        }
    }
}

impl DeviceClient {
    async fn start(environment: &[u8]) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let env_path = directory.path().join(".env");
        tokio::fs::write(&env_path, environment).await?;
        let tls = if Api::enabled("PU_TEST_MQTT_TLS") {
            MqttTls::Required
        } else {
            MqttTls::Auto
        };
        let client = PepeunitClient::builder(env_path, directory.path().join("device.log"))
            .enable_mqtt(MqttOptions {
                tls,
                ..MqttOptions::default()
            })
            .restart_mode(RestartMode::EnvTopicsOnly)
            .console_log(false)
            .build()?;
        let (sender, events) = mpsc::channel(8);
        client.set_mqtt_input_handler(move |client, message| {
            let sender = sender.clone();
            async move {
                let topics = client.io_topics();
                let topic = topics
                    .input_name(&message.topic)
                    .and_then(BaseInputTopic::from_name);
                if let Some(topic @ (BaseInputTopic::EnvUpdate | BaseInputTopic::Update)) = topic {
                    sender
                        .try_send((topic, DeviceSnapshot::capture(&client)))
                        .map_err(|error| pepeunit_client::Error::Mqtt(error.to_string()))?;
                }
                Ok(())
            }
        })?;
        client
            .connect()
            .await
            .context("Connect the Pepeunit device client")?;
        Ok(Self {
            client,
            events,
            directory,
        })
    }

    async fn event(&mut self, expected: BaseInputTopic) -> Result<DeviceSnapshot> {
        let (topic, state) = timeout(Api::EVENT_TIMEOUT, self.events.recv())
            .await
            .with_context(|| format!("Device client did not report {}", expected.as_str()))?
            .context("Device client stopped while waiting for an update")?;
        ensure!(
            topic == expected,
            "Expected device client event {}, received {}",
            expected.as_str(),
            topic.as_str()
        );
        Ok(state)
    }

    async fn report_state(&self) -> Result<()> {
        ensure!(
            self.client.publish_state().await?,
            "The device client has no state output"
        );
        Ok(())
    }

    fn installed(&self, key: &str) -> Result<Value> {
        file_manager::read_env(self.directory.path().join(".env"))?
            .remove(key)
            .with_context(|| format!("Installed environment is missing {key}"))
    }

    async fn stop(self) -> Result<()> {
        self.client
            .disconnect()
            .await
            .context("Disconnect the device client")
    }
}

impl Run {
    pub(super) async fn check_firmware_client(&self) -> Result<Outcome> {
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
        let ready = DeviceSnapshot::capture(&client.client);
        ensure!(
            ready.commit == PREVIOUS_FIRMWARE && ready.delay == Some(1),
            "The device client started with an unexpected environment"
        );
        ensure!(
            !ready.has_bounded_counter,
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
        let env_update = client.event(BaseInputTopic::EnvUpdate).await?;
        ensure!(
            env_update.delay == Some(37)
                && env_update.commit == PREVIOUS_FIRMWARE
                && client.installed("DELAY_PUB_MSG")? == 37
                && client.installed("PU_COMMIT_VERSION")? == PREVIOUS_FIRMWARE,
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
        let update = client.event(BaseInputTopic::Update).await?;
        ensure!(
            update.commit == target
                && update.has_bounded_counter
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
