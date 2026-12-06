use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use pepeunit_client::{PepeunitClient, RestartMode};
use reqwest::{Method, StatusCode, header::ACCEPT};
use serde_json::{Value, json};
use tokio::io::AsyncReadExt;

use crate::entities::devices::firmware::BackendCommand;

use super::{Outcome, Run, client::Api, devices::Device, mqtt::UnitConnection};

impl Run {
    pub(super) async fn check_firmware_release(&self) -> Result<Outcome> {
        let user = self.account('f').await?;
        let mut repo = self.universal(&user.token).await?;
        let target = repo.tag.clone();
        let target_tag_uuid = repo.tag_uuid.clone();
        let asset = repo.asset.clone();
        let tags = Api::json(
            self.api
                .request(
                    Method::GET,
                    &format!("/repo/tags/{}", repo.uuid),
                    Some(&user.token),
                )
                .query(&[
                    ("repo_branch", repo.branch.as_str()),
                    ("releases_only", "true"),
                    ("limit", "50"),
                ]),
            StatusCode::OK,
        )
        .await?;
        if let Some(original) = tags["tags"]
            .as_array()
            .context("Missing repository tags")?
            .iter()
            .find(|tag| {
                tag["tag_name"] != target && tag["asset_count"].as_u64().unwrap_or_default() > 0
            })
        {
            repo.take_tag(original)?;
            repo.asset = self.fixture_asset(&user.token, &repo).await?;
        }

        let row = self.unit(&user, &repo, "Private").await?;
        let device = Device::configure(&self.api, &user.token, &row).await?;
        let mut connection = UnitConnection::connect(&device.environment).await?;
        let update = device.topic("input", "update")?;
        connection.subscribe(&update).await?;
        device
            .update(&self.api, &connection, &repo.tag, &repo.tag)
            .await?;

        let env_path = format!("/units/env/{}", device.uuid);
        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": json!({"DELAY_PUB_MSG": 37}).to_string()})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let environment = Api::expect(
            self.api
                .request(Method::GET, &env_path, Some(device.token()?))
                .header(ACCEPT, "text/plain"),
            StatusCode::OK,
        )
        .await?
        .bytes()
        .await?;
        let directory = tempfile::tempdir()?;
        let env_file = directory.path().join(".env");
        tokio::fs::write(&env_file, environment).await?;
        let device_client = PepeunitClient::builder(env_file, directory.path().join("device.log"))
            .enable_rest()
            .restart_mode(RestartMode::EnvTopicsOnly)
            .console_log(false)
            .build()?;
        ensure!(
            device_client.settings().pu_tag_version == repo.tag,
            "The original tag is missing from the Unit environment"
        );

        let path = format!("/units/{}", device.uuid);
        let switches_tags = repo.tag != target;
        if switches_tags {
            let updated = Api::json(
                self.api
                    .request(Method::PATCH, &path, Some(&user.token))
                    .json(&json!({
                        "repository_tag_uuid": target_tag_uuid,
                        "target_firmware_asset": asset
                    })),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                updated["target_repository_tag_uuid"] == target_tag_uuid
                    && updated["current_repository_tag_uuid"]
                        == row["selected_repository_tag_uuid"],
                "Unexpected Unit tag UUIDs"
            );
        } else {
            device
                .command(&self.api, &user.token, BackendCommand::Update.as_wire())
                .await?;
        }
        let command = connection
            .expect_message(&update, |payload| {
                serde_json::from_slice::<Value>(payload).is_ok_and(|msg| {
                    msg["command"] == "Update"
                        && msg["pu_tag_version"] == target
                        && msg["asset_name"] == asset
                        && msg["asset_url"].is_string()
                })
            })
            .await?;
        let command: Value = serde_json::from_slice(&command)?;
        if switches_tags {
            device
                .update(&self.api, &connection, &repo.tag, &repo.tag)
                .await?;
        }
        let installing = self.api.get(&path, Some(device.token()?)).await?;
        ensure!(
            installing["firmware_update_status"] == "RequestSent"
                && installing["current_repository_tag_uuid"] == row["selected_repository_tag_uuid"],
            "The update must stay pending until the Rust client reports the installation"
        );
        let firmware = directory.path().join("firmware-download");
        device_client
            .download_update(Api::field(&command, "asset_url")?, &firmware)
            .await?;
        let mut signature = [0; 4];
        tokio::fs::File::open(&firmware)
            .await?
            .read_exact(&mut signature)
            .await?;
        ensure!(
            signature == *b"PK\x03\x04",
            "The universal fixture must publish a ZIP archive"
        );
        device_client
            .update_device_program(&firmware, Api::field(&command, "pu_tag_version")?)
            .await?;
        let installed = device_client.settings();
        ensure!(
            installed.pu_tag_version == target
                && installed.get("DELAY_PUB_MSG").and_then(Value::as_i64) == Some(37),
            "The Rust client did not install the requested tag with the saved Unit settings"
        );
        ensure!(
            directory.path().join("unit.yml").is_file()
                && device_client
                    .io_topics()
                    .input
                    .contains_key("bounded_counter"),
            "The Rust client did not unpack the release or refresh its topics"
        );
        let state_topic = device.topic("output", "state")?;
        let report = Bytes::from(serde_json::to_vec(
            &device_client.get_system_state().await?,
        )?);
        Api::wait(
            Api::EVENT_TIMEOUT,
            "The instance did not confirm the installed tag",
            || async {
                connection.publish(&state_topic, report.clone()).await?;
                self.api.get(&path, Some(device.token()?)).await
            },
            |row| {
                row["firmware_update_status"] == "Success"
                    && row["current_repository_tag_uuid"] == target_tag_uuid
            },
        )
        .await?;
        connection.disconnect().await?;
        Ok(Outcome::Passed)
    }
}
