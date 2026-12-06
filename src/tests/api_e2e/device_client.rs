use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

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
        let original = tags["tags"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|tag| {
                tag["tag_name"] != target && tag["asset_count"].as_u64().unwrap_or_default() > 0
            })
            .context("Publish a second release with a Unit manifest on the test branch")?;
        repo.take_tag(original)?;
        repo.asset = self.fixture_asset(&user.token, &repo).await?;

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
        ensure!(
            Device::dotenv(&self.api, device.token()?, &device.uuid).await?["PU_TAG_VERSION"]
                == repo.tag,
            "The original tag is missing from the Unit environment"
        );

        let path = format!("/units/{}", device.uuid);
        let updated = Api::json(
            self.api.request(Method::PATCH, &path, Some(&user.token))
                .json(&json!({"repository_tag_uuid": target_tag_uuid, "target_firmware_asset": asset})),
            StatusCode::OK,
        ).await?;
        ensure!(
            updated["target_repository_tag_uuid"] == target_tag_uuid
                && updated["current_repository_tag_uuid"] == row["selected_repository_tag_uuid"],
            "Unexpected Unit tag UUIDs"
        );
        let command = connection
            .expect_message(&update, |payload| {
                serde_json::from_slice::<Value>(payload).is_ok_and(|msg| {
                    msg["pu_tag_version"] == target
                        && msg["asset_name"] == asset
                        && msg["asset_url"].is_string()
                })
            })
            .await?;
        let command: Value = serde_json::from_slice(&command)?;
        device
            .update(&self.api, &connection, &repo.tag, &repo.tag)
            .await?;
        let installing = self.api.get(&path, Some(device.token()?)).await?;
        ensure!(
            installing["firmware_update_status"] == "RequestSent"
                && installing["current_repository_tag_uuid"] == row["selected_repository_tag_uuid"],
            "A report from the previous tag must not confirm installation"
        );
        let firmware = Device::asset(device.token()?, Api::field(&command, "asset_url")?).await?;
        let mut zip = zip::ZipArchive::new(std::io::Cursor::new(firmware))?;
        ensure!(
            zip.by_name("unit.yml").is_ok(),
            "The release ZIP must contain unit.yml"
        );
        let downloaded = Device::dotenv(&self.api, device.token()?, &device.uuid).await?;
        ensure!(
            downloaded["PU_TAG_VERSION"] == target && downloaded["DELAY_PUB_MSG"] == "37",
            "The released tag did not keep saved Unit settings"
        );
        let selected = Device::configure(&self.api, &user.token, &row).await?;
        selected.topic("input", "bounded_counter")?;
        selected
            .update(&self.api, &connection, &target, &target)
            .await?;
        let row = self.api.get(&path, Some(device.token()?)).await?;
        ensure!(
            row["firmware_update_status"] == "Success",
            "The instance did not confirm the installed tag"
        );
        connection.disconnect().await?;
        Ok(Outcome::Passed)
    }
}
