use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Run, client::Api, devices::Device, mqtt::UnitConnection};

impl Run {
    pub(super) async fn check_fleet(&self) -> Result<()> {
        let user = self.account('f').await?;
        let admin = self.admin().await?;
        let repo = self.universal(&user.token).await?;
        let asset = &repo.asset;
        let mut devices = Vec::new();
        for name in [self.name('f'), self.name('v')] {
            let mut body = Self::unit_body(&repo, &name, "Private");
            body["is_auto_update_unit"] = json!(true);
            body["target_firmware_asset"] = json!(asset);
            let row = self.create("/units", &user.token, &body).await?;
            let device = Device::configure(&self.api, &user.token, &row).await?;
            let selected = Api::json(
                self.api.request(
                    Method::GET,
                    &format!("/units/{}/firmware", device.uuid),
                    Some(&user.token),
                ),
                StatusCode::OK,
            )
            .await?;
            let tag_name = Api::field(&selected, "tag_name")?.to_owned();
            let connection = UnitConnection::connect(&device.environment).await?;
            let update = device.topic("input", "update")?;
            connection.subscribe(&update).await?;
            device
                .update(&self.api, &connection, "previous", "previous")
                .await?;
            devices.push((device, connection, update, tag_name));
        }
        Api::expect(
            self.api
                .request(Method::POST, "/units/firmware/update", Some(&admin.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        for (device, mut connection, update, tag_name) in devices {
            self.receive_after(
                &mut connection,
                &update,
                || async { Ok(()) },
                |payload| {
                    serde_json::from_slice::<Value>(payload).is_ok_and(|message| {
                        message["pu_tag_version"] == tag_name
                            && message["asset_name"] == *asset
                            && message["asset_url"].is_string()
                    })
                },
            )
            .await?;
            ensure!(
                Device::dotenv(&self.api, &user.token, &device.uuid)
                    .await?
                    .get("PU_TAG_VERSION")
                    == Some(&tag_name),
                "Fleet selected the wrong tag"
            );
            device
                .update(&self.api, &connection, &tag_name, &tag_name)
                .await?;
            connection.disconnect().await?;
        }
        Ok(())
    }

    pub(super) async fn fixture_asset(
        &self,
        token: &str,
        repo: &super::client::Repo,
    ) -> Result<String> {
        let path = format!("/repos/{}/assets", repo.uuid);
        let assets = Api::json(
            self.api.request(Method::GET, &path, Some(token)).query(&[
                ("repo_branch", &repo.branch),
                ("repository_tag_uuid", &repo.tag_uuid),
            ]),
            StatusCode::OK,
        )
        .await?;
        Ok(assets[0]
            .as_str()
            .context("Publish a release asset for the test tag")?
            .to_owned())
    }

    pub(super) async fn check_firmware_asset(&self) -> Result<super::Outcome> {
        let raw = std::env::var("PU_TEST_API_E2E_ASSET_REPO_JSON").unwrap_or_default();
        if raw.trim().is_empty() {
            return Ok(super::Outcome::Skipped(
                "firmware asset fixture is not configured",
            ));
        }
        let spec: Value = serde_json::from_str(&raw).context("Read firmware asset fixture")?;
        let spec: Value = match spec.as_str() {
            Some(encoded) => {
                serde_json::from_str(encoded).context("Read firmware asset fixture")?
            }
            None => spec,
        };
        let user = self.account('c').await?;
        let mut repo = self
            .repo(
                &user.token,
                Api::field(&spec, "url")?,
                Api::field(&spec, "git_platform")?,
                None,
            )
            .await?;
        let tag_name = Api::field(&spec, "tag")?;
        repo.branch = Api::field(&spec, "branch")?.to_owned();
        let tags = Api::json(
            self.api
                .request(
                    Method::GET,
                    &format!("/repos/{}/tags", repo.uuid),
                    Some(&user.token),
                )
                .query(&[
                    ("repo_branch", repo.branch.as_str()),
                    ("search_string", tag_name),
                ]),
            StatusCode::OK,
        )
        .await?;
        let tag = tags["tags"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|tag| tag["tag_name"] == tag_name)
            .context("Missing configured test tag")?;
        repo.take_tag(tag)?;
        let asset = Api::field(&spec, "asset")?;
        let assets = Api::json(
            self.api
                .request(
                    Method::GET,
                    &format!("/repos/{}/assets", repo.uuid),
                    Some(&user.token),
                )
                .query(&[
                    ("repo_branch", repo.branch.as_str()),
                    ("repository_tag_uuid", &repo.tag_uuid),
                ]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            assets
                .as_array()
                .is_some_and(|values| values.contains(&json!(asset))),
            "The release asset is missing"
        );
        let mut body = Self::unit_body(&repo, &self.name('c'), "Private");
        body["target_firmware_asset"] = json!("missing-asset");
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_ASSET_NOT_FOUND",
        )
        .await?;
        body["target_firmware_asset"] = json!(asset);
        body["repository_tag_uuid"] = json!(uuid::Uuid::new_v4());
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_TAG_NOT_FOUND",
        )
        .await?;
        body["repository_tag_uuid"] = json!(repo.tag_uuid);
        let unit = self.create("/units", &user.token, &body).await?;
        ensure!(
            unit["target_firmware_asset"] == asset,
            "Unit stored the wrong asset"
        );
        let uuid = Api::field(&unit, "uuid")?;
        let env_path = format!("/units/{uuid}/env");
        let required = spec["required_env"]
            .as_object()
            .context("Missing required_env in asset fixture")?;
        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": serde_json::to_string(required)?})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            Device::dotenv(&self.api, &user.token, uuid)
                .await?
                .get("PU_TAG_VERSION")
                == Some(&repo.tag),
            "Firmware environment has the wrong tag"
        );
        let device = Device::configure(&self.api, &user.token, &unit).await?;
        let mut connection = UnitConnection::connect(&device.environment).await?;
        let update = device.topic("input", "update")?;
        connection.subscribe(&update).await?;
        device
            .request_firmware_update(&self.api, &user.token)
            .await?;
        let command = connection
            .expect_message(&update, |data| {
                serde_json::from_slice::<Value>(data).is_ok_and(|value| {
                    value["command"] == "Update"
                        && value["pu_tag_version"] == repo.tag
                        && value["asset_name"] == asset
                        && value["asset_url"].is_string()
                        && value.as_object().is_some_and(|object| object.len() == 4)
                })
            })
            .await?;
        let command: Value = serde_json::from_slice(&command)?;
        ensure!(
            !Device::asset(device.token()?, Api::field(&command, "asset_url")?)
                .await?
                .is_empty(),
            "Firmware asset is empty"
        );
        connection.disconnect().await?;
        Ok(super::Outcome::Passed)
    }
}
