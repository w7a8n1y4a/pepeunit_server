use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode, header};
use serde_json::{Value, json};
use yaml_rust2::YamlLoader;

use super::{Cleanup, Run, client::Api, devices::Device};

impl Run {
    pub(super) async fn check_units(&self) -> Result<()> {
        let user = self.account('u').await?;
        let other = self.account('o').await?;
        let repo = self.universal(&user.token).await?;
        let name = self.name('x');
        let body = Self::unit_body(&repo, &name, "Public");
        let row = self.create("/units", &user.token, &body).await?;
        let uuid = Api::field(&row, "uuid")?;
        let path = format!("/units/{uuid}");
        ensure!(
            row["creator_uuid"] == user.uuid && row["repo_uuid"] == repo.uuid,
            "Unit references wrong resources"
        );
        Api::expect_error(
            self.api
                .request(Method::POST, "/units", Some(&user.token))
                .json(&body),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_NAME_NOT_UNIQUE",
        )
        .await?;
        let duplicate_name = self.create("/units", &other.token, &body).await?;
        ensure!(
            duplicate_name["uuid"] != uuid,
            "Unit names must be unique per creator"
        );
        let overview = self.api.get("/units/overview", Some(&user.token)).await?;
        ensure!(
            overview["total"] == 1
                && overview["memory_reporting"] == 0
                && overview["updates_available"] == 0
                && overview["offline"] == 0
                && overview["status_needs_attention"] == 0
                && overview["attention"] == json!([]),
            "Unit overview did not scope metrics to the signed-in user"
        );
        let firmware_filter = self
            .api
            .get(
                &format!("/units?creator_uuid={}&status=unknown&limit=1", user.uuid),
                Some(&user.token),
            )
            .await?;
        ensure!(
            firmware_filter["count"] == 1 && firmware_filter["units"][0]["uuid"] == uuid,
            "Firmware state filter must scope results before pagination"
        );
        ensure!(
            self.api.get(&path, Some(&other.token)).await?["name"] == name,
            "Unit summary cannot be read"
        );
        let documentation = self
            .api
            .get(&format!("{path}/firmware/documentation"), Some(&user.token))
            .await?;
        ensure!(
            documentation["repository_tag_uuid"] == repo.tag_uuid
                && !Api::field(&documentation, "revision")?.is_empty(),
            "Firmware documentation did not identify the selected version"
        );
        for token in [&other.token, &self.owner] {
            Api::expect_error(
                self.api
                    .request(Method::PATCH, &path, Some(token))
                    .json(&json!({"name": self.name('v')})),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
            Api::expect_error(
                self.api.request(Method::DELETE, &path, Some(token)),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
        }
        for (updates, code) in [
            (json!({"name": "bad unit"}), "UNIT_NAME_INVALID"),
            (
                json!({"target_firmware_asset": ""}),
                "GIT_REPO_ASSET_NOT_FOUND",
            ),
            (
                json!({"repository_tag_uuid": null}),
                "GIT_REPO_VERSION_MISSING",
            ),
        ] {
            let mut invalid = body.clone();
            invalid
                .as_object_mut()
                .context("Unit request")?
                .extend(updates.as_object().context("Invalid fixture")?.clone());
            Api::expect_error(
                self.api
                    .request(Method::POST, "/units", Some(&user.token))
                    .json(&invalid),
                StatusCode::UNPROCESSABLE_ENTITY,
                code,
            )
            .await?;
        }
        let installed = Device::dotenv(&self.api, &user.token, uuid).await?;
        ensure!(
            installed.get("PU_TAG_VERSION") == Some(&repo.tag)
                && installed
                    .get("PU_AUTH_TOKEN")
                    .is_some_and(|value| !value.is_empty()),
            "Invalid environment for the selected tag"
        );
        let device = Device::configure(&self.api, &user.token, &row).await?;
        device.topic("input", "update")?;
        Api::expect_error(
            self.api
                .request(
                    Method::GET,
                    &format!("/units/{uuid}/firmware/asset"),
                    Some(&user.token),
                )
                .query(&[
                    ("repository_tag_uuid", repo.tag_uuid.as_str()),
                    ("asset_name", "missing.zip"),
                ]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_ASSET_NOT_FOUND",
        )
        .await?;
        let env_path = format!("/units/{uuid}/env");
        let original = self.api.get(&env_path, Some(&user.token)).await?;
        ensure!(
            original["TEST_PROFILE"] == json!({"label": "station", "limits": [0, 100]}),
            "Manifest defaults are missing"
        );
        Api::expect_error(
            self.api.request(Method::GET, &env_path, Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let schema_path = format!("{env_path}/schema");
        let schema = self.api.get(&schema_path, Some(&user.token)).await?;
        let yaml = YamlLoader::load_from_str(Api::field(&schema, "env_yml")?)?;
        ensure!(
            yaml[0]["env"]["TEST_PROFILE"]["type"].as_str() == Some("object"),
            "Environment schema did not describe the selected tag"
        );
        Api::expect_error(
            self.api
                .request(Method::GET, &schema_path, Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let invalid =
            json!({"TEST_PROFILE": {"label": "station", "limits": [0, 100], "unknown_one": 42}});
        let problem: Value = Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": invalid.to_string()})),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await?
        .json()
        .await?;
        ensure!(
            problem["error_code"] == 385_118
                && problem["environment_issue"]
                    == json!({"path": ["TEST_PROFILE", "unknown_one"], "reason": "unknown"}),
            "Environment update did not identify the unknown nested field"
        );
        let profile = json!({"label": "a\"'\\\nβ", "limits": [2, 5]});
        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&user.token))
                .json(&json!({"env_json_string": json!({"TEST_PROFILE": profile}).to_string()})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            self.api.get(&env_path, Some(&user.token)).await?["TEST_PROFILE"] == profile,
            "The unit environment did not round-trip"
        );
        let editor = |token: &str| {
            self.api
                .request(Method::GET, &env_path, Some(token))
                .header(header::ACCEPT, "text/x-dotenv")
        };
        let edit = |token: &str| {
            self.api
                .request(Method::PATCH, &env_path, Some(token))
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        };
        for request in [editor(&other.token), edit(&other.token).body("bad")] {
            Api::expect_error(request, StatusCode::FORBIDDEN, "ACCESS_NOT_CREATOR").await?;
        }
        let response = Api::expect(editor(&user.token), StatusCode::OK).await?;
        ensure!(
            response
                .headers()
                .get(header::CONTENT_TYPE)
                .is_some_and(|v| v == "text/x-dotenv; charset=utf-8")
                && response
                    .headers()
                    .get(header::CACHE_CONTROL)
                    .is_some_and(|v| v == "private, no-store")
                && !response.headers().contains_key(header::CONTENT_DISPOSITION),
            "The .env template must be private editable text"
        );
        let draft = response.text().await?;
        ensure!(
            draft
                .lines()
                .any(|line| line.starts_with("TEST_PROFILE='{")),
            "The .env template omitted the nested profile"
        );
        Api::expect(edit(&user.token).body(draft), StatusCode::NO_CONTENT).await?;
        let invalid =
            "TEST_PROFILE='{\"label\":\"test\",\"limits\":[3,4]}'\nPU_SECRET_KEY=\"unfinished";
        let error: Value = Api::expect(
            edit(&user.token).body(invalid),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await?
        .json()
        .await?;
        ensure!(
            error["error_code"] == 385_118
                && error["environment_issue"]["reason"] == "syntax"
                && error["environment_issue"]["line"] == 2
                && error["environment_issue"]["path"] == json!(["PU_SECRET_KEY"])
                && !error.to_string().contains("unfinished"),
            "The .env parser must report the line without exposing a credential"
        );
        let invalid = "PU_MIN_LOG_LEVEL=Debug\nTEST_PROFILE={\"label\":\"test\",\"limits\":[3,4],\"unknown_one\":42}";
        let error: Value = Api::expect(
            edit(&user.token).body(invalid),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await?
        .json()
        .await?;
        let after = self.api.get(&env_path, Some(&user.token)).await?;
        ensure!(
            error["environment_issue"]
                == json!({"path":["TEST_PROFILE","unknown_one"],"reason":"unknown"})
                && after["TEST_PROFILE"] == profile
                && after["PU_MIN_LOG_LEVEL"] == original["PU_MIN_LOG_LEVEL"],
            "Invalid .env edits changed settings or lost the validation path"
        );
        Api::expect(
            edit(&user.token).body("# draft\r\n\r\nPU_MIN_LOG_LEVEL = Debug\r\n"),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let after = self.api.get(&env_path, Some(&user.token)).await?;
        ensure!(
            after["PU_MIN_LOG_LEVEL"] == "Debug" && after["TEST_PROFILE"] == profile,
            "The .env patch did not preserve omitted settings"
        );
        Api::expect(
            self.api.request(Method::DELETE, &path, Some(&user.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        self.cleanup.lock().expect("Test cleanup lock").retain(|record| {
            !matches!(record, Cleanup::Resource { path: tracked, token } if tracked == &path && token == &user.token)
        });
        Api::expect_error(
            self.api.request(Method::GET, &path, Some(&user.token)),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_NOT_FOUND",
        )
        .await?;
        Ok(())
    }
}
