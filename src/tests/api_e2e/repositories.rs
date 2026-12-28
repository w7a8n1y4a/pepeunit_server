use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Outcome, Run, client::Api};

impl Run {
    pub(super) async fn check_manifest(&self) -> Result<()> {
        let user = self.account('m').await?;
        const UNIT: &[u8] = include_bytes!("data/unit_manifest/unit.yml");
        let path = "/manifests/validate";
        for (name, document) in [
            ("unit.yml", UNIT),
            (
                "base_io.yml",
                include_bytes!("data/unit_manifest/base_io.yml").as_slice(),
            ),
            (
                "field_declarations.yml",
                include_bytes!("data/unit_manifest/field_declarations.yml").as_slice(),
            ),
            (
                "nested_fields.yml",
                include_bytes!("data/unit_manifest/nested_fields.yml").as_slice(),
            ),
        ] {
            for token in [Some(user.token.as_str())] {
                let errors = Api::json(
                    self.api
                        .upload(Method::POST, path, token, "file", name, document.to_vec())
                        .await?,
                    StatusCode::OK,
                )
                .await?;
                ensure!(
                    errors == json!([]),
                    "Valid document {name} failed manifest validation"
                );
            }
        }
        for (document, code) in [
            (
                b"contract_version: [".to_vec(),
                "GIT_REPO_UNIT_MANIFEST_INVALID",
            ),
            (
                b"contract_version: v1\ncontract_version: v1\n".to_vec(),
                "GIT_REPO_UNIT_MANIFEST_INVALID",
            ),
            (
                b"contract_version: future".to_vec(),
                "GIT_REPO_UNIT_MANIFEST_INVALID",
            ),
            (
                vec![b' '; 1024 * 1024 + 1],
                "GIT_REPO_UNIT_MANIFEST_TOO_LARGE",
            ),
        ] {
            let errors = Api::json(
                self.api
                    .upload(
                        Method::POST,
                        path,
                        Some(&user.token),
                        "file",
                        "unit.yml",
                        document,
                    )
                    .await?,
                StatusCode::OK,
            )
            .await?;
            ensure!(
                errors.as_array().is_some_and(|items| items.len() == 1)
                    && errors[0]["error_code"] == Api::error_codes()[code],
                "Unexpected manifest error for {code}"
            );
        }
        let readme = "/manifests/readme";
        let doc = Api::expect(
            self.api
                .upload(
                    Method::POST,
                    readme,
                    Some(&user.token),
                    "file",
                    "unit.yml",
                    UNIT.to_vec(),
                )
                .await?,
            StatusCode::OK,
        )
        .await?;
        ensure!(
            doc.headers()
                .get("content-type")
                .is_some_and(|value| value.as_bytes().starts_with(b"text/markdown")),
            "README is not Markdown"
        );
        let text = doc.text().await?;
        for part in [
            "# room-thermometer",
            "Platforms | esp32, esp32c3, linux-arm64, custom-platform-v2",
            "## Installation",
            "## Work algorithm",
            "## Environment\n\n| Name | Type | Default | Description |",
            "## Output\n\n| Topic | Type | QoS | Description |",
            "| `temperature` | `float` | `0` |",
        ] {
            ensure!(text.contains(part), "Generated README is missing {part}");
        }
        Api::expect_error(
            self.api
                .upload(
                    Method::POST,
                    readme,
                    None,
                    "file",
                    "unit.yml",
                    UNIT.to_vec(),
                )
                .await?,
            StatusCode::FORBIDDEN,
            "ACCESS_AGENT_TYPE_NOT_ALLOWED",
        )
        .await?;
        Ok(())
    }

    pub(super) async fn check_repositories(&self) -> Result<()> {
        let user = self.account('r').await?;
        for (setting, fallback, platform) in [
            (
                "PU_TEST_API_E2E_GITHUB_PUBLIC_REPO_URL",
                "https://github.com/w7a8n1y4a/github_unit_pub_test.git",
                "Github",
            ),
            (
                "PU_TEST_API_E2E_GITLAB_PUBLIC_REPO_URL",
                "https://git.pepemoss.com/pepe/pepeunit/units/gitlab_unit_pub_test.git",
                "Gitlab",
            ),
        ] {
            let url = Self::repository_url(setting, fallback);
            let repo = self.repo(&user.token, &url, platform, None).await?;
            let row = self
                .api
                .get(&format!("/repos/{}", repo.uuid), Some(&user.token))
                .await?;
            ensure!(
                row["platform"] == platform
                    && row["repository_url"] == url
                    && row["sync_error"].is_null()
                    && row["branches"].is_array(),
                "Invalid {platform} repository sync result"
            );
        }
        let repo = self.universal(&user.token).await?;
        let id = repo.uuid.as_str();
        let branch = repo.branch.as_str();
        let path = format!("/repos/{id}/tags");
        let read = |offset| {
            self.api
                .request(Method::GET, &path, Some(&user.token))
                .query(&[
                    ("repo_branch", branch),
                    ("releases_only", "true"),
                    ("limit", "1"),
                    ("offset", offset),
                ])
        };
        let first = Api::json(read("0"), StatusCode::OK).await?;
        let second = Api::json(read("1"), StatusCode::OK).await?;
        ensure!(
            first["count"] == second["count"]
                && first["tags"][0]["uuid"].is_string()
                && (first["count"] == 1
                    || second["tags"][0]["uuid"]
                        .as_str()
                        .is_some_and(|uuid| first["tags"][0]["uuid"] != uuid)),
            "Repository tag pagination is invalid"
        );
        let filtered = Api::json(
            read("0").query(&[("search_string", format!(" {} ", repo.tag.to_uppercase()))]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            filtered["tags"][0]["tag_name"]
                .as_str()
                .is_some_and(|tag| tag.to_uppercase().contains(&repo.tag.to_uppercase())),
            "Tag search did not match"
        );
        let page = Api::json(
            self.api
                .request(Method::GET, "/repos", Some(&user.token))
                .query(&[("uuids", id), ("limit", "1"), ("offset", "1")]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            page["count"] == 1 && page["repos"] == json!([]),
            "Repository filter ran after pagination"
        );
        Api::expect_error(
            self.api
                .request(Method::GET, &path, None)
                .query(&[("repo_branch", branch)]),
            StatusCode::FORBIDDEN,
            "ACCESS_AGENT_TYPE_NOT_ALLOWED",
        )
        .await?;
        Api::expect_error(
            self.api
                .request(Method::GET, &path, Some(&user.token))
                .query(&[("repo_branch", "missing-e2e")]),
            StatusCode::UNPROCESSABLE_ENTITY,
            "GIT_REPO_BRANCH_NOT_FOUND",
        )
        .await?;
        Ok(())
    }

    pub(super) async fn check_private_repository(&self) -> Result<Outcome> {
        let Ok(specs) = std::env::var("PU_TEST_API_E2E_PRIVATE_REPO_JSON") else {
            return Ok(Outcome::Skipped(
                "private repository credentials are not configured",
            ));
        };
        if specs.trim().is_empty() {
            return Ok(Outcome::Skipped(
                "private repository credentials are not configured",
            ));
        }
        let mut specs: Value =
            serde_json::from_str(&specs).context("Read private repository fixture")?;
        if let Some(encoded) = specs.as_str() {
            specs = serde_json::from_str(encoded).context("Read private repository fixture")?;
        }
        let repositories = specs["data"]
            .as_array()
            .filter(|list| !list.is_empty())
            .context("Provide private Git fixtures")?;
        let user = self.account('p').await?;
        let other = self.account('o').await?;
        for spec in repositories {
            let platform = Api::field(spec, "platform")?;
            ensure!(
                matches!(platform, "Github" | "Gitlab"),
                "Unsupported private repository platform"
            );
            let url = Api::field(spec, "link")?;
            let credentials = json!({"username": Api::field(spec, "username")?, "pat_token": Api::field(spec, "pat_token")?});
            let repo = self
                .repo(&user.token, url, platform, Some(&credentials))
                .await
                .with_context(|| {
                    format!("Register and synchronize the private {platform} fixture")
                })?;
            Api::expect_error(
                self.api
                    .request(Method::GET, &format!("/repos/{}", repo.uuid), None),
                StatusCode::FORBIDDEN,
                "ACCESS_AGENT_TYPE_NOT_ALLOWED",
            )
            .await?;
            if repo.created {
                self.save_repo_credentials(&user.token, &repo.uuid, &credentials)
                    .await?;
            }
            let read = format!("/repos/{}/credentials", repo.uuid);
            let saved = self.api.get(&read, Some(&user.token)).await?;
            ensure!(
                saved["status"] == "Valid",
                "Expected status Valid for the configured {platform} credentials"
            );
            ensure!(
                saved["credentials"] == credentials,
                "Stored {platform} credentials differ from the submitted credentials"
            );
            let foreign = self.api.get(&read, Some(&other.token)).await?;
            ensure!(
                foreign.is_null(),
                "Repository credentials are visible to another user"
            );
            let sync = format!("/repos/{}/sync", repo.uuid);
            Api::expect_error(
                self.api.request(Method::POST, &sync, Some(&other.token)),
                StatusCode::FORBIDDEN,
                "ACCESS_NO_PLATFORM_CREDENTIALS",
            )
            .await?;
            if repo.created {
                self.save_repo_credentials(&other.token, &repo.uuid, &credentials)
                    .await?;
                ensure!(
                    self.api.get(&read, Some(&other.token)).await?["status"] == "Valid",
                    "Expected status Valid for the second test user's {platform} credentials"
                );
                self.save_repo_credentials(
                    &other.token,
                    &repo.uuid,
                    &json!({
                        "username": credentials["username"],
                        "pat_token": "invalid-api-e2e",
                    }),
                )
                .await?;
                let rejected = self.api.get(&read, Some(&other.token)).await?;
                ensure!(
                    rejected["status"] == "Error",
                    "Expected status Error for invalid {platform} credentials"
                );
                Api::expect_error(
                    self.api.request(Method::POST, &sync, Some(&other.token)),
                    StatusCode::FORBIDDEN,
                    "ACCESS_PLATFORM_CREDENTIALS_STATUS",
                )
                .await?;
                ensure!(
                    self.api.get(&read, Some(&user.token)).await? == saved,
                    "Replacing the second user's {platform} credentials changed the first user's credentials"
                );
            }
        }
        Ok(Outcome::Passed)
    }
}
