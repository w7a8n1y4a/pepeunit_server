use std::time::Duration;

use crate::interface_adapters::outbound::documents::account_archive::AccountDocuments;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use reqwest::{Method, RequestBuilder, StatusCode, header, multipart};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    Cleanup, Run,
    client::{Account, Api},
    devices::Device,
    mqtt::UnitConnection,
};

const SETTINGS: &str = "/notifications/settings";
const EXPORT: &str = "/account/export";
const IMPORT: &str = "/account/import";
const STORAGE: &str = "dGVzdC12YWx1ZQ==";

struct Archive {
    bytes: Bytes,
    filename: String,
    key: String,
}

impl Archive {
    fn request(&self, api: &Api, token: Option<&str>, key: Option<&str>) -> RequestBuilder {
        let file = multipart::Part::stream(self.bytes.clone()).file_name(self.filename.clone());
        let mut form = multipart::Form::new().part("file", file);
        if let Some(key) = key {
            form = form.text("key", key.to_owned());
        }
        api.request(Method::POST, IMPORT, token).multipart(form)
    }

    async fn submit(&self, api: &Api, target: &Account, key: &str) -> Result<Uuid> {
        let task = Api::json(
            self.request(api, Some(&target.token), Some(key)),
            StatusCode::ACCEPTED,
        )
        .await?;
        ensure!(
            !task.to_string().contains(key),
            "Import acknowledgement exposed the key"
        );
        Ok(Uuid::parse_str(Api::field(&task, "task_uuid")?)?)
    }
}

fn table(notice: &Value) -> &str {
    notice["table_text"].as_str().unwrap_or_default()
}

impl Run {
    async fn transfer_notices(&self, user: &Account, kind: &str) -> Result<Vec<Value>> {
        let page = Api::json(
            self.api
                .request(Method::GET, "/notifications", Some(&user.token))
                .query(&[("type", kind), ("limit", "10")]),
            StatusCode::OK,
        )
        .await?;
        let rows = page["notifications"]
            .as_array()
            .context("Missing account notifications")?;
        ensure!(
            page["count"] == rows.len() as u64,
            "Too many account transfer notifications"
        );
        ensure!(
            rows.iter()
                .all(|row| row["user_uuid"] == user.uuid && row["type"] == kind),
            "Account transfer notification returned for a different recipient or operation"
        );
        Ok(rows.clone())
    }

    async fn export_archive(&self, user: &Account, other: &Account) -> Result<Archive> {
        let previous = self.transfer_notices(user, "ExportAccount").await?;
        let response = Api::expect(
            self.api.request(Method::POST, EXPORT, Some(&user.token)),
            StatusCode::OK,
        )
        .await?;
        let headers = response.headers();
        ensure!(
            headers
                .get(header::CACHE_CONTROL)
                .is_some_and(|v| v == "no-store")
                && headers
                    .get(header::CONTENT_TYPE)
                    .is_some_and(|v| v == "application/pkcs7-mime"),
            "The account archive was cacheable or had an unexpected media type"
        );
        let filename = headers
            .get(header::CONTENT_DISPOSITION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("attachment; filename=\""))
            .and_then(|v| v.strip_suffix('"'))
            .context("Missing account archive filename")?
            .to_owned();
        let task = filename
            .strip_prefix("pepeunit-")
            .and_then(|v| v.strip_suffix(".tar.gz.cms"))
            .context("Unexpected account archive extension")?;
        ensure!(
            Uuid::parse_str(task).is_ok(),
            "Archive filename must identify the export operation"
        );
        let bytes = response.bytes().await?;
        ensure!(
            bytes.first() == Some(&0x30) && bytes.len() <= 10 * 1024 * 1024,
            "Expected a bounded binary CMS archive"
        );
        let rows = Api::wait(
            Api::EVENT_TIMEOUT,
            "Missing export notification",
            || self.transfer_notices(user, "ExportAccount"),
            |rows| rows.len() > previous.len(),
        )
        .await?;
        ensure!(
            rows.len() == previous.len() + 1 && previous.iter().all(|old| rows.contains(old)),
            "Expected one new report per export"
        );
        let secret = rows
            .iter()
            .find(|row| previous.iter().all(|old| old["uuid"] != row["uuid"]))
            .context("Missing new export report")?;
        let mut lines = table(secret)
            .lines()
            .filter_map(|line| Some(line.strip_prefix('|')?.strip_suffix('|')?.trim()));
        ensure!(
            secret["small_text"] == "ExportAccount: Success"
                && lines.next() == Some("Export Account"),
            "Expected the standard export success notification"
        );
        let mut field = |name: &str| {
            lines
                .next()
                .and_then(|line| line.split_once('|'))
                .filter(|(label, _)| label.trim() == name)
                .map(|(_, value)| value.trim())
                .with_context(|| format!("Missing export report field {name}"))
        };
        ensure!(field("Status")? == "Success", "Export did not succeed");
        for time in ["Started", "Finished"] {
            chrono::NaiveDateTime::parse_from_str(field(time)?, "%Y-%m-%d %H:%M:%S")?;
        }
        let key = field("Result")?;
        ensure!(
            lines.next().is_none()
                && key.len() == 64
                && key.bytes().all(|b| b.is_ascii_hexdigit())
                && secret["big_text"].is_null()
                && secret.to_string().matches(key).count() == 1
                && !secret.to_string().contains(&filename),
            "Expected one complete export key in the private notification's Result row"
        );
        ensure!(
            rows.iter()
                .filter(|row| row.to_string().contains(key))
                .count()
                == 1
                && self
                    .transfer_notices(other, "ExportAccount")
                    .await?
                    .is_empty(),
            "The key escaped its private notification"
        );
        let detail = format!("/notifications/{}", Api::field(secret, "uuid")?);
        for token in [&other.token, &self.owner] {
            Api::expect_error(
                self.api.request(Method::GET, &detail, Some(token)),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
        }
        Ok(Archive {
            bytes,
            filename,
            key: key.to_owned(),
        })
    }

    async fn import_archive(
        &self,
        source: &Account,
        target: &Account,
        archive: &Archive,
    ) -> Result<()> {
        let target_path = format!("/users/{}", target.uuid);
        let before = self.api.get(SETTINGS, Some(&target.token)).await?;
        Api::expect(
            archive.request(&self.api, None, None),
            StatusCode::FORBIDDEN,
        )
        .await?;
        for key in [None, Some("not-hex")] {
            Api::expect_error(
                archive.request(&self.api, Some(&target.token), key),
                StatusCode::UNPROCESSABLE_ENTITY,
                "ACCOUNT_ARCHIVE_INVALID",
            )
            .await?;
        }
        ensure!(
            self.transfer_notices(target, "ImportAccount")
                .await?
                .is_empty(),
            "Invalid form started an import"
        );
        let mut wrong = archive.key.clone();
        let changed = if wrong.starts_with('0') { "1" } else { "0" };
        wrong.replace_range(..1, changed);
        let failed_task = archive.submit(&self.api, target, &wrong).await?;
        let errors = Api::wait(
            Api::EVENT_TIMEOUT,
            "Missing import decryption error",
            || self.transfer_notices(target, "ImportAccount"),
            |rows| rows.iter().any(|row| table(row).contains("Error")),
        )
        .await?;
        let failure = errors
            .iter()
            .find(|row| table(row).contains("Error"))
            .context("Missing import error")?;
        ensure!(
            errors.len() == 1
                && failure["small_text"] == "ImportAccount: Error"
                && table(failure).contains("decryption")
                && !failure.to_string().contains(&wrong),
            "The incorrect-key report did not explain decryption failure safely"
        );
        let mut snapshot = AccountDocuments::decode(&archive.bytes, &archive.key)?;
        let repo = snapshot
            .repositories
            .first_mut()
            .context("Missing repository in archive")?;
        let url = repo.url.clone();
        let missing = self.name('t');
        repo.tags
            .first_mut()
            .context("Missing tag in archive")?
            .name = missing.clone();
        let encrypted = AccountDocuments::encode(&snapshot)?;
        let outdated = Archive {
            bytes: encrypted.file.into(),
            key: encrypted.key,
            filename: archive.filename.clone(),
        };
        outdated.submit(&self.api, target, &outdated.key).await?;
        let is_repo_failure =
            |row: &Value| row["uuid"] != failure["uuid"] && table(row).contains("Error");
        let notices = Api::wait(
            Duration::from_secs(120),
            "Missing failed repository report",
            || self.transfer_notices(target, "ImportAccount"),
            |rows| rows.iter().any(is_repo_failure),
        )
        .await?;
        let repo_error = notices
            .iter()
            .find(|row| is_repo_failure(row))
            .context("No repository error")?;
        let result: String = table(repo_error)
            .lines()
            .filter_map(|line| line.split('|').nth(2))
            .flat_map(str::split_whitespace)
            .collect();
        ensure!(
            notices.len() == 2
                && repo_error["small_text"] == "ImportAccount: Error"
                && table(repo_error).contains("Result")
                && result.contains(&url)
                && result.contains(&missing)
                && result.contains("nolongeravailable")
                && !repo_error.to_string().contains(&outdated.key),
            "The failed import must identify the repository, missing tag and cause without the key"
        );
        ensure!(
            self.api.get(&target_path, Some(&target.token)).await?["login"] == target.login
                && self.api.get(SETTINGS, Some(&target.token)).await? == before
                && self.api.get("/units/overview", Some(&target.token)).await?["total"] == 0,
            "A failed import changed the destination account"
        );
        let source_path = format!("/users/{}", source.uuid);
        let task = archive.submit(&self.api, target, &archive.key).await?;
        ensure!(
            task != failed_task,
            "A retry reused the failed import operation"
        );
        let rows = Api::wait(
            Duration::from_secs(120),
            "Missing final import report",
            || self.transfer_notices(target, "ImportAccount"),
            |rows| {
                rows.iter().any(|row| {
                    row["uuid"] != failure["uuid"]
                        && row["uuid"] != repo_error["uuid"]
                        && (table(row).contains("Updated repositories")
                            || table(row).contains("Error"))
                })
            },
        )
        .await?;
        let success = rows
            .iter()
            .find(|row| table(row).contains("Updated repositories"))
            .context("The valid archive failed to import")?;
        let report = table(success);
        let total = |name: &str| {
            report.lines().find_map(|line| {
                let mut cells = line.split('|').skip(1).map(str::trim);
                if cells.next()? != name {
                    return None;
                }
                cells.next()?.parse::<u64>().ok()
            })
        };
        ensure!(
            rows.len() == 3
                && total("Updated repositories") == Some(1)
                && total("Added repositories") == Some(0)
                && total("Units") == Some(1)
                && total("UnitIO").is_some_and(|n| n > 0)
                && total("Internal links") == Some(0)
                && total("Dashboards") == Some(u64::from(self.feature("pu_ff_datapipe_enable"))),
            "Unexpected account restoration counters"
        );
        ensure!(
            rows.iter()
                .all(|row| !row.to_string().contains(&archive.key)),
            "A destination notification exposed the archive key"
        );
        let detail = format!("/notifications/{}", Api::field(success, "uuid")?);
        Api::expect_error(
            self.api.request(Method::GET, &detail, Some(&source.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let profile = self.api.get(&target_path, Some(&target.token)).await?;
        let original = self.api.get(&source_path, Some(&source.token)).await?;
        ensure!(
            source.key.hash != target.key.hash
                && profile["login"] == source.login
                && profile["font"] == "roboto"
                && profile["uuid"] == target.uuid
                && profile["public_key"] == target.key.public_key
                && profile["hash_public_key"] == target.key.hash
                && profile["role"] == "User"
                && original["login"] == source.login
                && original["uuid"] == source.uuid
                && original["public_key"] == source.key.public_key
                && original["hash_public_key"] == source.key.hash,
            "Import must copy the login and preserve both accounts' identities"
        );
        let settings = self.api.get(SETTINGS, Some(&target.token)).await?;
        ensure!(
            settings["user_uuid"] == target.uuid
                && settings["scheduled_notification_time"] == "03:17"
                && settings["is_scheduled_alert_enable"] == false,
            "Notification settings were not restored"
        );
        Ok(())
    }

    async fn environment_file(&self, path: &str, token: &str) -> Result<Bytes> {
        let request = self
            .api
            .request(Method::GET, path, Some(token))
            .header(header::ACCEPT, "text/plain");
        Ok(Api::expect(request, StatusCode::OK).await?.bytes().await?)
    }

    async fn check_environment_handover(
        &self,
        source: &Account,
        target: &Account,
        old: &Device,
        new: &Device,
    ) -> Result<()> {
        let unit = format!("/units/{}", old.uuid);
        let env = format!("{unit}/env");
        let path = format!("{env}/override");
        let normal = self.environment_file(&env, &source.token).await?;
        let replacement = self
            .environment_file(&format!("/units/{}/env", new.uuid), &target.token)
            .await?;
        ensure!(
            normal != replacement,
            "Imported Unit still uses the source environment"
        );
        let upload = |token: &str| {
            self.api
                .request(Method::POST, &path, Some(token))
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(replacement.clone())
        };
        let other_version = std::str::from_utf8(&replacement)?
            .lines()
            .map(|line| {
                if line.starts_with("PU_TAG_VERSION=") {
                    "PU_TAG_VERSION=wrong-override-version"
                } else {
                    line
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        let wrong_version = || {
            self.api
                .request(Method::POST, &path, Some(&source.token))
                .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
                .body(other_version.clone())
        };
        Api::expect_error(
            self.api
                .request(Method::POST, &path, Some(&source.token))
                .body("PU_DOMAIN=missing.example\n"),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_ENV_OVERRIDE_INVALID",
        )
        .await?;
        Api::expect_error(
            wrong_version(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_ENV_OVERRIDE_INVALID",
        )
        .await?;
        ensure!(
            self.api.get(&unit, Some(&source.token)).await?["has_env_override"] == false
                && self.environment_file(&env, old.token()?).await? == normal,
            "Rejected version created a one-time environment or changed the installation file"
        );
        Api::expect_error(
            upload(&target.token),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        Api::expect(upload(&source.token), StatusCode::NO_CONTENT).await?;
        ensure!(
            self.api.get(&unit, Some(&source.token)).await?["has_env_override"] == true
                && self
                    .api
                    .get(&unit, Some(&target.token))
                    .await?
                    .get("has_env_override")
                    .is_none(),
            "One-time environment state should be visible only to the Unit creator"
        );
        Api::expect_error(
            self.api.request(Method::DELETE, &path, Some(&target.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        Api::expect(
            self.api.request(Method::DELETE, &path, Some(&source.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        ensure!(
            self.environment_file(&env, old.token()?).await? == normal,
            "Cancelled override reached the device"
        );
        Api::expect(upload(&source.token), StatusCode::NO_CONTENT).await?;
        Api::expect_error(
            wrong_version(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "UNIT_ENV_OVERRIDE_INVALID",
        )
        .await?;
        ensure!(
            self.environment_file(&env, &source.token).await? == normal,
            "Creator download consumed the pending environment"
        );
        let mut connection = UnitConnection::connect(&old.environment).await?;
        let topic = old.topic("input", "env_update")?;
        connection.subscribe(&topic).await?;
        Api::expect(
            self.api
                .request(
                    Method::POST,
                    &format!("/unit-io/{}/messages", topic.uuid),
                    Some(&source.token),
                )
                .json(&json!({"state":r#"{"command":"EnvUpdate"}"#})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        connection
            .expect_message(&topic, |payload| {
                serde_json::from_slice::<Value>(payload)
                    .is_ok_and(|msg| msg["command"] == "EnvUpdate")
            })
            .await?;
        let request = self.api.request(Method::GET, &env, Some(old.token()?));
        let received = Api::expect(request, StatusCode::OK).await?.bytes().await?;
        ensure!(
            received == replacement
                && self.environment_file(&env, old.token()?).await? == normal
                && self.api.get(&unit, Some(&source.token)).await?["has_env_override"] == false,
            "The original device did not receive the exact target file once"
        );
        connection.disconnect().await?;

        let connection = UnitConnection::connect(&new.environment).await?;
        let state = new.topic("output", "state")?;
        let report = Bytes::from(serde_json::to_vec(&json!({
            "pu_tag_version":new.environment["PU_TAG_VERSION"], "time":{"uptime":1010}
        }))?);
        let path = format!("/units/{}", new.uuid);
        Api::wait(
            Api::EVENT_TIMEOUT,
            "The destination did not accept the first device report",
            || async {
                connection.publish(&state, report.clone()).await?;
                self.api.get(&path, Some(&target.token)).await
            },
            |row| row["unit_state"]["time"]["uptime"] == 1010,
        )
        .await?;
        connection.disconnect().await?;
        ensure!(
            self.api.get(&unit, Some(&source.token)).await?["unit_state"]["time"]["uptime"] == 1000,
            "A target report changed the original Unit"
        );
        Ok(())
    }

    pub(super) async fn check_account_migration(&self) -> Result<()> {
        let source = self.account('s').await?;
        Api::json(
            self.api
                .request(
                    Method::PATCH,
                    &format!("/users/{}", source.uuid),
                    Some(&source.token),
                )
                .json(&json!({"font":"roboto"})),
            StatusCode::OK,
        )
        .await?;
        let repo = self.universal(&source.token).await?;
        let unit = self.unit(&source, &repo, "Private").await?;
        let source_id = Api::field(&unit, "uuid")?;
        let env_path = format!("/units/{source_id}/env");
        let custom = json!({"label":"transfer","limits":[2,5]});
        Api::expect(
            self.api
                .request(Method::PATCH, &env_path, Some(&source.token))
                .json(&json!({"env_json_string":json!({"TEST_PROFILE":custom}).to_string()})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        Api::json(self.api.request(Method::PATCH,SETTINGS,Some(&source.token))
            .json(&json!({"scheduled_notification_time":"03:17","is_scheduled_alert_enable":false})),StatusCode::OK).await?;
        let old = Device::configure(&self.api, &source.token, &unit).await?;
        let connection = UnitConnection::connect(&old.environment).await?;
        old.update(&self.api, &connection, &repo.tag, &repo.tag)
            .await?;
        connection.disconnect().await?;
        let input = old.topic("input", "binary_input")?;
        Api::json(
            self.api
                .request(
                    Method::PATCH,
                    &format!("/unit-io/{}/state", input.uuid),
                    Some(&source.token),
                )
                .json(&json!({"state":STORAGE})),
            StatusCode::OK,
        )
        .await?;
        Api::expect(
            self.api
                .request(
                    Method::PUT,
                    &format!("/units/{source_id}/storage"),
                    Some(old.token()?),
                )
                .json(&json!({"state":STORAGE})),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let dashboard = if self.feature("pu_ff_datapipe_enable") {
            let board = self
                .create(
                    "/dashboards",
                    &source.token,
                    &json!({"name":self.name('b')}),
                )
                .await?;
            let path = format!("/dashboards/{}", Api::field(&board, "uuid")?);
            let output = old.topic("output", "output_counter")?;
            Some(Api::json(self.api.request(Method::PUT,&path,Some(&source.token))
                .json(&json!({"name":board["name"],"revision":board["revision"],"time_range_seconds":3600,"refresh_seconds":30,
                    "tiles":[{"uuid":Uuid::new_v4(),"title":"Counter","type":"table","x":0,"y":0,"w":8,"h":4,
                        "sources":[{"unit_io_uuid":output.uuid,"last_only":true}]}]})),StatusCode::OK).await?)
        } else {
            None
        };

        let target = self.account('t').await?;
        for token in [None, Some(old.token()?)] {
            Api::expect(
                self.api.request(Method::POST, EXPORT, token),
                StatusCode::FORBIDDEN,
            )
            .await?;
        }
        let previous_key = self.export_archive(&source, &target).await?.key;
        let archive = self.export_archive(&source, &target).await?;
        ensure!(
            archive.key != previous_key,
            "Repeated export reused the previous key"
        );
        self.import_archive(&source, &target, &archive).await?;
        let units = self
            .api
            .get(
                &format!("/units?creator_uuid={}&limit=1", target.uuid),
                Some(&target.token),
            )
            .await?;
        let new_id = Api::field(&units["units"][0], "uuid")?;
        let path = format!("/units/{new_id}");
        self.track(Cleanup::Resource {
            path: path.clone(),
            token: target.token.clone(),
        });
        let restored = self.api.get(&path, Some(&target.token)).await?;
        ensure!(
            units["count"] == 1
                && new_id != source_id
                && restored["name"] == unit["name"]
                && restored["creator_uuid"] == target.uuid
                && restored["selected_repository_tag_uuid"] == repo.tag_uuid
                && restored["target_firmware_asset"] == repo.asset
                && restored["unit_state"]["time"]["uptime"] == 1000,
            "The new Unit lost its owner, revision, release artifact or telemetry"
        );
        let new = Device::configure(&self.api, &target.token, &restored).await?;
        ensure!(
            new.token()? != old.token()?
                && new.environment["TEST_PROFILE"] == custom
                && ["PU_SECRET_KEY", "PU_ENCRYPT_KEY"]
                    .iter()
                    .all(|field| old.environment[*field].is_string()
                        && old.environment[*field] == new.environment[*field]),
            "Restored Unit did not rotate its token while preserving its keys and settings"
        );
        let pin = new.topic("input", "binary_input")?;
        ensure!(
            pin.uuid != input.uuid
                && self
                    .api
                    .get(&format!("/unit-io/{}", pin.uuid), Some(&target.token))
                    .await?["state"]
                    == STORAGE
                && self
                    .api
                    .get(&format!("{path}/storage"), Some(&target.token))
                    .await?
                    == STORAGE,
            "UnitIO or Unit Storage did not round-trip"
        );
        for suffix in ["env", "storage"] {
            Api::expect_error(
                self.api.request(
                    Method::GET,
                    &format!("{path}/{suffix}"),
                    Some(&source.token),
                ),
                StatusCode::FORBIDDEN,
                "ACCESS_NOT_CREATOR",
            )
            .await?;
        }
        if let Some(original) = dashboard {
            let boards = self.api.get("/dashboards", Some(&target.token)).await?;
            let id = Api::field(&boards["dashboards"][0], "uuid")?;
            let path = format!("/dashboards/{id}");
            self.track(Cleanup::Resource {
                path: path.clone(),
                token: target.token.clone(),
            });
            let board = self.api.get(&path, Some(&target.token)).await?;
            ensure!(
                board["uuid"] != original["uuid"]
                    && board["name"] == original["name"]
                    && board["tiles"][0]["uuid"] != original["tiles"][0]["uuid"]
                    && board["tiles"][0]["sources"][0]["unit_io_uuid"]
                        == new.topic("output", "output_counter")?.uuid,
                "Dashboard source did not follow the restored UnitIO"
            );
        }
        self.check_environment_handover(&source, &target, &old, &new)
            .await
    }
}
