use std::{collections::HashSet, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use reqwest::{Method, StatusCode, header::HeaderValue};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Case, Cleanup, Outcome, Run, UserKey, client::Api};
use crate::entities::instances::http_limits::HttpLimits;
use crate::interface_adapters::inbound::http::{API_V1_PATH, documentation::ApiDocumentation};

impl Run {
    pub(super) fn account_read_paths(&self) -> Result<[String; 3]> {
        Ok([
            Api::INSTANCE.to_owned(),
            "/error-codes".to_owned(),
            format!("/icons/{}", Api::field(&self.instance, "icon_uuid")?),
        ])
    }

    pub(super) async fn check_instance(&self, isolated: bool) -> Result<()> {
        const FEATURE_FLAGS: [&str; 3] = [
            "pu_ff_datapipe_enable",
            "pu_ff_federation_enable",
            "pu_ff_telegram_bot_enable",
        ];
        ensure!(
            self.instance["schema_version"] == "v1",
            "Unexpected instance schema version"
        );
        Api::field(&self.instance, "version")?;
        ensure!(
            ["grafana", "name", "description", "telegram_bot"]
                .iter()
                .all(|key| self.instance.get(*key).is_none())
                && self.instance["feature_flags"]
                    .as_object()
                    .is_some_and(|flags| {
                        flags.len() == FEATURE_FLAGS.len()
                            && FEATURE_FLAGS
                                .iter()
                                .all(|flag| flags.get(*flag).is_some_and(Value::is_boolean))
                    }),
            "Unexpected instance fields or feature flags"
        );
        DateTime::parse_from_rfc3339(Api::field(&self.instance["state"], "instance_datetime")?)?;
        let metrics = self.instance["metrics"]
            .as_object()
            .context("Missing instance metrics")?;
        ensure!(
            metrics.values().all(|count| count.as_u64().is_some()),
            "Invalid metric count"
        );
        let dashboard_path = "/instance/dashboard/public";
        let versions_path = "/instance/dashboard/public/versions";
        let devices_path = "/instance/dashboard/public/devices";
        let public_resources_path = "/instance/resources/public";
        for path in [
            dashboard_path,
            versions_path,
            devices_path,
            public_resources_path,
        ] {
            Api::expect(
                self.api.request(Method::GET, path, None),
                StatusCode::FORBIDDEN,
            )
            .await?;
        }
        let dashboard = self.api.get(dashboard_path, Some(&self.owner)).await?;
        ensure!(
            dashboard
                .as_object()
                .is_some_and(|object| object.len() == 3),
            "Unexpected public dashboard response fields"
        );
        DateTime::parse_from_rfc3339(Api::field(&dashboard, "generated_at")?)?;
        let statistics = dashboard["statistics"]
            .as_object()
            .context("Missing public dashboard statistics")?;
        ensure!(
            statistics.len() == 5
                && ["active_instances", "repositories", "devices", "users"]
                    .iter()
                    .all(|key| statistics.get(*key).and_then(Value::as_u64).is_some())
                && statistics.get("connections_percent").is_some_and(|value| {
                    value.is_null() || value.as_f64().is_some_and(|percent| percent >= 0.0)
                }),
            "Invalid public dashboard statistics"
        );
        let instances = dashboard["instances"]
            .as_array()
            .context("Missing public dashboard table")?;
        let local = instances.first().context("Missing local dashboard row")?;
        let fields = [
            "url",
            "is_up",
            "version",
            "last_scraped_at",
            "first_seen_at",
            "user_count",
            "unit_count",
            "repo_count",
            "flags",
        ];
        for row in instances {
            let row = row.as_object().context("Invalid public dashboard row")?;
            ensure!(
                row.len() == fields.len() && fields.iter().all(|field| row.contains_key(*field)),
                "Unexpected public dashboard row fields"
            );
            ensure!(
                row["flags"].as_object().is_some_and(|flags| {
                    flags.iter().all(|(flag, value)| {
                        FEATURE_FLAGS.contains(&flag.as_str()) && value.is_boolean()
                    })
                }),
                "Unexpected public dashboard row flags"
            );
        }
        ensure!(
            local["version"] == self.instance["version"]
                && local["is_up"] == true
                && local["flags"] == self.instance["feature_flags"]
                && ["user_count", "repo_count", "unit_count"]
                    .iter()
                    .all(|count| local[*count].as_u64().is_some()),
            "Public dashboard local row is incomplete"
        );
        ensure!(
            dashboard["statistics"]["repositories"] == local["repo_count"],
            "The dashboard summary does not show the local public repository count"
        );
        DateTime::parse_from_rfc3339(Api::field(local, "first_seen_at")?)?;
        let versions = self.api.get(versions_path, Some(&self.owner)).await?;
        ensure!(
            versions.as_object().is_some_and(|object| object.len() == 1),
            "Public version history response contains unrelated fields"
        );
        let history = versions
            .get("version_history")
            .context("Missing federation version history")?;
        if isolated {
            let version = Api::field(local, "version")?;
            ensure!(
                history
                    .as_array()
                    .and_then(|days| days.last())
                    .and_then(|day| day["counts"][version].as_u64())
                    .is_some_and(|count| count > 0),
                "Starting the server did not record its version in PostgreSQL"
            );
        }
        if let Some(days) = history.as_array() {
            ensure!(
                days.len() <= 90,
                "Federation version history exceeds 90 days"
            );
            for day in days {
                chrono::NaiveDate::parse_from_str(Api::field(day, "date")?, "%Y-%m-%d")?;
                ensure!(
                    day["counts"].as_object().is_some_and(|counts| {
                        !counts.is_empty()
                            && counts
                                .values()
                                .all(|count| count.as_u64().is_some_and(|n| n > 0))
                    }),
                    "Invalid federation version counts"
                );
            }
        } else {
            ensure!(history.is_null(), "Invalid federation version history");
        }
        let devices = self.api.get(devices_path, Some(&self.owner)).await?;
        ensure!(
            devices.as_object().is_some_and(|object| object.len() == 1),
            "Public device history response contains unrelated fields"
        );
        let history = devices
            .get("device_history")
            .context("Missing federation device history")?;
        if isolated {
            ensure!(
                history.as_array().is_some_and(|points| !points.is_empty()),
                "Starting the server did not record its hourly device count in PostgreSQL"
            );
        }
        if let Some(points) = history.as_array() {
            ensure!(
                points.len() <= 2160,
                "Federation device history exceeds 90 days"
            );
            let mut previous = None;
            for point in points {
                let timestamp = DateTime::parse_from_rfc3339(Api::field(point, "timestamp")?)?;
                ensure!(
                    point.as_object().is_some_and(|object| object.len() == 2)
                        && point["count"].as_u64().is_some()
                        && timestamp.offset().local_minus_utc() == 0
                        && timestamp.minute() == 0
                        && timestamp.second() == 0
                        && timestamp.nanosecond() == 0
                        && previous.is_none_or(|earlier| earlier < timestamp),
                    "Invalid federation device history point"
                );
                previous = Some(timestamp);
            }
        } else {
            ensure!(history.is_null(), "Invalid federation device history");
        }
        let catalog = self.api.get("/error-codes", Some(&self.owner)).await?;
        for (name, number) in Api::error_codes()
            .as_object()
            .context("Read expected error catalog")?
        {
            ensure!(catalog[name] == *number, "Error code {name} changed");
        }
        let entries = catalog
            .as_object()
            .context("Expected a flat error catalog")?;
        ensure!(
            entries
                .values()
                .filter_map(Value::as_u64)
                .collect::<HashSet<_>>()
                .len()
                == entries.len(),
            "Error codes overlap"
        );
        Api::expect_error(
            self.api
                .request(Method::GET, Api::INSTANCE, None)
                .header("x-auth-token", HeaderValue::from_bytes(b"\xff")?),
            StatusCode::FORBIDDEN,
            "ACCESS_TOKEN_INVALID",
        )
        .await?;
        let openapi = self.api.get("/openapi.json", None).await?;
        ensure!(
            Api::field(&openapi, "openapi")?.starts_with("3."),
            "Missing OpenAPI document"
        );
        let paths = openapi["paths"].as_object().context("OpenAPI paths")?;
        let base = self.api.base()?;
        let prefix = base.path().trim_end_matches('/');
        ensure!(
            !paths.contains_key(prefix),
            "Removed API root is still present in OpenAPI"
        );
        for token in [None, Some(self.owner.as_str())] {
            Api::expect(
                self.api.request(Method::GET, "", token),
                StatusCode::NOT_FOUND,
            )
            .await?;
        }
        let docs = Api::new(base.join(ApiDocumentation::SWAGGER_PATH)?.into())?;
        let swagger = Api::expect(docs.request(Method::GET, "", None), StatusCode::OK)
            .await?
            .text()
            .await?;
        ensure!(
            swagger.contains(&format!("{API_V1_PATH}/openapi.json")),
            "Swagger does not fetch the public OpenAPI URL"
        );
        for (verb, route) in [
            ("get", Api::INSTANCE),
            ("get", "/error-codes"),
            ("get", "/icons/{uuid}"),
            ("get", dashboard_path),
            ("get", versions_path),
            ("get", devices_path),
            ("get", public_resources_path),
            ("get", "/metrics"),
            ("post", "/instance/restart"),
            ("post", "/peers/scan"),
            ("post", "/repos/sync"),
            ("post", "/units/firmware/update"),
            ("get", "/units/{uuid}/storage"),
            ("put", "/units/{uuid}/storage"),
            ("get", "/data-pipes/{uuid}/samples"),
            ("delete", "/data-pipes/{uuid}/samples"),
            ("get", "/maintenance/mqtt-routing/{run}"),
            ("put", "/maintenance/mqtt-routing/{run}"),
            ("delete", "/maintenance/mqtt-routing/{run}"),
            ("post", "/bot"),
        ] {
            let path = format!("{prefix}{route}");
            ensure!(
                paths
                    .get(&path)
                    .is_some_and(|entry| entry[verb].is_object()),
                "Missing {verb} {route} in OpenAPI"
            );
        }
        for (method, route, status) in [
            (Method::GET, "/instances/current", StatusCode::NOT_FOUND),
            (Method::GET, "/error_codes", StatusCode::NOT_FOUND),
            (Method::GET, "/unit_ios", StatusCode::NOT_FOUND),
            (Method::GET, "/peers/urls", StatusCode::METHOD_NOT_ALLOWED),
            (Method::POST, "/users/auth", StatusCode::METHOD_NOT_ALLOWED),
        ] {
            Api::expect(self.api.request(method, route, None), status).await?;
        }
        let settings = "/instance/settings";
        Api::expect(
            self.api.request(Method::GET, settings, None),
            StatusCode::FORBIDDEN,
        )
        .await?;
        let current = self.api.get(settings, Some(&self.owner)).await?;
        ensure!(
            current.as_object().is_some_and(|settings| {
                settings
                    .keys()
                    .filter(|key| key.starts_with("pu_ff_"))
                    .count()
                    == FEATURE_FLAGS.len()
                    && FEATURE_FLAGS
                        .iter()
                        .all(|key| current[*key] == self.instance["feature_flags"][*key])
            }),
            "Owner settings and instance flags differ"
        );
        ensure!(
            current["pu_instance_max_pagination_size"]
                .as_u64()
                .is_some_and(|limit| limit > 0),
            "Invalid maximum page size"
        );
        for field in [
            "pu_instance_max_pagination_size",
            "pu_instance_user_max_count",
            "pu_http_global_rps",
        ] {
            Api::expect_error(
                self.api
                    .request(Method::PATCH, settings, Some(&self.owner))
                    .json(&json!({field: 0})),
                StatusCode::UNPROCESSABLE_ENTITY,
                "INSTANCE_SETTINGS_INVALID",
            )
            .await?;
        }
        let mode = Api::field(&current, "pu_http_limit_mode")?;
        ensure!(
            matches!(mode, "observe" | "enforce"),
            "Invalid HTTP limiter mode"
        );
        if isolated {
            let original = current["pu_http_anonymous_rps"]
                .as_u64()
                .context("Missing per-IP limit")?;
            let value = if original == 31 { 32 } else { 31 };
            let patch = |value| {
                Api::json(
                    self.api
                        .request(Method::PATCH, settings, Some(&self.owner))
                        .json(&json!({"pu_http_anonymous_rps": value})),
                    StatusCode::OK,
                )
            };
            let changed = async {
                let updated = patch(value).await?;
                let persisted = self.api.get(settings, Some(&self.owner)).await?;
                ensure!(
                    updated["pu_http_anonymous_rps"] == value
                        && persisted["pu_http_anonymous_rps"] == value
                        && persisted["pu_http_limit_mode"] == mode,
                    "HTTP limit did not persist"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            patch(original).await?;
            changed?;
            self.check_data_pipe_disabled(
                current["pu_ff_datapipe_enable"]
                    .as_bool()
                    .context("Missing DataPipe flag")?,
            )
            .await?;
        }
        self.check_public_instance_resources(public_resources_path)
            .await?;
        let now = Utc::now();
        let history = Api::json(
            self.api
                .request(Method::GET, "/instance/resources", Some(&self.owner))
                .query(&[
                    ("start_datetime", (now - TimeDelta::minutes(5)).to_rfc3339()),
                    ("end_datetime", now.to_rfc3339()),
                ]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            history.is_array(),
            "Resource history response is not an array"
        );
        self.api.get("/instance/traffic", Some(&self.owner)).await?;
        Api::expect(
            self.api.request(Method::GET, "/instance/storage", None),
            StatusCode::FORBIDDEN,
        )
        .await?;
        let storage = self.api.get("/instance/storage", Some(&self.owner)).await?;
        for (database, limit) in [
            ("postgres", "pu_instance_pg_size_limit"),
            ("clickhouse", "pu_instance_cc_size_limit"),
        ] {
            ensure!(
                storage[database]["used_bytes"].as_u64().is_some()
                    && storage[database]["limit_bytes"] == current[limit],
                "Invalid storage usage for {database}"
            );
        }
        ensure!(
            current["icon_uuid"] == self.instance["icon_uuid"],
            "Instance icon UUID differs from settings"
        );
        for path in self.account_read_paths()? {
            let response = Api::expect(
                self.api.request(Method::GET, &path, Some(&self.owner)),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                response
                    .headers()
                    .get("cache-control")
                    .is_some_and(|value| value == "private, no-store"),
                "GET {path} can be cached outside the account session"
            );
            if path.starts_with("/icons/") {
                ensure!(
                    response
                        .headers()
                        .get("content-type")
                        .is_some_and(|value| value == "image/png"),
                    "Default instance icon has the wrong format"
                );
                let image = STANDARD.decode(Api::field(&self.instance, "image_bin")?)?;
                let downloaded = response.bytes().await?;
                ensure!(
                    image.starts_with(b"\x89PNG\r\n\x1a\n")
                        && downloaded.as_ref() == image.as_slice(),
                    "Embedded instance image differs from the downloaded PNG"
                );
            } else {
                response.bytes().await?;
            }
            for token in [None, Some(self.backend.as_str())] {
                Api::expect_error(
                    self.api.request(Method::GET, &path, token),
                    StatusCode::FORBIDDEN,
                    "ACCESS_AGENT_TYPE_NOT_ALLOWED",
                )
                .await?;
            }
        }
        Ok(())
    }

    async fn check_public_instance_resources(&self, path: &str) -> Result<()> {
        let response = Api::expect(
            self.api.request(Method::GET, path, Some(&self.owner)),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            response
                .headers()
                .get("cache-control")
                .is_some_and(|header| header == "private, no-store"),
            "The public resource overview is missing its cache policy"
        );
        let overview: Value = response.json().await?;
        ensure!(
            overview.as_object().is_some_and(|object| object.len() == 4),
            "Unexpected fields in the public resource overview"
        );
        let start = DateTime::parse_from_rfc3339(Api::field(&overview, "range_start")?)?;
        let end = DateTime::parse_from_rfc3339(Api::field(&overview, "range_end")?)?;
        ensure!(
            end - start == TimeDelta::days(7)
                && [start, end].into_iter().all(|boundary| {
                    boundary.offset().local_minus_utc() == 0
                        && boundary.minute() == 0
                        && boundary.second() == 0
                        && boundary.nanosecond() == 0
                }),
            "The public resource time range does not contain 168 UTC hours"
        );
        for (series, fields) in [
            (
                "instance_load",
                &[
                    "cpu_percent",
                    "ram_percent",
                    "network_width_percent",
                    "pg_disk_percent",
                    "cc_disk_percent",
                ][..],
            ),
            (
                "device_activity",
                &["requests", "bytes", "data_pipe_bytes"][..],
            ),
        ] {
            let points = overview[series]
                .as_array()
                .context("Missing overview series")?;
            ensure!(points.len() <= 168, "Resource overview exceeds seven days");
            let mut previous = None;
            for point in points {
                let timestamp = DateTime::parse_from_rfc3339(Api::field(point, "timestamp")?)?;
                ensure!(
                    timestamp.offset().local_minus_utc() == 0
                        && timestamp.minute() == 0
                        && timestamp.second() == 0
                        && timestamp.nanosecond() == 0
                        && timestamp >= start
                        && timestamp < end
                        && previous.is_none_or(|earlier| earlier < timestamp),
                    "Invalid hourly resource timestamp"
                );
                previous = Some(timestamp);
                ensure!(
                    point
                        .as_object()
                        .is_some_and(|object| object.len() == fields.len() + 1)
                        && fields.iter().all(|field| {
                            point.get(*field).is_some_and(|value| {
                                if series == "device_activity" {
                                    value.as_u64().is_some()
                                } else {
                                    value.is_null()
                                        || value.as_f64().is_some_and(|n| n.is_finite() && n >= 0.0)
                                }
                            })
                        }),
                    "Invalid or non-public fields in the resource overview"
                );
            }
        }
        Ok(())
    }

    pub(super) async fn check_accounts(&self) -> Result<()> {
        let user = self.account('a').await?;
        let other = self.account('b').await?;
        for (public_key, code) in [
            (user.key.public_key.as_str(), "USER_PUBLIC_KEY_NOT_UNIQUE"),
            ("invalid key", "USER_PUBLIC_KEY_INVALID"),
        ] {
            Api::expect_error(
                self.api
                    .request(Method::POST, "/users", None)
                    .json(&json!({"public_key": public_key})),
                StatusCode::UNPROCESSABLE_ENTITY,
                code,
            )
            .await?;
        }
        let member = format!("/users/{}", user.uuid);
        for login in ["a", "    ", "invalid login", "aaaaaaaaaaaaaaaaaaaaa"] {
            Api::expect_error(
                self.api
                    .request(Method::PATCH, &member, Some(&user.token))
                    .json(&json!({"login": login})),
                StatusCode::UNPROCESSABLE_ENTITY,
                "USER_LOGIN_INVALID",
            )
            .await?;
        }
        let profile = self.api.get(&member, Some(&user.token)).await?;
        ensure!(
            profile["login"] == user.login
                && profile["language"].is_null()
                && profile["time_zone"].is_null(),
            "An invalid change replaced the login or the instance supplied local defaults"
        );
        let patch = |body: Value| {
            self.api
                .request(Method::PATCH, &member, Some(&user.token))
                .json(&body)
        };
        let name = self.name('p');
        let changed = Api::json(
            patch(json!({"login":name,"language":"ru","time_zone":345})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            changed["login"] == name && changed["language"] == "ru" && changed["time_zone"] == 345,
            "A profile update did not return the saved preferences"
        );
        let invalid_language = || patch(json!({"language":"unknown"}));
        let ru = Api::json(invalid_language(), StatusCode::UNPROCESSABLE_ENTITY).await?;
        ensure!(
            Api::field(&ru, "detail")?.contains("язык"),
            "Expected a localized Russian profile error"
        );
        for (fields, code) in [
            (
                json!({"language":"RU","time_zone":0}),
                "USER_LANGUAGE_INVALID",
            ),
            (
                json!({"time_zone":15,"language":"en"}),
                "USER_TIME_ZONE_INVALID",
            ),
        ] {
            Api::expect_error(patch(fields), StatusCode::UNPROCESSABLE_ENTITY, code).await?;
        }
        for invalid in [json!("180"), json!(false), json!(5.5)] {
            Api::expect(
                patch(json!({"time_zone":invalid})),
                StatusCode::UNPROCESSABLE_ENTITY,
            )
            .await?;
        }
        Api::expect_error(
            self.api
                .request(Method::PATCH, &member, Some(&other.token))
                .json(&json!({"login":"","language":"en"})),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        ensure!(
            self.api.get(&member, Some(&user.token)).await? == changed,
            "An invalid or unauthorized change overwrote profile data"
        );
        let public = self.api.get(&member, Some(&other.token)).await?;
        ensure!(
            public.get("language").is_none() && public.get("time_zone").is_none(),
            "Another user could read private preferences"
        );
        let preserved = Api::json(
            patch(json!({"login":null,"language":"en","time_zone":-570})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            preserved["login"] == name
                && preserved["language"] == "en"
                && preserved["time_zone"] == -570,
            "A null login should preserve the current login"
        );
        let cleared = Api::json(
            patch(json!({"login":"","language":"ru","time_zone":345})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            cleared.get("login") == Some(&Value::Null)
                && cleared["language"] == "ru"
                && cleared["time_zone"] == 345
                && self.api.get(&member, Some(&user.token)).await? == cleared,
            "An empty login should clear the login and save the other profile fields"
        );
        let legacy = Api::json(patch(json!({"login":user.login})), StatusCode::OK).await?;
        ensure!(
            legacy["login"] == user.login
                && legacy["language"] == "ru"
                && legacy["time_zone"] == 345,
            "A login-only update overwrote preferences"
        );
        Api::json(patch(json!({"language":"en"})), StatusCode::OK).await?;
        let en = Api::json(invalid_language(), StatusCode::UNPROCESSABLE_ENTITY).await?;
        ensure!(
            en["error_code"] == ru["error_code"]
                && Api::field(&en, "detail")?.contains("Unsupported language"),
            "Expected the same error in English"
        );
        Api::json(
            patch(json!({"time_zone":0,"language":null})),
            StatusCode::OK,
        )
        .await?;
        let updated = self.api.get(&member, Some(&user.token)).await?;
        ensure!(
            updated["login"] == user.login
                && updated["language"] == "en"
                && updated["time_zone"] == 0,
            "Partial preference updates did not preserve the other profile fields"
        );
        let malformed = "0".repeat(64);
        for (digest, code) in [
            ("bad digest", "USER_PUBLIC_KEY_HASH_INVALID"),
            (malformed.as_str(), "USER_NOT_FOUND"),
        ] {
            Api::expect_error(
                self.api
                    .request(Method::POST, "/auth/challenge", None)
                    .json(&json!({"hash_public_key": digest})),
                StatusCode::UNPROCESSABLE_ENTITY,
                code,
            )
            .await?;
        }
        let challenge = self.api.challenge(&user.key).await?;
        let wrong_key = UserKey::generate()?;
        Api::expect_error(
            self.api.authenticate(&wrong_key, &challenge)?,
            StatusCode::FORBIDDEN,
            "ACCESS_SIGNATURE_MISMATCH",
        )
        .await?;
        Api::json(
            self.api.authenticate(&user.key, &challenge)?,
            StatusCode::OK,
        )
        .await?;
        Api::expect_error(
            self.api.authenticate(&user.key, &challenge)?,
            StatusCode::FORBIDDEN,
            "ACCESS_CHALLENGE_USED_OR_EXPIRED",
        )
        .await?;
        let challenge = self.api.challenge(&user.key).await?;
        let refill_for_two =
            Duration::from_secs((2 * 60_u64).div_ceil(u64::from(HttpLimits::AUTH_RPM)));
        tokio::time::sleep(refill_for_two).await;
        let (first, second) = tokio::join!(
            self.api.authenticate(&user.key, &challenge)?.send(),
            self.api.authenticate(&user.key, &challenge)?.send(),
        );
        let (first, second) = (first?, second?);
        let (accepted, rejected) = if first.status().is_success() {
            (first, second)
        } else {
            (second, first)
        };
        ensure!(
            accepted.status() == StatusCode::OK && rejected.status() == StatusCode::FORBIDDEN,
            "Parallel sign-in did not consume the challenge exactly once"
        );
        ensure!(
            rejected.json::<Value>().await?["error_code"]
                == Api::error_codes()["ACCESS_CHALLENGE_USED_OR_EXPIRED"],
            "Wrong replay error"
        );
        let session = accepted.json::<Value>().await?;
        ensure!(
            self.api
                .get(&member, Some(Api::field(&session, "token")?))
                .await?["uuid"]
                == user.uuid,
            "Signed session belongs to a different account"
        );
        for path in ["/users", &member] {
            Api::expect_error(
                self.api.request(Method::GET, path, None),
                StatusCode::FORBIDDEN,
                "ACCESS_AGENT_TYPE_NOT_ALLOWED",
            )
            .await?;
        }
        Api::expect_error(
            self.api
                .request(Method::GET, "/users", Some("invalid-token")),
            StatusCode::FORBIDDEN,
            "ACCESS_TOKEN_INVALID",
        )
        .await?;
        let mut seen = HashSet::new();
        for offset in ["0", "1", "2"] {
            let page = Api::json(
                self.api
                    .request(Method::GET, "/users", Some(&user.token))
                    .query(&[
                        ("uuids", user.uuid.as_str()),
                        ("uuids", other.uuid.as_str()),
                        ("limit", "1"),
                        ("offset", offset),
                    ]),
                StatusCode::OK,
            )
            .await?;
            let users = page["users"].as_array().context("Missing user page")?;
            ensure!(
                page["count"] == 2 && users.len() == usize::from(offset != "2"),
                "Invalid user pagination"
            );
            for user in users {
                ensure!(
                    user.get("language").is_none() && user.get("time_zone").is_none(),
                    "The user list exposed private preferences"
                );
                seen.insert(Api::field(user, "uuid")?.to_owned());
            }
        }
        ensure!(
            seen == HashSet::from([user.uuid, other.uuid]),
            "Pagination returned the wrong accounts"
        );
        Ok(())
    }

    pub(super) async fn check_roles(&self) -> Result<()> {
        let user = self.account('u').await?;
        let admin = self.admin().await?;
        let other = self.account('o').await?;
        let admin_path = format!("/users/{}/admin", other.uuid);
        for token in [&user.token, &admin.token] {
            for path in self.account_read_paths()? {
                Api::expect(
                    self.api.request(Method::GET, &path, Some(token)),
                    StatusCode::OK,
                )
                .await?;
            }
            for method in [Method::PUT, Method::DELETE] {
                Api::expect_error(
                    self.api.request(method, &admin_path, Some(token)),
                    StatusCode::FORBIDDEN,
                    "ACCESS_ROLE_NOT_ALLOWED",
                )
                .await?;
            }
        }
        Api::json(
            self.api
                .request(Method::PUT, &admin_path, Some(&self.owner)),
            StatusCode::OK,
        )
        .await?;
        self.track(Cleanup::Admin {
            uuid: other.uuid.clone(),
        });
        let invalid_user = format!("/users/{}/block", Uuid::new_v4());
        Api::expect_error(
            self.api
                .request(Method::PUT, &invalid_user, Some(&other.token)),
            StatusCode::UNPROCESSABLE_ENTITY,
            "USER_NOT_FOUND",
        )
        .await?;
        let revoked = Api::json(
            self.api
                .request(Method::DELETE, &admin_path, Some(&self.owner)),
            StatusCode::OK,
        )
        .await?;
        self.cleanup
            .lock()
            .expect("Test cleanup lock")
            .retain(|entry| !matches!(entry, Cleanup::Admin { uuid } if *uuid == other.uuid));
        ensure!(revoked["role"] == "User", "Owner could not revoke Admin");
        Api::expect_error(
            self.api
                .request(Method::PUT, &invalid_user, Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        let block = format!("/users/{}/block", other.uuid);
        Api::expect(
            self.api.request(Method::PUT, &block, Some(&admin.token)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let blocked = Api::expect_error(
            self.api.request(Method::GET, "/users", Some(&other.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_AGENT_BLOCKED_OR_NOT_FOUND",
        )
        .await;
        let unblocked = Api::expect(
            self.api.request(Method::DELETE, &block, Some(&admin.token)),
            StatusCode::NO_CONTENT,
        )
        .await;
        blocked?;
        unblocked?;
        ensure!(
            self.api
                .get(&format!("/users/{}", other.uuid), Some(&other.token))
                .await?["status"]
                == "Active",
            "Unblocking did not restore the active session"
        );
        let launch = "/maintenance/test-runs";
        for (token, code) in [
            (None, "ACCESS_AGENT_TYPE_NOT_ALLOWED"),
            (Some(user.token.as_str()), "ACCESS_ROLE_NOT_ALLOWED"),
            (Some(admin.token.as_str()), "ACCESS_ROLE_NOT_ALLOWED"),
        ] {
            Api::expect_error(
                self.api.request(Method::POST, launch, token),
                StatusCode::FORBIDDEN,
                code,
            )
            .await?;
        }
        Ok(())
    }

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

    pub(super) async fn check_federation(&self, isolated: bool) -> Result<()> {
        let user = self.account('f').await?;
        Api::expect_error(
            self.api.request(Method::GET, "/peers", None),
            StatusCode::FORBIDDEN,
            "ACCESS_AGENT_TYPE_NOT_ALLOWED",
        )
        .await?;
        let summary = self
            .api
            .get("/federation/summary", Some(&user.token))
            .await?;
        ensure!(
            Api::field(&summary, "instance_key_hash")?.len() == 64
                && summary["total_count"].is_u64()
                && summary["unit_count"].is_u64(),
            "Invalid federation summary"
        );
        let maximum = self.instance["settings"]["pu_instance_max_pagination_size"]
            .as_i64()
            .context("Missing page size")?;
        for (path, key) in [
            ("/peers", "peers"),
            ("/peers/addresses", "urls"),
            ("/peers/repositories", "repos"),
        ] {
            let page = Api::json(
                self.api
                    .request(Method::GET, path, Some(&user.token))
                    .query(&[("limit", 0)]),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                page[key] == json!([]) && page["total_count"].as_u64().is_some(),
                "Invalid federation listing"
            );
            for (filter, value, code) in [
                ("offset", -1, "PAGINATION_OFFSET"),
                ("limit", -1, "PAGINATION_LIMIT_NEGATIVE"),
                ("limit", maximum + 1, "PAGINATION_LIMIT_TOO_LARGE"),
            ] {
                Api::expect_error(
                    self.api
                        .request(Method::GET, path, Some(&user.token))
                        .query(&[(filter, value)]),
                    StatusCode::UNPROCESSABLE_ENTITY,
                    code,
                )
                .await?;
            }
        }
        let scan = format!("/peers/{}/scan", Uuid::new_v4());
        Api::expect_error(
            self.api.request(Method::POST, &scan, Some(&user.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        let enabled = self.feature("pu_ff_federation_enable");
        if enabled && !isolated {
            return Ok(());
        }
        let admin = self.admin().await?;
        if !enabled {
            return Api::expect_error(
                self.api.request(Method::POST, &scan, Some(&admin.token)),
                StatusCode::METHOD_NOT_ALLOWED,
                "FEATURE_DISABLED",
            )
            .await;
        }
        let peer_url = format!("https://api-e2e-{}.test:1", self.id);
        let id = self.create_peer(&peer_url, &admin.token).await?.to_string();
        Api::expect(
            self.api.request(
                Method::POST,
                &format!("/peers/{id}/scan"),
                Some(&admin.token),
            ),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let page = Api::wait(
            Duration::from_secs(95),
            "Peer scan did not publish its result",
            || self.api.get("/peers", Some(&admin.token)),
            |page| {
                page["peers"].as_array().is_some_and(|peers| {
                    peers.iter().any(|peer| {
                        peer["uuid"] == id
                            && matches!(
                                peer["last_collection_status"].as_str(),
                                Some("Error" | "Timeout")
                            )
                            && peer["last_collection_error"]
                                .as_str()
                                .is_some_and(|error| !error.is_empty())
                    })
                })
            },
        )
        .await?;
        ensure!(
            page["total_count"].as_u64().is_some_and(|count| count > 0),
            "Peer scan did not reach the administrator list"
        );
        let path = format!("/peers/{id}");
        let block = json!({"trust_status":"Blocked","block_reason":"Other"});
        Api::expect_error(
            self.api
                .request(Method::PATCH, &path, Some(&admin.token))
                .json(&block),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        Api::expect_error(
            self.api
                .request(Method::PATCH, &path, Some(&self.owner))
                .json(&json!({"trust_status":"Trust","instance_key_hash":"a".repeat(64)})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "PEER_TRUST_STATUS_INVALID",
        )
        .await?;
        Api::expect(
            self.api
                .request(Method::PATCH, &path, Some(&self.owner))
                .json(&block),
            StatusCode::OK,
        )
        .await?;
        for (token, visible) in [(&admin.token, true), (&user.token, false)] {
            let page = Api::json(
                self.api
                    .request(Method::GET, "/peers", Some(token))
                    .query(&[("trust_status", "Blocked")]),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                page["peers"]
                    .as_array()
                    .is_some_and(|peers| peers.iter().any(|peer| peer["uuid"] == id) == visible),
                "Invalid blocked peer visibility"
            );
        }
        Ok(())
    }

    pub(super) async fn check_federation_private_peer(&self) -> Result<()> {
        const PEER: &str = "http://peer:5000";
        let remote_api = Api::new(format!("{PEER}{API_V1_PATH}"))?;
        Api::wait(
            Api::EVENT_TIMEOUT,
            "The second Pepeunit instance did not become ready",
            || {
                Api::expect_error(
                    remote_api.request(Method::GET, Api::INSTANCE, None),
                    StatusCode::FORBIDDEN,
                    "ACCESS_AGENT_TYPE_NOT_ALLOWED",
                )
            },
            |()| true,
        )
        .await?;
        let admin = self.admin().await?;
        Api::expect_error(
            self.api
                .request(Method::POST, "/peers", Some(&admin.token))
                .json(&json!({"url":PEER})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "PEER_URL_ENDPOINT",
        )
        .await?;
        let id = self
            .create_peer("https://127.0.0.1:5000", &admin.token)
            .await?
            .to_string();
        let scan = format!("/peers/{id}/scan");
        Api::expect(
            self.api
                .request(Method::POST, &scan, Some(&admin.token))
                .query(&[("wait", true)]),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let peers = self.api.get("/peers", Some(&admin.token)).await?;
        let rejected = peers["peers"]
            .as_array()
            .context("Peer list is missing")?
            .iter()
            .find(|peer| peer["uuid"] == id)
            .context("Missing peer after completed scan")?;
        ensure!(
            rejected["last_collection_status"] == "Error"
                && rejected["state"].is_null()
                && rejected["last_success_datetime"].is_null()
                && rejected["last_collection_error"]
                    .as_str()
                    .is_some_and(|message| !message.is_empty()),
            "Expected the private peer scan to fail without saving state"
        );
        Ok(())
    }

    pub(super) async fn check_telegram(&self) -> Result<()> {
        Api::expect(
            self.api
                .request(Method::POST, "/bot", None)
                .json(&json!({"update_id": 1})),
            StatusCode::FORBIDDEN,
        )
        .await?;
        Ok(())
    }

    pub(super) async fn check_launcher(&self) -> Result<()> {
        let before = self.api.get(Api::INSTANCE, Some(&self.owner)).await?["state"].clone();
        let notifications = || {
            Api::json(
                self.api
                    .request(Method::GET, "/notifications", Some(&self.owner))
                    .query(&[("type", "IntegrationTests")]),
                StatusCode::OK,
            )
        };
        let previous_reports: HashSet<_> = notifications().await?["notifications"]
            .as_array()
            .context("Missing Owner notification page")?
            .iter()
            .map(|report| Api::field(report, "uuid").map(str::to_owned))
            .collect::<Result<_>>()?;
        Api::expect(
            self.api
                .request(Method::POST, "/maintenance/test-runs", Some(&self.owner)),
            StatusCode::NO_CONTENT,
        )
        .await?;
        let result = Api::wait(
            Duration::from_secs(900),
            "Owner API test run did not finish",
            || self.api.get(Api::INSTANCE, Some(&self.owner)),
            |row| {
                let state = &row["state"];
                state["integration_tests_datetime"] != before["integration_tests_datetime"]
                    && matches!(
                        state["integration_tests_status"].as_str(),
                        Some("Success" | "Warning" | "Error")
                    )
            },
        )
        .await?;
        let state = &result["state"];
        ensure!(
            matches!(
                state["integration_tests_status"].as_str(),
                Some("Success" | "Warning")
            ) && state["integration_tests_success_percentage"].as_f64() == Some(100.0),
            "Owner API test run failed"
        );
        ensure!(
            state["last_successful_start_datetime"] == before["last_successful_start_datetime"],
            "Running tests restarted the instance"
        );
        let last_value = if self.feature("pu_ff_datapipe_enable") {
            "mqtt_last_value_updates_unit_io PASSED"
        } else {
            "mqtt_last_value_updates_unit_io SKIPPED (DataPipe is disabled)"
        };
        let firmware = Case::ReleaseDelivery.name();
        let firmware_passed = format!("{firmware} PASSED");
        Api::wait(
            Api::EVENT_TIMEOUT,
            "Owner API test result log was not delivered",
            notifications,
            |row| {
                row["notifications"].as_array().is_some_and(|items| {
                    items
                        .iter()
                        .filter(|item| {
                            item["uuid"]
                                .as_str()
                                .is_some_and(|uuid| !previous_reports.contains(uuid))
                        })
                        .filter_map(|item| item["big_text"].as_str())
                        .any(|log| {
                            [
                                "owner_controls_admin_role PASSED",
                                "mqtt_link_chain_stops_after_unlink PASSED",
                                last_value,
                                firmware_passed.as_str(),
                            ]
                            .iter()
                            .all(|line| log.contains(line))
                        })
                })
            },
        )
        .await?;
        Ok(())
    }
}

impl Run {
    pub(super) async fn check_notifications(&self) -> Result<()> {
        let user = self.account('n').await?;
        let outsider = self.account('o').await?;
        let repo = self.universal(&outsider.token).await?;
        let list = |limit| {
            self.api
                .request(Method::GET, "/notifications", Some(&user.token))
                .query(&[
                    ("type", "UpdateRepo"),
                    ("is_read", "false"),
                    ("limit", limit),
                ])
        };
        ensure!(
            Api::json(list("1"), StatusCode::OK).await?["count"] == 0,
            "New account has unrelated notifications"
        );
        Api::expect(
            self.api.request(Method::GET, "/notifications/stream", None),
            StatusCode::FORBIDDEN,
        )
        .await?;
        let mut stream = Api::expect(
            self.api
                .request(Method::GET, "/notifications/stream", Some(&user.token)),
            StatusCode::OK,
        )
        .await?;
        let sync = format!("/repos/{}/sync", repo.uuid);
        let mut notices = Vec::new();
        let mut buffered = Vec::new();
        for expected in 1..=2 {
            if expected == 2 {
                Api::json(
                    self.api
                        .request(
                            Method::PATCH,
                            &format!("/users/{}", user.uuid),
                            Some(&user.token),
                        )
                        .json(&json!({"language":"ru"})),
                    StatusCode::OK,
                )
                .await?;
            }
            Api::expect(
                self.api.request(Method::POST, &sync, Some(&user.token)),
                StatusCode::NO_CONTENT,
            )
            .await?;
            tokio::time::timeout(Api::EVENT_TIMEOUT, async {
                while notices.len() < expected {
                    let chunk = stream
                        .chunk()
                        .await?
                        .context("Notification stream ended early")?;
                    buffered.extend_from_slice(&chunk);
                    while let Some(newline) = buffered.iter().position(|&byte| byte == b'\n') {
                        let line = buffered.drain(..=newline).collect::<Vec<_>>();
                        if let Some(payload) = std::str::from_utf8(&line)?.strip_prefix("data:") {
                            let row: Value = serde_json::from_str(payload.trim())?;
                            if row["type"] == "UpdateRepo" {
                                notices.push(row);
                            }
                        }
                    }
                }
                Ok::<_, anyhow::Error>(())
            })
            .await
            .context("Missing repository synchronization event")??;
            let notice = notices.last().context("Missing terminal notice")?;
            ensure!(
                notices.len() == expected
                    && notice["user_uuid"] == user.uuid
                    && !Api::field(notice, "small_text")?.is_empty()
                    && Api::field(notice, "table_text")?.contains(if expected == 1 {
                        "Success"
                    } else {
                        "Успешно"
                    }),
                "Expected one successful SSE report per repository synchronization"
            );
            let page = Api::json(list("1"), StatusCode::OK).await?;
            ensure!(
                page["count"] == expected as u64
                    && page["notifications"]
                        .as_array()
                        .is_some_and(|rows| rows.len() == 1 && rows[0]["uuid"] == notice["uuid"]),
                "Expected only the latest synchronization report on the first page"
            );
        }
        let history = Api::json(list("2"), StatusCode::OK).await?;
        ensure!(
            history["notifications"][1]["table_text"] == notices[0]["table_text"]
                && history["notifications"][0]["table_text"] == notices[1]["table_text"],
            "Changing language altered notification history"
        );
        let last = notices.last().context("Missing terminal notice")?;
        let detail = format!("/notifications/{}", Api::field(last, "uuid")?);
        let read_path = format!("{detail}/read");
        Api::expect_error(
            self.api
                .request(Method::GET, &detail, Some(&outsider.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_NOT_CREATOR",
        )
        .await?;
        let read = || {
            self.api
                .request(Method::PATCH, &read_path, Some(&user.token))
        };
        let marked = Api::json(read(), StatusCode::OK).await?;
        ensure!(
            marked["is_read"] == true && marked["read_datetime"].is_string(),
            "Mark as read did not persist"
        );
        ensure!(
            Api::json(read(), StatusCode::OK).await? == marked,
            "Mark as read is not idempotent"
        );
        let all = || {
            self.api
                .request(Method::PATCH, "/notifications/read", Some(&user.token))
        };
        ensure!(
            Api::json(all(), StatusCode::OK).await? == 1
                && Api::json(all(), StatusCode::OK).await? == 0,
            "Mark all did not clear only unread notices"
        );
        ensure!(
            Api::json(list("1"), StatusCode::OK).await?["count"] == 0,
            "Read notifications remain in the unread list"
        );
        Ok(())
    }
}
