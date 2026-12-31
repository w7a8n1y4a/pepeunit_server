use std::{collections::HashSet, time::Duration};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, TimeDelta, Timelike, Utc};
use reqwest::{Method, StatusCode, header::HeaderValue};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Case, Run, client::Api};
use crate::interface_adapters::inbound::http::{API_V1_PATH, documentation::ApiDocumentation};

impl Run {
    pub(super) fn account_read_paths(&self) -> Result<[String; 4]> {
        let icon = Api::field(&self.instance, "icon_uuid")?;
        Ok([
            Api::INSTANCE.to_owned(),
            "/error-codes".to_owned(),
            format!("/icons/{icon}"),
            format!("/icons?uuids={icon}"),
        ])
    }

    pub(super) async fn check_instance(&self, isolated: bool) -> Result<()> {
        const FEATURE_FLAGS: [&str; 5] = [
            "pu_ff_datapipe_enable",
            "pu_ff_federation_enable",
            "pu_ff_telegram_bot_enable",
            "pu_ff_registration_enable",
            "pu_ff_billing_enable",
        ];
        ensure!(
            self.instance["schema_version"] == "v1",
            "Unexpected instance schema version"
        );
        Api::field(&self.instance, "version")?;
        ensure!(
            self.instance["settings"]["is_billing_initialized"].is_boolean(),
            "Missing billing initialization state"
        );
        let bonus = self.instance["settings"]
            .get("billing_daily_bonus_wei")
            .context("Missing published daily bonus")?;
        ensure!(
            if self.feature("pu_ff_billing_enable") {
                bonus
                    .as_str()
                    .is_some_and(crate::entities::billing::valid_wei)
            } else {
                bonus.is_null()
            },
            "Unexpected published daily bonus"
        );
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
            "billing_message_price_wei",
            "billing_storage_price_wei",
            "billing_daily_bonus_wei",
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
                && local["billing_daily_bonus_wei"] == *bonus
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
        for route in ["/redoc", "/docs/oauth2-redirect", "/permissions"] {
            ensure!(
                !paths.contains_key(route) && !paths.contains_key(&format!("{prefix}{route}")),
                "Removed route {route} is still present in OpenAPI"
            );
        }
        for operation in Self::FEDERATION_LOOKUPS {
            let current = format!("{prefix}/federation/{{uuid}}/{operation}");
            let alias = format!("{prefix}/peers/{{uuid}}/{operation}");
            ensure!(
                paths
                    .get(&current)
                    .is_some_and(|entry| entry["post"].is_object())
                    && !paths.contains_key(&alias),
                "OpenAPI should list POST {current} and omit the alias {alias}"
            );
        }
        for token in [None, Some(self.owner.as_str())] {
            Api::expect(
                self.api.request(Method::GET, "", token),
                StatusCode::NOT_FOUND,
            )
            .await?;
        }
        let site = Api::new(base.join("/")?.into())?;
        for path in ["/redoc", "/docs/oauth2-redirect"] {
            Api::expect(site.request(Method::GET, path, None), StatusCode::NOT_FOUND).await?;
        }
        let swagger = Api::expect(
            site.request(Method::GET, ApiDocumentation::SWAGGER_PATH, None),
            StatusCode::OK,
        )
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
            ("get", "/icons"),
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
            } else if path.starts_with("/icons?") {
                let batch: Value = response.json().await?;
                let icon = Api::field(&self.instance, "icon_uuid")?;
                ensure!(
                    batch == json!({"icons": {(icon): self.instance["image_bin"]}}),
                    "Icon batch differs from the embedded instance image"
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
        self.check_icon_batch().await
    }

    async fn check_icon_batch(&self) -> Result<()> {
        let users = self
            .api
            .get("/users?role=Owner&limit=1", Some(&self.owner))
            .await?;
        let user = Api::field(&users["users"][0], "icon_uuid")?;
        let instance = Api::field(&self.instance, "icon_uuid")?;
        let missing = Uuid::new_v4().to_string();
        let request = || self.api.request(Method::GET, "/icons", Some(&self.owner));
        let mut ids = [("uuids", instance); 50];
        ids[0].1 = user;
        ids[1].1 = &missing;
        let batch = Api::json(request().query(&ids[..]), StatusCode::OK).await?;
        let png = Api::expect(
            self.api
                .request(Method::GET, &format!("/icons/{user}"), Some(&self.owner)),
            StatusCode::OK,
        )
        .await?
        .bytes()
        .await?;
        ensure!(
            batch
                == json!({"icons": {(instance): self.instance["image_bin"], (user): STANDARD.encode(png)}}),
            "Icon batch should return each existing PNG once"
        );
        ensure!(
            Api::json(request().query(&[("uuids", &missing)]), StatusCode::OK).await?
                == json!({"icons": {}}),
            "A missing icon should be omitted"
        );
        for invalid in [
            request(),
            request().query(&[("uuids", instance), ("uuids", "bad")]),
            request().query(&[("uuids", instance); 51][..]),
        ] {
            Api::expect(invalid, StatusCode::UNPROCESSABLE_ENTITY).await?;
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
