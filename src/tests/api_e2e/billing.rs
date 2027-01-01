use std::time::Duration;

use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Account, Run, UserKey, client::Api};
use crate::frameworks::settings::{ApiE2eEnvironment, DatabaseEnvironment};

const SETTINGS: &str = "/instance/settings";
const BONUS: &str = "/billing/bonus";
const PREVIEW: &str = "/billing/preview";
const CALIBRATION: &str = "/billing/calibration";
const ALLOWANCE: &str = "1000000000000000001";

impl Run {
    pub(super) async fn check_billing(&self) -> Result<()> {
        self.with_billing_fixture(self.exercise_billing()).await
    }

    fn fixture_wallet(&self) -> String {
        format!("0x{:1>40}", self.id)
    }

    fn isolated_billing_dsn(&self) -> Result<String> {
        let dsn = DatabaseEnvironment::postgres_dsn()?;
        ensure!(
            self.api.base()?.host_str() == Some(ApiE2eEnvironment::ISOLATED_DOMAIN)
                && DatabaseEnvironment::isolated_postgres(&dsn),
            "Billing checks require the disposable Compose instance"
        );
        Ok(dsn)
    }

    pub(super) async fn with_billing_fixture(
        &self,
        exercise: impl Future<Output = Result<()>>,
    ) -> Result<()> {
        let dsn = self.isolated_billing_dsn()?;
        let saved = self.api.get(SETTINGS, Some(&self.owner)).await?;
        ensure!(
            saved["pu_ff_billing_enable"] == false
                && saved["pu_ff_registration_enable"] == true
                && saved["pu_billing_resource_price"].is_string()
                && saved["pu_billing_daily_bonus_credits"].is_string()
                && saved["pu_billing_eth_rpc_urls"].is_array(),
            "Use a fresh disposable instance for billing checks"
        );
        let pool = sqlx::PgPool::connect(&dsn).await?;
        let calibrated = sqlx::query(
            "UPDATE instance_settings
             SET pu_billing_calibrated_ops_per_second=1000, pu_billing_calibrated_at=now()
             WHERE NOT pu_ff_billing_enable AND pu_billing_calibrated_ops_per_second IS NULL
               AND pu_billing_calibrated_at IS NULL",
        )
        .execute(&pool)
        .await?
        .rows_affected();
        let result = exercise.await;
        self.patch_billing_settings(json!({"pu_ff_billing_enable":false}))
            .await?;
        if calibrated == 1 {
            sqlx::query(
                "UPDATE instance_settings
                 SET pu_billing_calibrated_ops_per_second=NULL, pu_billing_calibrated_at=NULL
                 WHERE NOT pu_ff_billing_enable",
            )
            .execute(&pool)
            .await?;
        }
        sqlx::query("DELETE FROM billing_eth_cursors WHERE chain_id=1 AND to_address=$1")
            .bind(self.fixture_wallet())
            .execute(&pool)
            .await?;
        let restored = self
            .patch_billing_settings(json!({
                "pu_ff_registration_enable": saved["pu_ff_registration_enable"],
                "pu_billing_resource_price": saved["pu_billing_resource_price"],
                "pu_billing_daily_bonus_credits": saved["pu_billing_daily_bonus_credits"],
                "pu_billing_eth_address": saved["pu_billing_eth_address"],
                "pu_billing_eth_rpc_urls": saved["pu_billing_eth_rpc_urls"],
            }))
            .await?;
        for key in [
            "pu_ff_billing_enable",
            "pu_ff_registration_enable",
            "pu_billing_resource_price",
            "pu_billing_daily_bonus_credits",
            "pu_billing_eth_address",
            "pu_billing_eth_rpc_urls",
            "pu_billing_calibrated_ops_per_second",
            "pu_billing_calibrated_at",
        ] {
            ensure!(restored[key] == saved[key], "Could not restore {key}");
        }
        result
    }

    pub(super) async fn enable_test_billing(&self) -> Result<()> {
        let enabled = self
            .patch_billing_settings(json!({
                "pu_ff_billing_enable":true,
                "pu_billing_eth_address":self.fixture_wallet(),
                "pu_billing_eth_rpc_urls":["http://127.0.0.1:1","http://127.0.0.2:1"],
                "pu_billing_resource_price":"123456789012345678901",
            }))
            .await?;
        ensure!(
            enabled["pu_ff_billing_enable"] == true,
            "Billing did not turn on"
        );
        Ok(())
    }

    pub(super) async fn patch_billing_settings(&self, body: Value) -> Result<Value> {
        Api::json(
            self.api
                .request(Method::PATCH, SETTINGS, Some(&self.owner))
                .json(&body),
            StatusCode::OK,
        )
        .await
    }

    async fn exercise_billing(&self) -> Result<()> {
        let saved = self.api.get(SETTINGS, Some(&self.owner)).await?;
        for path in [
            "/billing",
            "/billing/hours",
            "/billing/history",
            "/billing/deposits",
            PREVIEW,
            CALIBRATION,
        ] {
            Api::expect(
                self.api.request(Method::GET, path, None),
                StatusCode::FORBIDDEN,
            )
            .await?;
        }
        let admin = self.admin().await?;
        for invalid in [
            json!({"pu_billing_resource_price":"-1"}),
            json!({"pu_billing_daily_bonus_credits":"0.25"}),
            json!({"pu_billing_eth_address":"0x1234"}),
            json!({"pu_billing_eth_rpc_urls":["invalid"]}),
        ] {
            Api::expect_error(
                self.api
                    .request(Method::PATCH, SETTINGS, Some(&self.owner))
                    .json(&invalid),
                StatusCode::UNPROCESSABLE_ENTITY,
                "INSTANCE_SETTINGS_INVALID",
            )
            .await?;
        }
        let settings = self
            .patch_billing_settings(json!({
                "pu_billing_resource_price":"123456789012345678901",
                "pu_billing_daily_bonus_credits":ALLOWANCE,
                "pu_billing_calibrated_ops_per_second":12345678,
                "pu_billing_calibrated_at":"2020-12-01T00:00:00Z",
            }))
            .await?;
        ensure!(
            settings["pu_billing_resource_price"] == "123456789012345678901"
                && settings["pu_billing_daily_bonus_credits"] == ALLOWANCE
                && settings["pu_billing_calibrated_ops_per_second"]
                    == saved["pu_billing_calibrated_ops_per_second"]
                && settings["pu_billing_calibrated_at"] == saved["pu_billing_calibrated_at"]
                && settings["pu_ff_billing_enable"] == false,
            "Payment settings lost precision or allowed a calibration override"
        );
        let user = self.account('b').await?;
        self.billing_authorization(&admin, &user).await?;
        self.billing_limits(&user, &admin).await?;
        self.closed_registration(&user).await?;
        Ok(())
    }

    async fn billing_authorization(&self, admin: &Account, user: &Account) -> Result<()> {
        Api::expect_error(
            self.api
                .request(Method::GET, CALIBRATION, Some(&user.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        let instance_history = "/billing/history?instance=true&kind=deposits&group_by=wallet";
        Api::expect_error(
            self.api
                .request(Method::GET, instance_history, Some(&user.token)),
            StatusCode::FORBIDDEN,
            "ACCESS_ROLE_NOT_ALLOWED",
        )
        .await?;
        let empty = self.api.get(instance_history, Some(&admin.token)).await?;
        ensure!(
            empty == json!({"total_count":0,"items":[]}),
            "Unexpected deposit history"
        );
        let history = self.api.get(CALIBRATION, Some(&admin.token)).await?;
        ensure!(
            history["is_calibrating"] == false && history["runs"].is_array(),
            "Admin could not read calibration history"
        );
        for token in [&admin.token, &user.token] {
            for request in [
                self.api.request(Method::GET, PREVIEW, Some(token)),
                self.api.request(Method::POST, CALIBRATION, Some(token)),
                self.api.request(Method::GET, SETTINGS, Some(token)),
                self.api
                    .request(Method::PATCH, SETTINGS, Some(token))
                    .json(&json!({"pu_ff_registration_enable":false})),
                self.api
                    .request(Method::POST, BONUS, Some(token))
                    .json(&json!({"user_uuid":user.uuid, "amount_wei":"1"})),
                self.api
                    .request(Method::POST, "/billing/broadcast", Some(token))
                    .json(&json!({"message":""})),
            ] {
                Api::expect_error(request, StatusCode::FORBIDDEN, "ACCESS_ROLE_NOT_ALLOWED")
                    .await?;
            }
        }
        let preview = self.api.get(PREVIEW, Some(&self.owner)).await?;
        ensure!(
            preview["samples"].is_array()
                && preview["hours"].is_array()
                && preview["is_calibrating"].is_boolean(),
            "Invalid billing preview"
        );
        Api::expect_error(
            self.api
                .request(Method::POST, "/billing/broadcast", Some(&self.owner))
                .json(&json!({"message":"   "})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "INSTANCE_SETTINGS_INVALID",
        )
        .await?;
        Ok(())
    }

    async fn listed_balance(
        &self,
        user: &Account,
        token: &str,
        expected: Option<&Value>,
    ) -> Result<()> {
        let response = Api::expect(
            self.api
                .request(Method::GET, "/users", Some(token))
                .query(&[("uuids", &user.uuid)]),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            response
                .headers()
                .get("cache-control")
                .is_some_and(|v| v == "private, no-store"),
            "User list can be cached outside the account session"
        );
        let page: Value = response.json().await?;
        let entry = &page["users"][0];
        ensure!(
            page["count"] == 1 && entry["uuid"] == user.uuid,
            "Unexpected user in balance lookup"
        );
        for field in ["bonus_balance_wei", "main_balance_wei"] {
            ensure!(
                entry.get(field) == expected.map(|balance| &balance[field]),
                "Unexpected {field} in user list"
            );
        }
        Ok(())
    }

    async fn billing_limits(&self, user: &Account, admin: &Account) -> Result<()> {
        let read = || self.api.get("/billing", Some(&user.token));
        let initial = read().await?;
        ensure!(
            initial["daily_bonus_wei"] == ALLOWANCE
                && initial["bonus_balance_wei"] == ALLOWANCE
                && initial["main_balance_wei"] == "0"
                && initial["spent_today_wei"] == "0"
                && initial["billing_daily_limit_wei"] == ALLOWANCE
                && initial["is_billing_bonus_only"] == true
                && initial["is_billing_enabled"] == false
                && initial.get("base_message_price_wei") == Some(&Value::Null)
                && initial.get("base_storage_price_wei") == Some(&Value::Null)
                && initial["eth_address"].is_null()
                && initial["eth_bound_at"].is_null(),
            "New account did not inherit the daily allowance"
        );
        let limit = |value: &str| {
            self.api
                .request(Method::PATCH, "/billing", Some(&user.token))
                .json(&json!({"is_billing_bonus_only":false, "billing_daily_limit_wei":value}))
        };
        let grant = |uuid: &str, value: &str| {
            self.api
                .request(Method::POST, BONUS, Some(&self.owner))
                .json(&json!({"user_uuid":uuid,"amount_wei":value}))
        };
        for request in [limit("7"), grant(&user.uuid, "7")] {
            Api::expect_error(request, StatusCode::METHOD_NOT_ALLOWED, "FEATURE_DISABLED").await?;
        }
        ensure!(
            read().await? == initial,
            "Disabled billing changed an account"
        );
        self.enable_test_billing().await?;
        Api::wait(
            Api::EVENT_TIMEOUT,
            "The instance did not publish its daily bonus to users",
            || self.api.get(Api::INSTANCE, Some(&user.token)),
            |instance| instance["settings"]["billing_daily_bonus_wei"] == ALLOWANCE,
        )
        .await?;
        let enabled = read().await?;
        ensure!(
            enabled["is_billing_enabled"] == true
                && enabled["base_message_price_wei"].is_string()
                && enabled["base_storage_price_wei"].is_string(),
            "Account did not receive active billing and base prices"
        );
        for value in ["-1", "1e9", "2.5"] {
            Api::expect_error(
                limit(value),
                StatusCode::UNPROCESSABLE_ENTITY,
                "INSTANCE_SETTINGS_INVALID",
            )
            .await?;
        }
        ensure!(
            read().await? == enabled,
            "Invalid preferences changed an account"
        );
        let zero = Api::json(limit("0"), StatusCode::OK).await?;
        ensure!(
            zero["billing_daily_limit_wei"] == "0"
                && zero["is_billing_bonus_only"] == false
                && zero["base_message_price_wei"] == enabled["base_message_price_wei"]
                && zero["base_storage_price_wei"] == enabled["base_storage_price_wei"],
            "A zero spending limit was not saved or affected base prices"
        );
        Api::expect_error(
            grant(&user.uuid, "0"),
            StatusCode::UNPROCESSABLE_ENTITY,
            "INSTANCE_SETTINGS_INVALID",
        )
        .await?;
        Api::expect_error(
            grant(&Uuid::new_v4().to_string(), "7"),
            StatusCode::UNPROCESSABLE_ENTITY,
            "USER_NOT_FOUND",
        )
        .await?;
        Api::json(grant(&user.uuid, "7"), StatusCode::OK).await?;
        Api::json(grant(&user.uuid, "-8"), StatusCode::OK).await?;
        let corrections = self
            .api
            .get(
                "/billing/history?kind=bonuses&sort=amount&order=asc&limit=1",
                Some(&user.token),
            )
            .await?;
        ensure!(
            corrections["total_count"] == 2
                && corrections["items"][0]["amount_wei"] == "-8"
                && corrections["items"][0]["user_uuid"] == user.uuid,
            "Missing billing adjustment"
        );
        Api::json(grant(&user.uuid, "8"), StatusCode::OK).await?;
        let granted = read().await?;
        ensure!(
            granted["bonus_balance_wei"] == "1000000000000000008"
                && granted["main_balance_wei"] == "0"
                && granted["billing_daily_limit_wei"] == "0"
                && granted["is_billing_bonus_only"] == false,
            "Grant changed spending permissions or did not reach the bonus balance"
        );
        self.listed_balance(user, &self.owner, Some(&granted))
            .await?;
        self.listed_balance(user, &admin.token, None).await?;
        self.listed_balance(user, &user.token, None).await?;
        let profile = self
            .api
            .get(&format!("/users/{}", user.uuid), Some(&self.owner))
            .await?;
        ensure!(
            profile.get("bonus_balance_wei").is_none() && profile.get("main_balance_wei").is_none(),
            "User profile exposed a balance"
        );
        Api::json(limit("100000000000000000000"), StatusCode::OK).await?;
        self.patch_billing_settings(json!({"pu_billing_daily_bonus_credits":"1"}))
            .await?;
        let changed = read().await?;
        ensure!(
            changed["is_billing_bonus_only"] == true
                && changed["billing_daily_limit_wei"] == "100000000000000000000"
                && changed["bonus_balance_wei"] == granted["bonus_balance_wei"],
            "Worse terms did not revoke main spending consent or changed the daily limit"
        );
        self.patch_billing_settings(json!({"pu_ff_billing_enable":false}))
            .await?;
        self.listed_balance(user, &self.owner, None).await?;
        for path in ["/billing/hours", "/billing/deposits"] {
            let history = self
                .api
                .get(&format!("{path}?limit=1&offset=0"), Some(&user.token))
                .await?;
            ensure!(
                history == json!([]),
                "A new account has unexpected billing history"
            );
            Api::expect_error(
                self.api
                    .request(Method::GET, &format!("{path}?offset=-1"), Some(&user.token)),
                StatusCode::UNPROCESSABLE_ENTITY,
                "PAGINATION_OFFSET",
            )
            .await?;
        }
        Ok(())
    }

    async fn closed_registration(&self, user: &Account) -> Result<()> {
        let updated = self
            .patch_billing_settings(json!({"pu_ff_registration_enable":false}))
            .await?;
        ensure!(
            updated["pu_ff_registration_enable"] == false,
            "Cannot close registration"
        );
        let key = UserKey::generate()?;
        Api::expect_error(
            self.api
                .request(Method::POST, "/users", None)
                .json(&json!({"public_key":key.public_key})),
            StatusCode::FORBIDDEN,
            "REGISTRATION_CLOSED",
        )
        .await?;
        let challenge = self.api.challenge(&user.key).await?;
        let response = Api::json(
            self.api.authenticate(&user.key, &challenge)?,
            StatusCode::OK,
        )
        .await?;
        self.api
            .get("/billing", Some(Api::field(&response, "token")?))
            .await?;
        self.patch_billing_settings(json!({"pu_ff_registration_enable":true}))
            .await?;
        self.account('r').await?;
        Ok(())
    }
}

impl Run {
    pub(super) async fn check_calibration(&self) -> Result<()> {
        let pool = sqlx::PgPool::connect(&self.isolated_billing_dsn()?).await?;
        let initial = self.api.get(SETTINGS, Some(&self.owner)).await?;
        ensure!(
            initial["pu_ff_billing_enable"] == false
                && initial["pu_ff_datapipe_enable"] == true
                && initial["pu_billing_calibrated_ops_per_second"].is_null()
                && initial["pu_billing_calibrated_at"].is_null()
                && self.api.get(PREVIEW, Some(&self.owner)).await?["is_calibrating"] == false,
            "Calibration requires a fresh disposable instance with DataPipe on and billing off"
        );
        let interfaces = Api::field(&initial, "pu_instance_network_interfaces")?;
        let result = self.exercise_calibration(&pool).await;
        sqlx::query(
            "UPDATE instance_settings
             SET pu_billing_calibrated_ops_per_second=NULL, pu_billing_calibrated_at=NULL,
                 pu_instance_network_interfaces=$1
             WHERE NOT pu_ff_billing_enable",
        )
        .bind(interfaces)
        .execute(&pool)
        .await?;
        let restored = self.api.get(SETTINGS, Some(&self.owner)).await?;
        ensure!(
            restored["pu_billing_calibrated_ops_per_second"].is_null()
                && restored["pu_billing_calibrated_at"].is_null()
                && restored["pu_instance_network_interfaces"] == interfaces,
            "Could not restore calibration settings"
        );
        result
    }

    async fn calibration_report(&self, check_overlap: bool) -> Result<(Uuid, String)> {
        let reports = || {
            self.api
                .get("/notifications?type=Calibration&limit=1", Some(&self.owner))
        };
        let last = reports().await?["notifications"][0]["uuid"].clone();
        let start = || {
            self.api
                .request(Method::POST, CALIBRATION, Some(&self.owner))
        };
        let result = Api::json(start(), StatusCode::OK).await?;
        let operation = Uuid::parse_str(Api::field(&result, "operation_uuid")?)?;
        let preview = || self.api.get(PREVIEW, Some(&self.owner));
        let running = preview().await?["is_calibrating"] == true;
        if running && check_overlap {
            let live = self.api.get(CALIBRATION, Some(&self.owner)).await?;
            let run = &live["runs"][0];
            ensure!(
                live["is_calibrating"] == true
                    && run["operation_uuid"] == result["operation_uuid"]
                    && run["status"] == "Running"
                    && run["finished_at"].is_null()
                    && run["stop_reason"].is_null(),
                "Missing live report for calibration {operation}"
            );
            Api::expect_error(
                start(),
                StatusCode::UNPROCESSABLE_ENTITY,
                "OPERATION_TASK_COOLDOWN",
            )
            .await?;
        }
        let page = Api::wait(
            Duration::from_secs(210),
            &format!("No Owner report for calibration {operation}"),
            reports,
            |page| {
                let notice = &page["notifications"][0];
                notice["type"] == "Calibration" && notice["uuid"] != last
            },
        )
        .await?;
        let report = Api::field(&page["notifications"][0], "table_text")?;
        ensure!(
            (!check_overlap || running) && preview().await?["is_calibrating"] == false,
            "Unexpected lifecycle of calibration {operation}\n{report}"
        );
        Ok((operation, report.to_owned()))
    }

    async fn exercise_calibration(&self, pool: &sqlx::PgPool) -> Result<()> {
        let (operation, report) = self.calibration_report(true).await?;
        let current = self.api.get(SETTINGS, Some(&self.owner)).await?;
        let q = current["pu_billing_calibrated_ops_per_second"]
            .as_i64()
            .unwrap_or_default();
        ensure!(
            current["pu_ff_billing_enable"] == false
                && q > 0
                && report.contains(&format!("Q = {q} UnitIO/s")),
            "Calibration {operation} did not record the reported capacity before billing activation. Q={q}\n{report}"
        );
        let history = self.api.get(CALIBRATION, Some(&self.owner)).await?;
        let success = &history["runs"][0];
        ensure!(
            history["is_calibrating"] == false
                && history["calibrated_ops_per_second"] == q
                && DateTime::parse_from_rfc3339(Api::field(&history, "calibrated_at")?)?
                    == DateTime::parse_from_rfc3339(Api::field(
                        &current,
                        "pu_billing_calibrated_at"
                    )?)?
                && success["operation_uuid"] == json!(operation)
                && success["status"] == "Success"
                && success["ops_per_second"] == q
                && DateTime::parse_from_rfc3339(Api::field(success, "finished_at")?)?
                    >= DateTime::parse_from_rfc3339(Api::field(success, "started_at")?)?,
            "Inconsistent calibration report for {operation}"
        );
        check_calibration_steps(success, q)?;
        sqlx::query("UPDATE instance_settings SET pu_instance_network_interfaces='missingtest0'")
            .execute(pool)
            .await?;
        let (operation, report) = self.calibration_report(false).await?;
        let after = self.api.get(SETTINGS, Some(&self.owner)).await?;
        let updated = self.api.get(CALIBRATION, Some(&self.owner)).await?;
        let failure = &updated["runs"][0];
        ensure!(
            updated["is_calibrating"] == false
                && updated["calibrated_ops_per_second"] == q
                && updated["calibrated_at"] == history["calibrated_at"]
                && updated["runs"][1] == *success
                && failure["operation_uuid"] == json!(operation)
                && failure["status"] == "Error"
                && failure["ops_per_second"].is_null()
                && failure["stop_reason"] == "measurement"
                && !failure.to_string().contains("missingtest0"),
            "Failed calibration {operation} changed the last successful report or lost its cause"
        );
        ensure!(
            (report.contains("Could not measure CPU") || report.contains("Не удалось измерить"))
                && !report.contains("missingtest0")
                && after["pu_billing_calibrated_ops_per_second"] == q
                && after["pu_billing_calibrated_at"] == current["pu_billing_calibrated_at"],
            "Failed calibration {operation} must explain the failure and preserve capacity\n{report}"
        );
        Ok(())
    }
}

fn check_calibration_steps(run: &Value, q: i64) -> Result<()> {
    let steps = run["steps"]
        .as_array()
        .context("Missing calibration steps")?;
    let ceiling = run["mqtt_rate_limit"]
        .as_i64()
        .context("Missing MQTT rate limit")?;
    let queue = run["mqtt_queue_limit"]
        .as_u64()
        .context("Missing MQTT queue limit")?;
    let reason = Api::field(run, "stop_reason")?;
    ensure!(
        run["route_count"]
            .as_u64()
            .is_some_and(|v| (1..=64).contains(&v))
            && queue > 0
            && run["mqtt_window"] == (queue + 32) / 2
            && run["resource_limit_percent"].as_f64() == Some(70.0)
            && run["network_limit_bytes_per_second"]
                .as_u64()
                .is_some_and(|v| v > 0)
            && run["step_seconds"] == 5,
        "Calibration limits are missing"
    );
    let resources = ["cpu_percent", "ram_percent", "network_percent"];
    let mut stable = 0;
    let mut upper = ceiling + 1;
    let mut limiting_reason = "max_rate";
    let mut window = (queue + 32) / 2;
    for (index, step) in steps.iter().enumerate() {
        ensure!(
            step["mqtt_window"] == window,
            "Unexpected window at stage {index}"
        );
        let rate = step["messages_per_second"]
            .as_i64()
            .context("Missing calibration rate")?;
        ensure!(
            rate > stable && rate < upper,
            "Rate {rate} outside ({stable}, {upper})"
        );
        if let Some(stop) = step["stop_reason"].as_str() {
            ensure!(
                matches!(
                    stop,
                    "cpu"
                        | "ram"
                        | "network"
                        | "mqtt_delivery"
                        | "processing_timeout"
                        | "datapipe_timeout"
                ),
                "Unexpected limit {stop}"
            );
            if resources.contains(&format!("{stop}_percent").as_str()) {
                let load = step[format!("{stop}_percent")]
                    .as_f64()
                    .context("Missing limiting resource")?;
                ensure!(
                    load > 70.0
                        && resources
                            .iter()
                            .all(|&key| step[key].as_f64().is_some_and(|v| v <= load)),
                    "Reported {stop} is not the limiting resource"
                );
            }
            if steps
                .get(index + 1)
                .is_some_and(|next| next["messages_per_second"] == rate)
            {
                ensure!(
                    step["mqtt_queue_full_drops"]
                        .as_u64()
                        .is_some_and(|v| v > 0)
                        && window == (queue + 32) / 2
                        && matches!(stop, "mqtt_delivery" | "processing_timeout"),
                    "Retry without queue pressure at {rate}"
                );
                window = (window / 2).min(32);
                continue;
            }
            upper = rate;
            limiting_reason = stop;
            continue;
        }
        let expected = rate * 5;
        ensure!(
            step["stop_reason"].is_null()
                && step["mqtt_elapsed_ms"]
                    .as_u64()
                    .is_some_and(|ms| ms <= 5050)
                && step["mqtt_broker_sent_per_second"]
                    .as_f64()
                    .is_some_and(|v| v > 0.)
                && step["expected_messages"] == expected
                && step["processed_messages"] == expected
                && step["delivered_messages"] == expected
                && step["stored_messages"] == expected
                && step["mqtt_sent_messages"] == expected
                && step["mqtt_received_messages"] == expected
                && step["mqtt_queue_full_drops"] == 0
                && step["mqtt_quota_drops"] == 0
                && step["routing_samples"].as_u64().is_some_and(|v| v > 0)
                && step["queue_p95_upper_micros"].is_u64()
                && step["publish_p95_upper_micros"].is_u64()
                && step["mqtt_max_lag_ms"]
                    .as_u64()
                    .is_some_and(|lag| lag <= 500)
                && step["datapipe_wait_ms"].is_u64()
                && step["duration_ms"].as_u64().is_some_and(|ms| ms > 0)
                && step["network_bytes_per_second"]
                    .as_f64()
                    .is_some_and(|v| v >= 0.0)
                && resources.iter().all(|&field| step[field]
                    .as_f64()
                    .is_some_and(|v| (0.0..=70.0).contains(&v))),
            "Invalid stable calibration step at {rate} messages/s"
        );
        stable = rate;
    }
    ensure!(
        q == 2 * stable,
        "Q must count both UnitIO operations at the best stable rate"
    );
    ensure!(
        reason == limiting_reason
            && (stable == ceiling || (upper <= ceiling && upper - stable <= (stable / 40).max(1))),
        "Incomplete search at {stable}..{upper}, reason {reason}"
    );
    Ok(())
}
