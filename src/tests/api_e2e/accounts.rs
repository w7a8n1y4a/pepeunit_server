use std::{collections::HashSet, time::Duration};

use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{Cleanup, Run, UserKey, client::Api};
use crate::entities::instances::http_limits::HttpLimits;

impl Run {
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
                && profile["time_zone"].is_null()
                && profile["font"] == "gost_type_b",
            "Unexpected preferences on a new profile"
        );
        let patch = |body: Value| {
            self.api
                .request(Method::PATCH, &member, Some(&user.token))
                .json(&body)
        };
        let name = self.name('p');
        let changed = Api::json(
            patch(json!({"login":name,"language":"ru","time_zone":345,"font":"open_sans"})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            changed["login"] == name
                && changed["language"] == "ru"
                && changed["time_zone"] == 345
                && changed["font"] == "open_sans",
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
            (
                json!({"font":"Open Sans","language":"en"}),
                "USER_FONT_INVALID",
            ),
            (json!({"font":""}), "USER_FONT_INVALID"),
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
        for invalid in [json!(42), json!(false), json!(["inter"])] {
            Api::expect(
                patch(json!({"font":invalid})),
                StatusCode::UNPROCESSABLE_ENTITY,
            )
            .await?;
        }
        Api::expect_error(
            self.api
                .request(Method::PATCH, &member, Some(&other.token))
                .json(&json!({"login":"","language":"en","font":"inter"})),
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
            public.get("language").is_none()
                && public.get("time_zone").is_none()
                && public.get("font").is_none(),
            "Another user could read private preferences"
        );
        let preserved = Api::json(
            patch(json!({"login":null,"language":"en","time_zone":-570,"font":null})),
            StatusCode::OK,
        )
        .await?;
        ensure!(
            preserved["login"] == name
                && preserved["language"] == "en"
                && preserved["time_zone"] == -570
                && preserved["font"] == "open_sans",
            "Null fields should preserve the current login and font"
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
        let hash = user.key.hash.to_ascii_uppercase();
        for search in [
            hash[15..31].to_owned(),
            format!("{}-{}", &hash[..6], &hash[hash.len() - 6..]),
            format!("{}…{}", &hash[..7], &hash[hash.len() - 7..]),
        ] {
            let page = Api::json(
                self.api
                    .request(Method::GET, "/users", Some(&other.token))
                    .query(&[
                        ("uuids", user.uuid.as_str()),
                        ("uuids", other.uuid.as_str()),
                        ("search_string", search.as_str()),
                        ("limit", "1"),
                    ]),
                StatusCode::OK,
            )
            .await?;
            ensure!(
                page["count"] == 1 && page["users"][0]["uuid"] == user.uuid,
                "User search did not match the public key hash without a login"
            );
        }
        let legacy = Api::json(patch(json!({"login":user.login})), StatusCode::OK).await?;
        ensure!(
            legacy["login"] == user.login
                && legacy["language"] == "ru"
                && legacy["time_zone"] == 345
                && legacy["font"] == "open_sans",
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
        for font in [
            "gost_type_a",
            "gost_type_b",
            "fira_code",
            "lato",
            "open_sans",
            "roboto",
            "inter",
        ] {
            let saved = Api::json(patch(json!({"font":font})), StatusCode::OK).await?;
            ensure!(
                saved["font"] == font
                    && saved["language"] == "en"
                    && saved["time_zone"] == 0
                    && saved["login"] == user.login,
                "A font-only update failed or overwrote other fields"
            );
        }
        ensure!(
            self.api.get(&member, Some(&user.token)).await?["font"] == "inter",
            "The user's font was not persisted"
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
                    user.get("language").is_none()
                        && user.get("time_zone").is_none()
                        && user.get("font").is_none(),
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
}
