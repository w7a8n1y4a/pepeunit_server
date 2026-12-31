use anyhow::{Context, Result, ensure};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};

use super::{Run, client::Api};

impl Run {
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
            let address = Api::field(&notice["data"], "repository_url")?;
            ensure!(
                notices.len() == expected
                    && notice["user_uuid"] == user.uuid
                    && notice["data"]["repository_uuid"] == repo.uuid
                    && address.ends_with(".git")
                    && Api::field(notice, "table_text")?.contains(address)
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
                        .is_some_and(|rows| rows.len() == 1
                            && rows[0]["uuid"] == notice["uuid"]
                            && rows[0]["data"] == notice["data"]),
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
