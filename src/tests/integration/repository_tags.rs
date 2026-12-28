use std::time::Duration;

use anyhow::Result;
use axum::{
    Json, Router, extract::RawQuery, http::StatusCode, response::IntoResponse, routing::get,
};
use chrono::Utc;
use serde_json::json;
use uuid::Uuid;

use crate::entities::repositories::{GitCredentials, GitPlatform, Repository};
use crate::interface_adapters::outbound::git::hosting::HostingApi;
use crate::use_cases::repositories::mutation::{GitHosting, GitHostingRuntime, GitHostingSettings};

struct Settings;

impl GitHostingRuntime for Settings {
    async fn git_hosting_settings(&self) -> Result<GitHostingSettings> {
        Ok(GitHostingSettings {
            timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            github: GitCredentials {
                username: String::new(),
                pat_token: String::new(),
            },
        })
    }
}

async fn reads_gitlab_branch_tags_manifests_and_uploaded_release_assets() -> Result<()> {
    let root = "/api/v4/projects/{project}";
    let branches = || async {
        Json(json!([
            {"name": "main", "commit": {"id": "production-head"}},
            {"name": "test/unit", "commit": {"id": "development-head"}},
        ]))
    };
    let tags = || async {
        Json(json!([
            {"name": "v1", "commit": {"id": "production"}},
            {"name": "stable", "commit": {"id": "production"}},
            {"name": "test/v2", "commit": {"id": "development-head"}},
            {"name": "untitled", "commit": {"id": "missing"}},
        ]))
    };
    let releases = || async {
        Json(
            json!([{"tag_name": "v1", "released_at": "2026-01-03T00:00:00Z", "assets": {
                "sources": [{"format": "zip", "url": "https://example.test/automatic.zip"}],
                "links": [{"name": "linux.zip", "url": "https://example.test/uploaded.zip"}]
            }}]),
        )
    };
    let contains = |RawQuery(query): RawQuery| async move {
        let query = query.unwrap_or_default();
        let refs: Vec<_> = url::form_urlencoded::parse(query.as_bytes())
            .map(|(_, value)| value.into_owned())
            .collect();
        let id = match refs.as_slice() {
            [tag, head] if tag == "production" && head == "production-head" => "production",
            _ => "different-base",
        };
        Json(json!({"id": id}))
    };
    let manifest = |RawQuery(query): RawQuery| async move {
        match query.as_deref() {
            Some("ref=production") | Some("ref=development-head") => {
                "contract_version: v1".into_response()
            }
            _ => StatusCode::NOT_FOUND.into_response(),
        }
    };
    let router = Router::new()
        .route(&format!("{root}/repository/branches"), get(branches))
        .route(&format!("{root}/repository/tags"), get(tags))
        .route(&format!("{root}/releases"), get(releases))
        .route(&format!("{root}/repository/merge_base"), get(contains))
        .route(
            &format!("{root}/repository/files/unit.yml/raw"),
            get(manifest),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let at = Utc::now().naive_utc();
    let repo = Repository {
        uuid: Uuid::new_v4(),
        icon_uuid: Uuid::new_v4(),
        platform: GitPlatform::Gitlab,
        repository_url: format!("http://{}/team/project.git", listener.local_addr()?),
        is_public_repository: true,
        is_creation_blocked: false,
        cipher_credentials_private_repository: None,
        branches: Vec::new(),
        is_have_front_unit_yml: false,
        front_unit_yml_search: None,
        latest_release: None,
        sync_status: None,
        sync_error: None,
        sync_last_datetime: None,
        create_datetime: at,
        last_update_datetime: at,
        creator_uuid: None,
    };
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let budget = crate::interface_adapters::outbound::http_budget::HttpBudget::new();
    let network = crate::interface_adapters::outbound::outbound_network::OutboundNetwork::new(
        Some(url::Url::parse(&repo.repository_url)?.origin()),
    );
    let outcome = HostingApi::new(Settings, budget, network)
        .snapshot(&repo, None)
        .await;
    server.abort();
    let snapshot = outcome?;
    assert_eq!(snapshot.branches, ["main", "test/unit"]);
    let [published, development, invalid] = snapshot.tag_groups.as_slice() else {
        anyhow::bail!("Expected three tags");
    };
    assert_eq!(published.available_branches, ["main"]);
    assert_eq!(published.tags.len(), 2);
    let release = &published.tags[0];
    assert_eq!(release.tag_name, "v1");
    assert_eq!(
        release.release_publish_datetime.unwrap().to_rfc3339(),
        "2026-01-03T00:00:00+00:00"
    );
    let assets = release.assets.as_ref().unwrap();
    assert_eq!(assets.len(), 1);
    assert_eq!(assets[0].name, "linux.zip");
    assert!(published.tags[1].assets.is_none());
    assert_eq!(development.tags[0].tag_name, "test/v2");
    assert_eq!(development.available_branches, ["test/unit"]);
    assert!(development.unit_yml_file.is_some());
    assert!(invalid.unit_yml_file.is_none());
    Ok(())
}

cases! {
    async reads_gitlab_branch_tags_manifests_and_uploaded_release_assets,
}
