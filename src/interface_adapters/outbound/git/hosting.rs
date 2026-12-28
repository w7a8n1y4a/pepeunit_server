use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use futures_util::{StreamExt, TryStreamExt, stream};
use moka::sync::Cache;
use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url, header};
use serde::{Deserialize, de::DeserializeOwned};

use crate::entities::repositories::{FirmwareAsset, GitCredentials, GitPlatform, Repository};
use crate::entities::shared::error_code::ErrorCode;
use crate::interface_adapters::outbound::{
    http_budget::{HttpBudget, LimitedResponse},
    outbound_network::OutboundNetwork,
};
use crate::use_cases::devices::manifest::ManifestFile;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::mutation::{
    GitHosting, GitHostingRuntime, RepositorySnapshot, RepositoryTagGroup, SyncedTag,
};

#[derive(Clone)]
pub struct HostingApi<R> {
    runtime: R,
    clients: Cache<(Duration, Duration, bool), Client>,
    budget: HttpBudget,
    network: OutboundNetwork,
}

struct Project<'a> {
    client: Client,
    timeout: Duration,
    platform: GitPlatform,
    url: Url,
    repository_path: String,
    credentials: Option<&'a GitCredentials>,
    public_github: GitCredentials,
    budget: HttpBudget,
    deadline: tokio::time::Instant,
    retained_bytes: AtomicUsize,
}

struct Ref {
    name: String,
    commit: String,
}

struct Release {
    publish_datetime: DateTime<Utc>,
    assets: Vec<FirmwareAsset>,
}

#[derive(Deserialize)]
struct GitHubRef {
    name: String,
    commit: GitHubCommit,
}

#[derive(Deserialize)]
struct GitHubCommit {
    sha: String,
}

#[derive(Deserialize)]
struct GitLabProject {
    id: u64,
}

#[derive(Deserialize)]
struct GitLabRef {
    name: String,
    commit: GitLabCommit,
}

#[derive(Deserialize)]
struct GitLabCommit {
    id: String,
}

#[derive(Deserialize)]
struct GitHubCompare {
    merge_base_commit: GitHubCommit,
}

#[derive(Deserialize)]
struct GitHubRelease {
    tag_name: String,
    published_at: Option<DateTime<Utc>>,
    draft: bool,
    assets: Vec<GitHubAsset>,
}

#[derive(Deserialize)]
struct GitHubAsset {
    id: u64,
    name: String,
    state: String,
}

#[derive(Deserialize)]
struct GitLabRelease {
    tag_name: String,
    released_at: DateTime<Utc>,
    assets: GitLabAssets,
}

#[derive(Deserialize)]
struct GitLabAssets {
    links: Vec<GitLabLink>,
}

#[derive(Deserialize)]
struct GitLabLink {
    name: String,
    url: String,
    direct_asset_url: Option<String>,
}

impl<R: GitHostingRuntime> HostingApi<R> {
    const COMMIT_REQUESTS: usize = 6;
    const GITHUB_API: &str = "https://api.github.com/repos/";

    pub(crate) fn new(runtime: R, budget: HttpBudget, network: OutboundNetwork) -> Self {
        Self {
            runtime,
            clients: Cache::new(4),
            budget,
            network,
        }
    }

    async fn project<'a>(
        &self,
        platform: GitPlatform,
        source: &str,
        credentials: Option<&'a GitCredentials>,
    ) -> Result<Project<'a>, ApplicationError> {
        let source = Url::parse(source).map_err(|_| request_failed())?;
        let path = source.path().trim_matches('/');
        let path = path.strip_suffix(".git").unwrap_or(path);
        let url = match platform {
            GitPlatform::Github => format!("{}{path}", Self::GITHUB_API),
            GitPlatform::Gitlab => format!(
                "{}/api/v4/projects/{}",
                source.origin().ascii_serialization(),
                path.replace('/', "%2F")
            ),
        };
        let url = Url::parse(&url).map_err(|_| request_failed())?;
        let private = self
            .network
            .permits_private(&url)
            .map_err(|_| request_failed())?;
        let settings = self.runtime.git_hosting_settings().await?;
        let client = self
            .clients
            .try_get_with(
                (settings.connect_timeout, settings.timeout, private),
                || {
                    OutboundNetwork::client(private)
                        .connect_timeout(settings.connect_timeout)
                        .read_timeout(settings.timeout)
                        .user_agent("pepeunit")
                        .redirect(reqwest::redirect::Policy::none())
                        .build()
                        .map_err(reqwest::Error::without_url)
                },
            )
            .map_err(|error| anyhow::anyhow!("Initialize Git hosting HTTP client: {error}"))?;
        Ok(Project {
            client,
            timeout: settings.timeout,
            platform,
            url,
            repository_path: format!("/{path}"),
            credentials,
            public_github: settings.github,
            budget: self.budget.clone(),
            deadline: tokio::time::Instant::now() + self.budget.deadline,
            retained_bytes: AtomicUsize::new(RepositorySnapshot::MAX_BYTES),
        })
    }
}

impl<R: GitHostingRuntime> GitHosting for HostingApi<R> {
    async fn validate_credentials(
        &self,
        platform: GitPlatform,
        url: &str,
        credentials: &GitCredentials,
    ) -> bool {
        let Ok(project) = self.project(platform, url, Some(credentials)).await else {
            return false;
        };
        project
            .send(project.request("", "application/json"))
            .await
            .is_ok_and(|response| response.status().is_success())
    }

    async fn snapshot(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> Result<RepositorySnapshot, ApplicationError> {
        let project = self
            .project(repo.platform, &repo.repository_url, credentials)
            .await?;
        Self::snapshot_project(project, None).await
    }
}

impl<R: GitHostingRuntime> HostingApi<R> {
    async fn snapshot_project(
        project: Project<'_>,
        required: Option<HashSet<&str>>,
    ) -> Result<RepositorySnapshot, ApplicationError> {
        let (branches, tags, mut releases) = tokio::try_join!(
            project.refs("branches"),
            project.refs("tags"),
            project.releases()
        )?;
        let mut commits = BTreeMap::<String, Vec<SyncedTag>>::new();
        for tag in tags {
            if required
                .as_ref()
                .is_some_and(|tags| !tags.contains(tag.name.as_str()))
            {
                continue;
            }
            let release = releases.remove(&tag.name);
            commits.entry(tag.commit).or_default().push(SyncedTag {
                tag_name: tag.name,
                release_publish_datetime: release.as_ref().map(|release| release.publish_datetime),
                assets: release.map(|release| release.assets),
            });
        }
        let mut tag_groups: Vec<RepositoryTagGroup> = stream::iter(
            commits
                .into_iter()
                .map(|(commit, tags)| project.tag_group(&branches, commit, tags)),
        )
        .buffered(Self::COMMIT_REQUESTS)
        .try_collect()
        .await?;
        let now = Utc::now();
        tag_groups.sort_by_key(|group| {
            std::cmp::Reverse(
                group
                    .tags
                    .iter()
                    .filter_map(|tag| tag.release_publish_datetime)
                    .filter(|date| *date <= now)
                    .max(),
            )
        });
        Ok(RepositorySnapshot {
            branches: branches.into_iter().map(|branch| branch.name).collect(),
            tag_groups,
        })
    }
}

impl Project<'_> {
    fn reserve_snapshot(&self, bytes: usize) -> Result<(), Fault> {
        self.retained_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(bytes)
            })
            .map(|_| ())
            .map_err(|_| {
                Fault::invalid(
                    ErrorCode::HttpResultTooLarge,
                    "Git repository snapshot exceeds the instance size limit",
                )
            })
    }

    async fn tag_group(
        &self,
        branches: &[Ref],
        commit: String,
        tags: Vec<SyncedTag>,
    ) -> Result<RepositoryTagGroup, ApplicationError> {
        let (unit_yml_file, available_branches) =
            tokio::try_join!(self.manifest(&commit), async {
                let mut matching = Vec::new();
                for branch in branches {
                    if self.contains(&branch.commit, &commit).await? {
                        self.reserve_snapshot(branch.name.len())?;
                        matching.push(branch.name.clone());
                    }
                }
                Ok(matching)
            },)?;
        Ok(RepositoryTagGroup {
            available_branches,
            unit_yml_file,
            tags,
        })
    }

    async fn refs(&self, kind: &str) -> Result<Vec<Ref>, ApplicationError> {
        match self.platform {
            GitPlatform::Github => Ok(self
                .pages::<GitHubRef>(&format!("/{kind}"))
                .await?
                .into_iter()
                .map(|item| Ref {
                    name: item.name,
                    commit: item.commit.sha,
                })
                .collect()),
            GitPlatform::Gitlab => Ok(self
                .pages::<GitLabRef>(&format!("/repository/{kind}"))
                .await?
                .into_iter()
                .map(|item| Ref {
                    name: item.name,
                    commit: item.commit.id,
                })
                .collect()),
        }
    }

    async fn releases(&self) -> Result<HashMap<String, Release>, ApplicationError> {
        match self.platform {
            GitPlatform::Github => Ok(self
                .pages::<GitHubRelease>("/releases")
                .await?
                .into_iter()
                .filter(|release| !release.draft)
                .filter_map(|release| {
                    let publish_datetime = release.published_at?;
                    let assets = release
                        .assets
                        .into_iter()
                        .filter(|asset| asset.state == "uploaded")
                        .map(|asset| FirmwareAsset {
                            name: asset.name,
                            url: format!("{}/releases/assets/{}", self.url, asset.id),
                        })
                        .collect();
                    Some((
                        release.tag_name,
                        Release {
                            publish_datetime,
                            assets,
                        },
                    ))
                })
                .collect()),
            GitPlatform::Gitlab => Ok(self
                .pages::<GitLabRelease>("/releases")
                .await?
                .into_iter()
                .map(|release| {
                    let assets = release
                        .assets
                        .links
                        .into_iter()
                        .map(|link| {
                            let url = link
                                .direct_asset_url
                                .as_deref()
                                .and_then(|url| url.split_once("/-/releases/"))
                                .and_then(|(_, path)| path.split_once("/downloads/"))
                                .map(|(_, path)| {
                                    format!(
                                        "{}/releases/{}/downloads/{path}",
                                        self.url,
                                        utf8_percent_encode(&release.tag_name, NON_ALPHANUMERIC)
                                    )
                                })
                                .unwrap_or(link.url);
                            FirmwareAsset {
                                name: link.name,
                                url,
                            }
                        })
                        .filter(|asset| {
                            Url::parse(&asset.url)
                                .is_ok_and(|url| matches!(url.scheme(), "http" | "https"))
                        })
                        .collect();
                    (
                        release.tag_name,
                        Release {
                            publish_datetime: release.released_at,
                            assets,
                        },
                    )
                })
                .collect()),
        }
    }

    async fn contains(&self, head: &str, tag: &str) -> Result<bool, ApplicationError> {
        if head == tag {
            return Ok(true);
        }
        let request = match self.platform {
            GitPlatform::Github => self
                .request(&format!("/compare/{tag}...{head}"), "application/json")
                .query(&[("per_page", 1)]),
            GitPlatform::Gitlab => self
                .request("/repository/merge_base", "application/json")
                .query(&[("refs[]", tag), ("refs[]", head)]),
        };
        let response = self.send(request).await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(false);
        }
        match self.platform {
            GitPlatform::Github => Ok(Self::decode::<GitHubCompare>(response)
                .await?
                .merge_base_commit
                .sha
                == tag),
            GitPlatform::Gitlab => Ok(Self::decode::<GitLabCommit>(response).await?.id == tag),
        }
    }

    async fn manifest(&self, object: &str) -> Result<Option<Vec<u8>>, ApplicationError> {
        let (path, accept) = match self.platform {
            GitPlatform::Github => (
                format!("/contents/{}", ManifestFile::NAME),
                "application/vnd.github.raw+json",
            ),
            GitPlatform::Gitlab => (
                format!("/repository/files/{}/raw", ManifestFile::NAME),
                "application/octet-stream",
            ),
        };
        let response = self
            .send(self.request(&path, accept).query(&[("ref", object)]))
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let mut response = Self::check(response)?;
        let mut content = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(http_error)? {
            let remaining = ManifestFile::MAX_BYTES + 1 - content.len();
            let prefix = &chunk[..chunk.len().min(remaining)];
            self.reserve_snapshot(prefix.len())?;
            content.extend_from_slice(prefix);
            if content.len() > ManifestFile::MAX_BYTES {
                break;
            }
        }
        Ok(Some(content))
    }

    async fn pages<T: DeserializeOwned>(&self, path: &str) -> Result<Vec<T>, ApplicationError> {
        const PAGE_SIZE: usize = 100;
        let mut items = Vec::new();
        for page in 1..=self.budget.maximum_pages {
            let response = self
                .send(
                    self.request(path, "application/json")
                        .query(&[("page", page), ("per_page", PAGE_SIZE)]),
                )
                .await?;
            if response.status() == StatusCode::CONFLICT && matches!(path, "/branches" | "/tags") {
                return Ok(items);
            }
            let bytes = Self::json_bytes(response).await?;
            self.reserve_snapshot(bytes.len())?;
            let mut next: Vec<T> = Self::parse_json(&bytes)?;
            let more = next.len() == PAGE_SIZE;
            items.append(&mut next);
            if !more {
                return Ok(items);
            }
        }
        Err(Fault::invalid(
            ErrorCode::HttpResultTooLarge,
            "Git listing exceeds the instance page limit",
        )
        .into())
    }

    fn request(&self, suffix: &str, accept: &str) -> RequestBuilder {
        let url = format!("{}{suffix}", self.url);
        self.auth(
            self.client
                .get(url)
                .header(header::ACCEPT, accept)
                .timeout(self.timeout),
        )
    }

    fn auth(&self, request: RequestBuilder) -> RequestBuilder {
        match self.platform {
            GitPlatform::Github => match self.credentials.or_else(|| {
                (!self.public_github.pat_token.is_empty()).then_some(&self.public_github)
            }) {
                Some(credentials) => request.bearer_auth(&credentials.pat_token),
                None => request,
            },
            GitPlatform::Gitlab => match self.credentials {
                Some(credentials) => request.header("PRIVATE-TOKEN", &credentials.pat_token),
                None => request,
            },
        }
    }

    async fn send(&self, request: RequestBuilder) -> Result<LimitedResponse, ApplicationError> {
        let mut request = request.build().map_err(http_error)?;
        for _ in 0..10 {
            let remaining = self
                .deadline
                .saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(Fault::git_platform_invalid(
                    ErrorCode::GitPlatformTimeout,
                    "Git hosting operation timed out",
                )
                .into());
            }
            let timeout = self.timeout.min(remaining);
            let permit = self.budget.acquire(request.url(), timeout).await?;
            let remaining = self
                .deadline
                .saturating_duration_since(tokio::time::Instant::now());
            *request.timeout_mut() = Some(timeout.min(remaining));
            let response = self
                .client
                .execute(request.try_clone().ok_or_else(request_failed)?)
                .await
                .map_err(http_error)?;
            if !response.status().is_redirection() {
                return Ok(LimitedResponse::new(response, permit));
            }
            let url = Self::redirect_url(&response)?;
            if url.origin() != self.url.origin() {
                break;
            }
            *request.url_mut() = url;
        }
        Err(request_failed().into())
    }

    fn redirect_url(response: &Response) -> Result<Url, Fault> {
        let location = response
            .headers()
            .get(header::LOCATION)
            .and_then(|location| location.to_str().ok())
            .ok_or_else(request_failed)?;
        let url = response
            .url()
            .join(location)
            .map_err(|_| request_failed())?;
        if !url.username().is_empty() || url.password().is_some() {
            return Err(request_failed());
        }
        Ok(url)
    }

    fn hosts_asset(&self, url: &Url, project_id: Option<u64>) -> bool {
        if url.origin() != self.url.origin() {
            return false;
        }
        let path = url.path();
        match self.platform {
            GitPlatform::Github => path.contains("/releases/assets/"),
            GitPlatform::Gitlab => {
                let api_suffix = path.strip_prefix(self.url.path()).or_else(|| {
                    let prefix = format!("/api/v4/projects/{}", project_id?);
                    path.strip_prefix(&prefix)
                });
                api_suffix.is_some_and(|suffix| {
                    suffix.starts_with("/packages/generic/")
                        || (suffix.starts_with("/releases/") && suffix.contains("/downloads/"))
                        || (suffix.starts_with("/jobs/") && suffix.contains("/artifacts"))
                }) || path
                    .strip_prefix(&self.repository_path)
                    .is_some_and(|suffix| {
                        suffix.starts_with("/uploads/")
                            || (suffix.starts_with("/-/jobs/") && suffix.contains("/artifacts/"))
                    })
            }
        }
    }

    fn check(response: LimitedResponse) -> Result<LimitedResponse, Fault> {
        match response.status() {
            status if status.is_success() => Ok(response),
            StatusCode::TOO_MANY_REQUESTS => Err(Fault::git_platform_invalid(
                ErrorCode::GitPlatformRateLimit,
                "Git hosting API rate limit exceeded",
            )),
            StatusCode::FORBIDDEN
                if response
                    .headers()
                    .get("x-ratelimit-remaining")
                    .is_some_and(|remaining| remaining == "0") =>
            {
                Err(Fault::git_platform_invalid(
                    ErrorCode::GitPlatformRateLimit,
                    "Git hosting API rate limit exceeded",
                ))
            }
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Err(Fault::git_platform_invalid(
                ErrorCode::GitPlatformInvalidCredentials,
                "Git hosting credentials were rejected",
            )),
            StatusCode::NOT_FOUND => Err(Fault::git_invalid(
                ErrorCode::GitRepoNotExist,
                "Git hosting resource not found",
            )),
            _ => Err(request_failed()),
        }
    }

    async fn decode<T: DeserializeOwned>(response: LimitedResponse) -> Result<T, ApplicationError> {
        Self::parse_json(&Self::json_bytes(response).await?)
    }

    fn parse_json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, ApplicationError> {
        Ok(serde_json::from_slice(bytes).context("Decode Git hosting response")?)
    }

    async fn json_bytes(response: LimitedResponse) -> Result<Vec<u8>, ApplicationError> {
        const MAXIMUM_JSON_BYTES: usize = 8 * 1024 * 1024;
        let mut response = Self::check(response)?;
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(http_error)? {
            if bytes.len().saturating_add(chunk.len()) > MAXIMUM_JSON_BYTES {
                return Err(Fault::invalid(
                    ErrorCode::HttpResultTooLarge,
                    "Git hosting response is too large",
                )
                .into());
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(bytes)
    }
}

fn request_failed() -> Fault {
    Fault::git_platform_invalid(
        ErrorCode::GitPlatformRequestFailed,
        "External git platform request failed",
    )
}

fn http_error(error: reqwest::Error) -> Fault {
    if error.is_timeout() {
        Fault::git_platform_invalid(
            ErrorCode::GitPlatformTimeout,
            "External git platform request timed out",
        )
    } else {
        request_failed()
    }
}

pub enum AssetBody {
    Data(LimitedResponse),
    Redirect(Url),
}

impl<R: GitHostingRuntime> crate::use_cases::devices::firmware::artifacts::FirmwareAssets
    for HostingApi<R>
{
    type Body = AssetBody;

    async fn download(
        &self,
        repo: &Repository,
        asset: &FirmwareAsset,
        credentials: Option<&GitCredentials>,
    ) -> Result<AssetBody, ApplicationError> {
        let project = self
            .project(repo.platform, &repo.repository_url, credentials)
            .await?;
        Self::project_asset(project, repo.platform, asset).await
    }
}

impl<R: GitHostingRuntime> HostingApi<R> {
    async fn project_asset(
        project: Project<'_>,
        platform: GitPlatform,
        asset: &FirmwareAsset,
    ) -> Result<AssetBody, ApplicationError> {
        let mut url = Url::parse(&asset.url).map_err(|_| request_failed())?;
        let project_id = if matches!(platform, GitPlatform::Gitlab)
            && url.origin() == project.url.origin()
            && !project.hosts_asset(&url, None)
        {
            let response = project
                .send(project.request("", "application/json"))
                .await?;
            Some(Project::decode::<GitLabProject>(response).await?.id)
        } else {
            None
        };
        for _ in 0..10 {
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(request_failed().into());
            }
            if !project.hosts_asset(&url, project_id) {
                return Ok(AssetBody::Redirect(url));
            }
            let request = project.auth(
                project
                    .client
                    .get(url.clone())
                    .header(header::ACCEPT, "application/octet-stream"),
            );
            let permit = project.budget.acquire(&url, project.timeout).await?;
            let response = tokio::time::timeout(project.timeout, request.send())
                .await
                .map_err(|_| {
                    Fault::git_platform_invalid(
                        ErrorCode::GitPlatformTimeout,
                        "Git hosting asset connection timed out",
                    )
                })?
                .map_err(http_error)?;
            if !response.status().is_redirection() {
                return Ok(AssetBody::Data(Project::check(LimitedResponse::new(
                    response, permit,
                ))?));
            }
            url = Project::redirect_url(&response)?;
        }
        Err(request_failed().into())
    }
}

use crate::{entities::account_migration::ArchiveRepo, use_cases::account_migration::ArchiveGit};

impl<R: GitHostingRuntime> ArchiveGit for HostingApi<R> {
    async fn read_repo(&self, repo: &ArchiveRepo) -> Result<RepositorySnapshot, ApplicationError> {
        if let Some(credentials) = repo.credentials.as_ref()
            && !self
                .validate_credentials(repo.platform, &repo.url, credentials)
                .await
        {
            return Err(Fault::git_platform_invalid(
                ErrorCode::GitPlatformInvalidCredentials,
                "Private repository access denied",
            )
            .into());
        }
        let project = self
            .project(repo.platform, &repo.url, repo.credentials.as_ref())
            .await?;
        Self::snapshot_project(
            project,
            Some(repo.tags.iter().map(|tag| tag.name.as_str()).collect()),
        )
        .await
    }

    async fn check_asset(
        &self,
        repo: &ArchiveRepo,
        asset: &FirmwareAsset,
    ) -> Result<(), ApplicationError> {
        let project = self
            .project(repo.platform, &repo.url, repo.credentials.as_ref())
            .await?;
        let timeout = project.timeout;
        let mut response = match Self::project_asset(project, repo.platform, asset).await? {
            AssetBody::Data(data) => data,
            AssetBody::Redirect(mut url) => {
                let mut found = None;
                for _ in 0..10 {
                    let private = self
                        .network
                        .permits_private(&url)
                        .map_err(|_| request_failed())?;
                    let client = OutboundNetwork::client(private)
                        .redirect(reqwest::redirect::Policy::none())
                        .timeout(timeout)
                        .build()
                        .map_err(http_error)?;
                    let permit = self.budget.acquire(&url, timeout).await?;
                    let data = client
                        .get(url.clone())
                        .header(header::RANGE, "bytes=0-0")
                        .send()
                        .await
                        .map_err(http_error)?;
                    if data.status().is_redirection() {
                        url = Project::redirect_url(&data)?;
                    } else {
                        found = Some(Project::check(LimitedResponse::new(data, permit))?);
                        break;
                    }
                }
                found.ok_or_else(request_failed)?
            }
        };
        if response
            .chunk()
            .await
            .map_err(http_error)?
            .is_none_or(|chunk| chunk.is_empty())
        {
            return Err(request_failed().into());
        }
        Ok(())
    }
}
