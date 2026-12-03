use std::time::Duration;

use anyhow::{Context, Result};
use moka::sync::Cache;
use reqwest::{Client, RequestBuilder, StatusCode, Url};
use serde::{Deserialize, de::DeserializeOwned};

use crate::entities::repositories::{
    FirmwarePlatform, FirmwareReleases, GitCredentials, GitPlatform, Repository,
};
use crate::entities::shared::error_code::ErrorCode;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::repositories::mutation::{GitHosting, GitHostingRuntime};

#[derive(Clone)]
pub struct HostingApi<R> {
    runtime: R,
    clients: Cache<Duration, Client>,
}

struct Project<'a> {
    client: Client,
    timeout: Duration,
    platform: GitPlatform,
    base: String,
    path: String,
    credentials: Option<&'a GitCredentials>,
    public_github: GitCredentials,
}

#[derive(Deserialize)]
struct ProjectInfo {
    id: Option<i64>,
    size: Option<i64>,
    statistics: Option<ProjectStatistics>,
}

#[derive(Deserialize)]
struct ProjectStatistics {
    repository_size: i64,
}

#[derive(Deserialize)]
struct GithubRelease {
    tag_name: String,
    assets: Vec<GithubAsset>,
}

#[derive(Deserialize)]
struct GithubAsset {
    name: String,
    browser_download_url: String,
}

#[derive(Deserialize)]
struct GitlabRelease {
    tag_name: String,
    assets: GitlabAssets,
}

#[derive(Deserialize)]
struct GitlabAssets {
    sources: Vec<GitlabSource>,
    links: Vec<GitlabLink>,
}

#[derive(Deserialize)]
struct GitlabSource {
    format: String,
    url: String,
}

#[derive(Deserialize)]
struct GitlabLink {
    name: String,
    url: String,
}

impl<R: GitHostingRuntime> HostingApi<R> {
    const GITHUB_API: &str = "https://api.github.com/repos/";
    const USER_AGENT: &str = "pepeunit";

    pub fn new(runtime: R) -> Self {
        Self {
            runtime,
            clients: Cache::new(4),
        }
    }

    async fn project<'a>(
        &self,
        platform: GitPlatform,
        source: &str,
        credentials: Option<&'a GitCredentials>,
    ) -> Result<Project<'a>, ApplicationError> {
        let settings = self.runtime.git_hosting_settings().await?;
        let client = self
            .clients
            .try_get_with(settings.connect_timeout, || {
                Client::builder()
                    .connect_timeout(settings.connect_timeout)
                    .user_agent(Self::USER_AGENT)
                    .redirect(reqwest::redirect::Policy::limited(20))
                    .build()
                    .map_err(reqwest::Error::without_url)
            })
            .map_err(|error| anyhow::anyhow!("Initialize Git hosting HTTP client: {error}"))?;
        let name = source
            .split('/')
            .skip(3)
            .collect::<Vec<_>>()
            .join("/")
            .replace(".git", "");
        let (base, path) = match platform {
            GitPlatform::Github => (Self::GITHUB_API.into(), name),
            GitPlatform::Gitlab => {
                let url = Url::parse(source).map_err(|_| request_failed())?;
                (
                    format!("{}/api/v4/projects/", url.origin().ascii_serialization()),
                    name.replace('/', "%2F"),
                )
            }
        };
        Ok(Project {
            client,
            timeout: settings.timeout,
            platform,
            base,
            path,
            credentials,
            public_github: settings.github,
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
        match self.project(platform, url, Some(credentials)).await {
            Ok(project) => project.id().await.is_ok(),
            Err(_) => false,
        }
    }

    async fn remote_size(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> Result<i64, ApplicationError> {
        let project = self
            .project(repo.platform, &repo.repository_url, credentials)
            .await?;
        match repo.platform {
            GitPlatform::Github => {
                let (status, info): (_, ProjectInfo) =
                    project.get(project.request(&project.path)).await?;
                let size = info.size.ok_or_else(|| {
                    if status == StatusCode::FORBIDDEN {
                        Fault::git_platform_invalid(
                            ErrorCode::GitPlatformRateLimit,
                            "Rate limit external API",
                        )
                    } else {
                        invalid_credentials()
                    }
                })?;
                Ok(size
                    .checked_mul(1024)
                    .context("GitHub repository size exceeds i64")?)
            }
            GitPlatform::Gitlab => {
                let id = project.id().await?;
                if credentials.is_none() {
                    return Ok(0);
                }
                let (_, info): (_, ProjectInfo) = project
                    .get(
                        project
                            .request(&id.to_string())
                            .query(&[("statistics", "true")]),
                    )
                    .await?;
                Ok(info
                    .statistics
                    .ok_or_else(invalid_credentials)?
                    .repository_size)
            }
        }
    }

    async fn releases(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> Result<FirmwareReleases, ApplicationError> {
        let project = self
            .project(repo.platform, &repo.repository_url, credentials)
            .await?;
        match repo.platform {
            GitPlatform::Github => {
                let (_, releases): (_, Vec<GithubRelease>) = project
                    .get(project.request(&format!("{}/releases", project.path)))
                    .await?;
                Ok(releases
                    .into_iter()
                    .map(|release| {
                        (
                            release.tag_name,
                            release
                                .assets
                                .into_iter()
                                .map(|asset| FirmwarePlatform {
                                    name: asset.name,
                                    link: asset.browser_download_url,
                                })
                                .collect(),
                        )
                    })
                    .collect())
            }
            GitPlatform::Gitlab => project.gitlab_releases().await,
        }
    }
}

impl Project<'_> {
    async fn id(&self) -> Result<i64, ApplicationError> {
        let (_, info): (_, ProjectInfo) = self.get(self.request(&self.path)).await?;
        Ok(info.id.ok_or_else(invalid_credentials)?)
    }

    async fn gitlab_releases(&self) -> Result<FirmwareReleases, ApplicationError> {
        const PAGE_SIZE: usize = 100;
        let id = self.id().await?;
        let path = format!("{id}/releases");
        let mut page = 1;
        let mut output = FirmwareReleases::new();
        loop {
            let request = self
                .request(&path)
                .query(&[("page", page), ("per_page", PAGE_SIZE)]);
            let (_, releases): (_, Vec<GitlabRelease>) = self.get(request).await?;
            let count = releases.len();
            for release in releases {
                let assets = release
                    .assets
                    .sources
                    .into_iter()
                    .map(|source| FirmwarePlatform {
                        name: source.format,
                        link: source.url,
                    })
                    .chain(
                        release
                            .assets
                            .links
                            .into_iter()
                            .map(|link| FirmwarePlatform {
                                name: link.name,
                                link: link.url,
                            }),
                    )
                    .collect();
                output.insert(release.tag_name, assets);
            }
            if count < PAGE_SIZE {
                return Ok(output);
            }
            page += 1;
        }
    }

    fn request(&self, path: &str) -> RequestBuilder {
        let request = self
            .client
            .get(format!("{}{path}", self.base))
            .timeout(self.timeout);
        match self.platform {
            GitPlatform::Github => {
                let request =
                    request.header(reqwest::header::ACCEPT, "application/vnd.github.v3+json");
                let credentials = self.credentials.or_else(|| {
                    (!self.public_github.username.is_empty()
                        && !self.public_github.pat_token.is_empty())
                    .then_some(&self.public_github)
                });
                if let Some(credentials) = credentials {
                    request.basic_auth(&credentials.username, Some(&credentials.pat_token))
                } else {
                    request
                }
            }
            GitPlatform::Gitlab => {
                if let Some(credentials) = self.credentials {
                    request.header("PRIVATE-TOKEN", &credentials.pat_token)
                } else {
                    request
                }
            }
        }
    }

    async fn get<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
    ) -> Result<(StatusCode, T), ApplicationError> {
        let response = request.send().await.map_err(http_error)?;
        let status = response.status();
        let bytes = response.bytes().await.map_err(http_error)?;
        Ok((
            status,
            serde_json::from_slice(&bytes).context("Decode Git hosting response")?,
        ))
    }
}

fn invalid_credentials() -> Fault {
    Fault::git_platform_invalid(
        ErrorCode::GitPlatformInvalidCredentials,
        "Invalid Credentials",
    )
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
