use std::borrow::Cow;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use moka::sync::Cache;
use tokio::{
    fs,
    io::{AsyncBufReadExt, BufReader},
    sync::{Mutex, MutexGuard},
};
use uuid::Uuid;

use super::GitWorktree;
use crate::entities::devices::firmware::{FirmwareRevision, FirmwareVersion};
use crate::entities::repositories::{GitCredentials, Repository};
use crate::entities::shared::error_code::ErrorCode;
use crate::interface_adapters::outbound::security::repository_vault::EncryptedRepositoryVault;
use crate::use_cases::devices::firmware::artifacts::FirmwareSources;
use crate::use_cases::errors::{ApplicationError, Fault};
use crate::use_cases::pagination::{Page, Paged};
use crate::use_cases::repositories::mutation::RepositoryFiles;
use crate::use_cases::repositories::{
    BranchFilter, CommitSummary, GitRuntime, RepositoryCredentialVault, RepositoryWorktrees,
};

#[derive(Clone)]
pub struct GitWorktrees<R> {
    cache: Arc<Path>,
    branches: Cache<Uuid, Vec<String>>,
    runtime: R,
    credentials: EncryptedRepositoryVault,
}

impl<R: GitRuntime> FirmwareSources for GitWorktrees<R> {
    async fn checkout_sources(
        &self,
        repository: &Repository,
        commit: &str,
        destination: &Path,
        index: &Path,
    ) -> Result<(), ApplicationError> {
        let directory = self.open(repository).await?.path;
        if !crate::use_cases::telemetry::configuration::RepositoryVersion::is_commit_id(commit) {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoCommitNotFound,
                format!("Commit {commit} not found"),
            )
            .into());
        }
        let status = GitWorktree::command(
            &directory,
            &[
                "-c",
                "core.bare=false",
                "read-tree",
                "--reset",
                "-u",
                commit,
            ],
        )
        .env("GIT_WORK_TREE", destination)
        .env("GIT_INDEX_FILE", index)
        .stdout(Stdio::null())
        .status()
        .await
        .context("Stage firmware sources")?;
        if !status.success() {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoCommitNotFound,
                format!("Commit {commit} not found"),
            )
            .into());
        }
        Ok(())
    }
}

impl<R: GitRuntime> GitWorktrees<R> {
    const CLONE_PREFIX: &str = ".clone-";
    const HTTP_LOW_SPEED: &str = "1000";
    const BRANCH_CACHE_SIZE: u64 = 4096;
    const BRANCH_CACHE_TTL: Duration = Duration::from_secs(30);

    pub fn new(cache: PathBuf, runtime: R, credentials: EncryptedRepositoryVault) -> Self {
        Self {
            cache: Arc::from(cache),
            branches: Cache::builder()
                .max_capacity(Self::BRANCH_CACHE_SIZE)
                .time_to_live(Self::BRANCH_CACHE_TTL)
                .build(),
            runtime,
            credentials,
        }
    }

    async fn open(&self, repo: &Repository) -> Result<GitWorktree, ApplicationError> {
        let path = self.cache.join(repo.uuid.to_string());
        if let Some(worktree) = GitWorktree::open(path.clone()).await? {
            return Ok(worktree);
        }
        let url = self.clone_url(repo)?;
        let timeout = (self.runtime.http_timeout().await? as i64).to_string();
        let _lock = GitWorktree::lock_write(repo.uuid).await;
        if let Some(worktree) = GitWorktree::open(path.clone()).await? {
            return Ok(worktree);
        }
        self.publish_clone(repo.uuid, &path, &url, &timeout).await?;
        GitWorktree::open(path)
            .await?
            .ok_or_else(|| Self::absent().into())
    }

    async fn publish_clone(
        &self,
        uuid: Uuid,
        path: &Path,
        url: &str,
        timeout: &str,
    ) -> Result<(), ApplicationError> {
        fs::create_dir_all(&self.cache)
            .await
            .context("Create Git cache directory")?;
        let cache = self.cache.clone();
        let stage = tokio::task::spawn_blocking(move || {
            tempfile::Builder::new()
                .prefix(Self::CLONE_PREFIX)
                .tempdir_in(&cache)
        })
        .await
        .context("Join Git staging directory creation")?
        .context("Create Git staging directory")?;
        let staged = stage.path().join(uuid.to_string());
        let status = GitWorktree::command(
            &self.cache,
            &[
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "protocol.http.allow=always",
                "clone",
                "--",
                url,
            ],
        )
        .arg(&staged)
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_HTTP_LOW_SPEED_LIMIT", Self::HTTP_LOW_SPEED)
        .env("GIT_HTTP_LOW_SPEED_TIME", timeout)
        .stdout(Stdio::null())
        .status()
        .await
        .context("Clone Git repository")?;
        if !status.success() {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoInvalidUrlOrCredentials,
                "No valid repo_url or credentials",
            )
            .into());
        }

        let _branches = GitWorktree::lock_branch_read(uuid).await;
        self.branches.invalidate(&uuid);
        match fs::remove_dir_all(path).await {
            Ok(()) => {}
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => {
                return Err(anyhow::Error::new(error)
                    .context("Remove invalid Git worktree")
                    .into());
            }
        }
        fs::rename(&staged, path)
            .await
            .context("Publish cloned Git worktree")?;
        Ok(())
    }

    fn clone_url<'a>(&self, repo: &'a Repository) -> Result<Cow<'a, str>, ApplicationError> {
        if repo.is_public_repository {
            return Ok(Cow::Borrowed(&repo.repository_url));
        }
        let entries = self
            .credentials
            .open(repo.cipher_credentials_private_repository.as_deref())?;
        let credentials = entries.first_valid().ok_or_else(Self::absent)?;
        Ok(Self::credential_url(repo, Some(credentials)))
    }

    fn credential_url<'a>(
        repo: &'a Repository,
        credential: Option<&GitCredentials>,
    ) -> Cow<'a, str> {
        let Some(credential) = credential else {
            return Cow::Borrowed(&repo.repository_url);
        };
        Cow::Owned(
            repo.repository_url
                .replace(
                    "https://",
                    &format!("https://{}:{}@", credential.username, credential.pat_token),
                )
                .replace(
                    "http://",
                    &format!("http://{}:{}@", credential.username, credential.pat_token),
                ),
        )
    }

    fn absent() -> Fault {
        Fault::git_invalid(ErrorCode::GitRepoNotExist, "Physic repository not exist")
    }
}

impl<R: GitRuntime> RepositoryFiles for GitWorktrees<R> {
    async fn synchronize(
        &self,
        repo: &Repository,
        credentials: Option<&GitCredentials>,
    ) -> Result<(), ApplicationError> {
        const CACHE_HEAD: &str = "refs/heads/pepeunit-cache-head";
        let path = self.cache.join(repo.uuid.to_string());
        let url = Self::credential_url(repo, credentials);
        let timeout = (self.runtime.http_timeout().await? as i64).to_string();
        let _lock = GitWorktree::lock_write(repo.uuid).await;
        if GitWorktree::open(path.clone()).await?.is_none() {
            return self.publish_clone(repo.uuid, &path, &url, &timeout).await;
        }
        let head = format!("+HEAD*:{CACHE_HEAD}*");
        let status = GitWorktree::command(
            &path,
            &[
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "protocol.http.allow=always",
                "fetch",
                "--atomic",
                "--prune",
                "--update-head-ok",
                "--",
                &url,
                "+refs/heads/*:refs/remotes/origin/*",
                "+refs/tags/*:refs/tags/*",
                &head,
            ],
        )
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_HTTP_LOW_SPEED_LIMIT", Self::HTTP_LOW_SPEED)
        .env("GIT_HTTP_LOW_SPEED_TIME", timeout)
        .stdout(Stdio::null())
        .status()
        .await
        .context("Fetch Git worktree")?;
        {
            let _branches = GitWorktree::lock_branch_read(repo.uuid).await;
            self.branches.invalidate(&repo.uuid);
        }
        if !status.success()
            || GitWorktree::read(&path, &["symbolic-ref", "HEAD", CACHE_HEAD])
                .await?
                .is_none()
        {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoInvalidUrlOrCredentials,
                "No valid repo_url or credentials",
            )
            .into());
        }
        Ok(())
    }

    async fn has_cache(&self, uuid: Uuid) -> Result<bool> {
        match fs::symlink_metadata(self.cache.join(uuid.to_string())).await {
            Ok(_) => Ok(true),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error).context("Check cached Git worktree"),
        }
    }

    async fn cached_size(&self, repo: &Repository) -> Result<i64> {
        let mut size = 0_i64;
        let mut directories = vec![self.cache.join(repo.uuid.to_string())];
        while let Some(path) = directories.pop() {
            let mut directory = fs::read_dir(path)
                .await
                .context("Read Git worktree directory")?;
            while let Some(entry) = directory.next_entry().await? {
                let kind = entry.file_type().await?;
                if kind.is_dir() {
                    directories.push(entry.path());
                } else if let Ok(metadata) = fs::metadata(entry.path()).await
                    && metadata.is_file()
                {
                    size += i64::try_from(metadata.len())?;
                }
            }
        }
        Ok(size)
    }

    async fn discard_cache(&self, uuid: Uuid) -> Result<()> {
        self.evict(uuid).await
    }

    async fn front_commit(&self, repo: &Repository) -> Result<Option<String>, ApplicationError> {
        let worktree = self.open(repo).await?;
        let tag = GitWorktree::read(
            &worktree.path,
            &[
                "for-each-ref",
                "--sort=refname",
                "--sort=-creatordate",
                "--count=1",
                "--format=%(refname)",
                "refs/tags",
            ],
        )
        .await?
        .context("Read the newest repository tag")?;
        let reference = if tag.is_empty() { "HEAD" } else { tag.as_str() };
        let commit = GitWorktree::read(
            &worktree.path,
            &["rev-parse", "--verify", &format!("{reference}^{{commit}}")],
        )
        .await?;
        if commit.is_none() && !tag.is_empty() {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoCommitNotFound,
                format!("Cannot determine front commit for repo {}", repo.uuid),
            )
            .into());
        }
        Ok(commit)
    }

    async fn read_at(
        &self,
        repo: &Repository,
        commit: &str,
        path: &str,
    ) -> Result<Vec<u8>, ApplicationError> {
        let directory = self.open(repo).await?.path;
        if !commit.bytes().all(|byte| byte.is_ascii_hexdigit())
            || commit.is_empty()
            || GitWorktree::read(
                &directory,
                &["rev-parse", "--verify", &format!("{commit}^{{commit}}")],
            )
            .await?
            .is_none()
        {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoCommitNotFound,
                format!("Commit {commit} not found"),
            )
            .into());
        }
        let location = format!("{commit}:{path}");
        let output = GitWorktree::command(&directory, &["cat-file", "blob", &location])
            .output()
            .await
            .context("Read the committed repository file")?;
        if !output.status.success() {
            return Err(Fault::git_invalid(
                ErrorCode::GitRepoFileNotFound,
                format!("File {path} not found in repo commit {commit}"),
            )
            .into());
        }
        Ok(output.stdout)
    }
}

impl<R: GitRuntime> RepositoryWorktrees for GitWorktrees<R> {
    async fn cached_branches(&self, uuid: Uuid) -> Result<Vec<String>> {
        if let Some(branches) = self.branches.get(&uuid) {
            return Ok(branches);
        }
        let _read = GitWorktree::lock_branch_read(uuid).await;
        if let Some(branches) = self.branches.get(&uuid) {
            return Ok(branches);
        }
        let branches: Vec<_> = GitWorktree::open(self.cache.join(uuid.to_string()))
            .await?
            .map(|worktree| worktree.branches.into_iter().collect())
            .unwrap_or_default();
        self.branches.insert(uuid, branches.clone());
        Ok(branches)
    }

    async fn commits(
        &self,
        repo: &Repository,
        filter: &BranchFilter,
        page: Page,
    ) -> Result<Paged<CommitSummary>, ApplicationError> {
        let mut worktree = self.open(repo).await?;
        let branch = worktree.require_branch(Some(&filter.branch))?;
        let needle = filter.search.trim().to_lowercase();
        if needle.is_empty() && !filter.only_tag {
            return Ok(worktree.commit_page(&branch, page).await?);
        }
        Ok(worktree
            .filtered_commits(&branch, &needle, filter.only_tag, page)
            .await?)
    }

    async fn commit_tag(
        &self,
        repo: &Repository,
        branch: Option<&str>,
        commit: &str,
    ) -> Result<Option<String>, ApplicationError> {
        let mut worktree = self.open(repo).await?;
        let Some(branch) = worktree.branch(branch.unwrap_or("None")) else {
            return Ok(None);
        };
        if !worktree.contains_commit(&branch, commit).await? {
            return Ok(None);
        }
        Ok(worktree.tags().await?.get(commit).cloned())
    }

    async fn latest_tag(
        &self,
        repo: &Repository,
        branch: Option<&str>,
    ) -> Result<Option<String>, ApplicationError> {
        let mut worktree = self.open(repo).await?;
        let branch = worktree.require_branch(branch)?;
        let Some(commit) = worktree.latest_tagged(&branch).await? else {
            return Ok(None);
        };
        Ok(worktree.tags().await?.get(&commit).cloned())
    }

    async fn evict(&self, uuid: Uuid) -> Result<()> {
        let _lock = GitWorktree::lock_write(uuid).await;
        let _branches = GitWorktree::lock_branch_read(uuid).await;
        self.branches.invalidate(&uuid);
        let _ = fs::remove_dir_all(self.cache.join(uuid.to_string())).await;
        Ok(())
    }

    async fn select_firmware(
        &self,
        repo: &Repository,
        revision: &FirmwareRevision<'_>,
    ) -> Result<FirmwareVersion, ApplicationError> {
        let mut worktree = self.open(repo).await?;
        let branch = worktree.require_branch(Some(revision.branch))?;
        let commit = worktree
            .revision_commit(&branch, revision)
            .await?
            .ok_or_else(|| {
                if let Some(commit) = revision.pinned {
                    Fault::git_invalid(
                        ErrorCode::GitRepoCommitNotInBranch,
                        format!("Commit {commit} not in branch {}", revision.branch),
                    )
                } else {
                    Fault::git_invalid(
                        ErrorCode::GitRepoVersionMissing,
                        "Version is missing: The tags are not in the repository",
                    )
                }
            })?;
        let tag = worktree.tags().await?.get(&commit).cloned();
        Ok(FirmwareVersion { commit, tag })
    }
}

impl GitWorktree {
    const SUMMARY_FORMAT: &str = "--pretty=%H%x00%s";
    const LOCK_BUCKETS: usize = 64;

    async fn lock_write(uuid: Uuid) -> MutexGuard<'static, ()> {
        static LOCKS: [Mutex<()>; GitWorktree::LOCK_BUCKETS] =
            [const { Mutex::const_new(()) }; GitWorktree::LOCK_BUCKETS];
        let bucket = (uuid.as_u128() % LOCKS.len() as u128) as usize;
        LOCKS[bucket].lock().await
    }

    async fn lock_branch_read(uuid: Uuid) -> MutexGuard<'static, ()> {
        static LOCKS: [Mutex<()>; GitWorktree::LOCK_BUCKETS] =
            [const { Mutex::const_new(()) }; GitWorktree::LOCK_BUCKETS];
        let bucket = (uuid.as_u128() % LOCKS.len() as u128) as usize;
        LOCKS[bucket].lock().await
    }

    fn require_branch(&self, branch: Option<&str>) -> Result<String, Fault> {
        branch
            .and_then(|branch| self.branch(branch))
            .ok_or_else(|| {
                let available = self
                    .branches
                    .iter()
                    .map(|branch| {
                        if branch.contains('\'') {
                            format!("{branch:?}")
                        } else {
                            format!("'{branch}'")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let branch = branch.unwrap_or("None");
                Fault::git_invalid(
                    ErrorCode::GitRepoBranchNotFound,
                    format!("Branch {branch} not found, available: [{available}]"),
                )
            })
    }

    async fn commit_page(&mut self, branch: &str, page: Page) -> Result<Paged<CommitSummary>> {
        let count = Self::read(&self.path, &["rev-list", "--count", branch, "--"])
            .await?
            .context("Count Git commits")?;
        let total_count = count.parse().context("Decode Git commit count")?;
        if page.limit == 0 || page.offset >= total_count {
            return Ok(Paged {
                total_count,
                items: Vec::new(),
            });
        }
        let log = Self::read(
            &self.path,
            &[
                "rev-list",
                Self::SUMMARY_FORMAT,
                &format!("--max-count={}", page.limit),
                &format!("--skip={}", page.offset),
                branch,
                "--",
            ],
        )
        .await?
        .context("Read Git commit page")?;
        let tags = self.tags().await?;
        let items = Self::summaries(&log)
            .map(|(commit, summary)| CommitSummary {
                commit: commit.to_owned(),
                summary: summary.to_owned(),
                tag: tags.get(commit).cloned(),
            })
            .collect();
        Ok(Paged { total_count, items })
    }

    async fn filtered_commits(
        &mut self,
        branch: &str,
        needle: &str,
        only_tag: bool,
        page: Page,
    ) -> Result<Paged<CommitSummary>> {
        let path = self.path.clone();
        let tags = self.tags().await?;
        if only_tag && tags.is_empty() {
            return Ok(Paged {
                total_count: 0,
                items: Vec::new(),
            });
        }
        let mut child = Self::command(&path, &["rev-list", branch, "--"])
            .stdout(Stdio::piped())
            .spawn()
            .context("Start Git commit traversal")?;
        let stdout = child.stdout.take().context("Read Git commit traversal")?;
        let mut lines = BufReader::new(stdout).lines();
        let mut total_count = 0;
        let mut entries = Vec::new();
        while let Some(commit) = lines.next_line().await? {
            let tag = tags.get(&commit);
            if (only_tag && tag.is_none())
                || (!needle.is_empty()
                    && !commit.contains(needle)
                    && !tag.is_some_and(|tag| tag.to_lowercase().contains(needle)))
            {
                continue;
            }
            if total_count >= page.offset && entries.len() < page.limit as usize {
                entries.push(CommitSummary {
                    commit,
                    summary: String::new(),
                    tag: tag.cloned(),
                });
            }
            total_count += 1;
        }
        ensure!(child.wait().await?.success(), "Git commit traversal failed");
        if !entries.is_empty() {
            let mut args = vec!["rev-list", Self::SUMMARY_FORMAT, "--no-walk=unsorted"];
            args.extend(entries.iter().map(|entry| entry.commit.as_str()));
            args.push("--");
            let log = Self::read(&path, &args)
                .await?
                .context("Read filtered Git commit summaries")?;
            let summaries: std::collections::HashMap<_, _> = Self::summaries(&log).collect();
            for item in &mut entries {
                if let Some(summary) = summaries.get(item.commit.as_str()) {
                    item.summary = (*summary).to_owned();
                }
            }
        }
        Ok(Paged {
            total_count,
            items: entries,
        })
    }

    fn summaries(log: &str) -> impl Iterator<Item = (&str, &str)> {
        log.split('\n').filter_map(|line| line.split_once('\0'))
    }
}
