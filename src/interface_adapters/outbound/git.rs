pub mod hosting;
mod worktrees;

use std::collections::{BTreeSet, HashMap};
use std::path::{Path, PathBuf};
use std::process::Stdio;

use anyhow::{Context, Result, ensure};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
};
use uuid::Uuid;

pub use self::worktrees::GitWorktrees;
use crate::entities::devices::firmware::FirmwareRevision;
use crate::use_cases::telemetry::configuration::{RepositoryVersion, VersionSelection};

pub(super) struct GitRevisions<'a> {
    pub cache: &'a Path,
}

struct GitWorktree {
    path: PathBuf,
    branches: BTreeSet<String>,
    tagged: Option<HashMap<String, String>>,
}

impl GitRevisions<'_> {
    pub(super) async fn select(&self, units: &[VersionSelection]) -> Result<HashMap<Uuid, String>> {
        let mut groups = HashMap::<_, Vec<_>>::new();
        for unit in units {
            groups.entry(unit.repo_uuid).or_default().push(unit);
        }
        let mut selected = HashMap::with_capacity(units.len());
        for (repo_uuid, units) in groups {
            let path = self.cache.join(repo_uuid.to_string());
            let Some(mut repository) = GitWorktree::open(path).await? else {
                tracing::warn!(repo = %repo_uuid, "Repository is absent from the local cache");
                continue;
            };
            let mut commits = HashMap::new();
            for unit in units {
                let revision = FirmwareRevision::new(
                    &unit.target_branch,
                    unit.target_commit.as_deref(),
                    unit.is_auto_update_unit,
                    unit.is_only_tag_update,
                    unit.is_compilable_unit,
                );
                let commit = match commits.entry(revision) {
                    std::collections::hash_map::Entry::Occupied(commit) => commit.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        let commit = repository.select(entry.key()).await?;
                        entry.insert(commit)
                    }
                };
                if let Some(commit) = commit {
                    let version = RepositoryVersion {
                        repo_uuid,
                        commit: commit.clone(),
                    };
                    version.validate()?;
                    selected.insert(unit.unit_uuid, version.commit);
                } else {
                    tracing::warn!(unit = %unit.unit_uuid, repo = %repo_uuid, branch = %unit.target_branch, "Cannot select Unit commit from cached Git refs");
                }
            }
        }
        Ok(selected)
    }
}

impl GitWorktree {
    const ORIGIN: &str = "refs/remotes/origin/";
    const TAGS: &str = "refs/tags/";

    async fn open(path: PathBuf) -> Result<Option<Self>> {
        if !tokio::fs::try_exists(path.join(".git")).await?
            && !tokio::fs::try_exists(path.join("HEAD")).await?
        {
            return Ok(None);
        }
        let Some(refs) = Self::read(
            &path,
            &[
                "for-each-ref",
                "--format=%(refname)%09%(symref)",
                Self::ORIGIN,
            ],
        )
        .await?
        else {
            return Ok(None);
        };
        let branches = refs
            .lines()
            .filter_map(|line| {
                let (reference, target) = line.split_once('\t')?;
                if target.is_empty() {
                    reference.strip_prefix(Self::ORIGIN).map(str::to_owned)
                } else {
                    None
                }
            })
            .collect();
        Ok(Some(Self {
            path,
            branches,
            tagged: None,
        }))
    }

    async fn select(&mut self, revision: &FirmwareRevision<'_>) -> Result<Option<String>> {
        let Some(branch) = self.branch(revision.branch) else {
            return Ok(None);
        };
        let commit = self.revision_commit(&branch, revision).await?;
        if let Some(commit) = commit.as_deref()
            && revision.release_required
            && !self.tags().await?.contains_key(commit)
        {
            return Ok(None);
        }
        Ok(commit)
    }

    async fn revision_commit(
        &mut self,
        branch: &str,
        revision: &FirmwareRevision<'_>,
    ) -> Result<Option<String>> {
        if let Some(commit) = revision.pinned {
            return Ok(self
                .contains_commit(branch, commit)
                .await?
                .then(|| commit.to_owned()));
        }
        if revision.tags_only {
            return self.latest_tagged(branch).await;
        }
        Self::read(&self.path, &["rev-list", "--max-count=1", branch, "--"]).await
    }

    fn branch(&self, branch: &str) -> Option<String> {
        self.branches
            .contains(branch)
            .then(|| format!("{}{branch}", Self::ORIGIN))
    }

    async fn contains_commit(&self, branch: &str, commit: &str) -> Result<bool> {
        if !RepositoryVersion::is_commit_id(commit) {
            return Ok(false);
        }
        let reference = format!("{commit}^{{commit}}");
        let resolved = Self::read(
            &self.path,
            &["rev-parse", "--verify", "--end-of-options", &reference],
        )
        .await?;
        if resolved.as_deref() != Some(commit) {
            return Ok(false);
        }
        Ok(
            Self::read(&self.path, &["merge-base", "--is-ancestor", commit, branch])
                .await?
                .is_some(),
        )
    }

    async fn tags(&mut self) -> Result<&HashMap<String, String>> {
        if self.tagged.is_none() {
            let refs = Self::read(
                &self.path,
                &[
                    "for-each-ref",
                    "--sort=refname",
                    "--format=%(objectname)%09%(*objectname)%09%(refname:short)",
                    Self::TAGS,
                ],
            )
            .await?;
            let mut tagged = HashMap::new();
            for line in refs.as_deref().unwrap_or_default().lines() {
                if let Some((direct, rest)) = line.split_once('\t')
                    && let Some((peeled, tag)) = rest.split_once('\t')
                {
                    let commit = if peeled.is_empty() { direct } else { peeled };
                    if RepositoryVersion::is_commit_id(commit) {
                        tagged
                            .entry(commit.to_owned())
                            .or_insert_with(|| tag.to_owned());
                    }
                }
            }
            self.tagged = Some(tagged);
        }
        self.tagged.as_ref().context("Missing cached Git tags")
    }

    async fn latest_tagged(&mut self, branch: &str) -> Result<Option<String>> {
        let path = self.path.clone();
        let tagged = self.tags().await?;
        if tagged.is_empty() {
            return Ok(None);
        }
        let mut child = Self::command(&path, &["rev-list", branch, "--"])
            .stdout(Stdio::piped())
            .spawn()
            .context("Start Git history traversal")?;
        let stdout = child.stdout.take().context("Read Git history")?;
        let mut lines = BufReader::new(stdout).lines();
        while let Some(line) = lines.next_line().await? {
            if tagged.contains_key(&line) {
                child.kill().await.context("Stop Git history traversal")?;
                return Ok(Some(line));
            }
        }
        let status = child.wait().await?;
        ensure!(
            status.code().is_some(),
            "Git history traversal terminated abnormally"
        );
        Ok(None)
    }

    async fn read(path: &Path, arguments: &[&str]) -> Result<Option<String>> {
        let output = Self::command(path, arguments)
            .output()
            .await
            .context("Run Git in the local cache")?;
        ensure!(output.status.code().is_some(), "Git terminated abnormally");
        if !output.status.success() {
            return Ok(None);
        }
        let text = String::from_utf8(output.stdout).context("Decode cached Git refs")?;
        Ok(Some(text.trim_end_matches(['\n', '\r']).to_owned()))
    }

    fn command(path: &Path, arguments: &[&str]) -> Command {
        let mut command = Command::new("git");
        command
            .arg("-C")
            .arg(path)
            .args(arguments)
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stderr(Stdio::null());
        command
    }
}
