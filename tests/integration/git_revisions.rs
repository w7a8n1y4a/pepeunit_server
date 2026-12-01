use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail, ensure};
use chrono::Utc;
use pepeunit::entities::devices::firmware::FirmwareRevision;
use pepeunit::entities::repositories::{GitPlatform, Repository};
use pepeunit::entities::shared::error_code::ErrorCode;
use pepeunit::interface_adapters::outbound::git::GitWorktrees;
use pepeunit::interface_adapters::outbound::processor_configuration::CachedGitDefinitions;
use pepeunit::interface_adapters::outbound::security::repository_vault::EncryptedRepositoryVault;
use pepeunit::use_cases::errors::ApplicationError;
use pepeunit::use_cases::repositories::{GitRuntime, RepositoryWorktrees};
use pepeunit::use_cases::telemetry::configuration::{RepositoryDefinitions, VersionSelection};
use uuid::Uuid;

#[tokio::test]
async fn selects_head_tags_and_full_pins_from_the_requested_remote_branch() -> Result<()> {
    let cache = tempfile::tempdir()?;
    let uuid = Uuid::new_v4();
    let repo = cache.path().join(uuid.to_string());
    std::fs::create_dir(&repo)?;

    git(&repo, &["init", "--initial-branch=main"])?;
    git(&repo, &["commit", "--allow-empty", "-m", "release"])?;
    let tagged = git(&repo, &["rev-parse", "HEAD"])?;
    git(&repo, &["tag", "--annotate", "-m", "v1", "v1"])?;
    git(&repo, &["tag", "v1-alt"])?;

    git(&repo, &["commit", "--allow-empty", "-m", "next"])?;
    let head = git(&repo, &["rev-parse", "HEAD"])?;
    git(&repo, &["update-ref", "refs/remotes/origin/main", &head])?;
    git(
        &repo,
        &[
            "symbolic-ref",
            "refs/remotes/origin/HEAD",
            "refs/remotes/origin/main",
        ],
    )?;

    git(&repo, &["switch", "-c", "other", &tagged])?;
    git(&repo, &["commit", "--allow-empty", "-m", "elsewhere"])?;
    let unlinked = git(&repo, &["rev-parse", "HEAD"])?;
    git(&repo, &["tag", "outside-branch", &unlinked])?;

    let selection = |branch: &str, pinned: Option<&str>, only_tags, compiled| VersionSelection {
        repo_uuid: uuid,
        unit_uuid: Uuid::new_v4(),
        target_branch: branch.to_owned(),
        is_auto_update_unit: pinned.is_none(),
        target_commit: pinned.map(str::to_owned),
        is_only_tag_update: only_tags,
        is_compilable_unit: compiled,
    };
    let units = [
        selection("main", None, false, false),
        selection("main", None, true, false),
        selection("main", Some(&head), true, false),
        selection("main", Some(&head), false, true),
        selection("main", Some(&tagged), false, true),
        selection("main", Some(&unlinked), false, false),
        selection("main", Some(&head[..10]), false, false),
        selection("HEAD", None, false, false),
    ];
    let adapter = CachedGitDefinitions::new(cache.path().to_path_buf())?;
    let selections = adapter.selected_commits(&units).await?;
    for (unit, expected) in units.iter().zip([
        Some(head.as_str()),
        Some(tagged.as_str()),
        Some(head.as_str()),
        None,
        Some(tagged.as_str()),
        None,
        None,
        None,
    ]) {
        assert_eq!(
            selections.get(&unit.unit_uuid).map(String::as_str),
            expected
        );
    }
    let repository = Repository {
        uuid,
        icon_uuid: Uuid::new_v4(),
        platform: GitPlatform::Gitlab,
        repository_url: String::new(),
        is_public_repository: true,
        cipher_credentials_private_repository: None,
        releases_data: None,
        local_repository_size: 0,
        is_have_front_unit_yml: false,
        front_unit_yml_search: None,
        sync_status: None,
        sync_error: None,
        sync_last_datetime: None,
        create_datetime: Utc::now().naive_utc(),
        last_update_datetime: Utc::now().naive_utc(),
        creator_uuid: None,
    };
    let worktrees = GitWorktrees::new(
        cache.path().to_path_buf(),
        CachedRuntime,
        EncryptedRepositoryVault::new(None),
    );
    assert_eq!(worktrees.cached_branches(uuid).await?, ["main"]);
    assert!(worktrees.cached_branches(Uuid::new_v4()).await?.is_empty());
    let revision = FirmwareRevision::new("main", None, true, true, true);
    let selected = worktrees.select_firmware(&repository, &revision).await?;
    assert_eq!(selected.commit, tagged);
    assert_eq!(selected.tag.as_deref(), Some("v1"));

    let revision = FirmwareRevision::new("main", Some(&unlinked), false, false, false);
    let result = worktrees.select_firmware(&repository, &revision).await;
    assert!(
        matches!(result, Err(ApplicationError::Fault(fault)) if fault.code == ErrorCode::GitRepoCommitNotInBranch)
    );
    assert_eq!(
        worktrees
            .latest_tag(&repository, Some("main"))
            .await?
            .as_deref(),
        Some("v1")
    );
    assert_eq!(
        worktrees
            .commit_tag(&repository, Some("main"), &tagged)
            .await?
            .as_deref(),
        Some("v1")
    );
    assert_eq!(
        worktrees
            .commit_tag(&repository, Some("main"), &unlinked)
            .await?,
        None
    );
    assert_eq!(
        worktrees
            .commit_tag(&repository, Some("main"), &head)
            .await?,
        None
    );
    worktrees.evict(uuid).await?;
    assert!(worktrees.cached_branches(uuid).await?.is_empty());
    Ok(())
}

struct CachedRuntime;

#[tokio::test]
async fn evicts_cached_repository_without_leaving_lock_files() -> Result<()> {
    let cache = tempfile::tempdir()?;
    let uuid = Uuid::new_v4();
    std::fs::create_dir(cache.path().join(uuid.to_string()))?;
    let worktrees = GitWorktrees::new(
        cache.path().to_path_buf(),
        CachedRuntime,
        EncryptedRepositoryVault::new(None),
    );

    tokio::try_join!(worktrees.evict(uuid), worktrees.evict(uuid))?;

    assert!(std::fs::read_dir(cache.path())?.next().is_none());
    Ok(())
}

impl GitRuntime for CachedRuntime {
    async fn http_timeout(&self) -> Result<f64> {
        bail!("The cached Git history must be sufficient")
    }
}

fn git(repo: &Path, args: &[&str]) -> Result<String> {
    let output = Command::new("git")
        .current_dir(repo)
        .args([
            "-c",
            "user.name=Pepeunit Test",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "tag.gpgSign=false",
        ])
        .args(args)
        .output()
        .context("Run Git")?;
    ensure!(
        output.status.success(),
        "Git command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(String::from_utf8(output.stdout)?.trim().to_owned())
}
