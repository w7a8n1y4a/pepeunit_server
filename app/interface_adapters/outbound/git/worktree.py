import contextlib
import fcntl
import os
import shutil
import tempfile
from collections.abc import Iterator
from pathlib import Path

from git import Blob, Git
from git import Repo as GitRepo
from git.exc import (
    BadName,
    BadObject,
    GitCommandError,
    InvalidGitRepositoryError,
    NoSuchPathError,
)
from pathspec import PathSpec
from pathspec.patterns import GitWildMatchPattern

from app.entities.devices.firmware_contract import StaticRepoFileName
from app.entities.repositories.repository import Repo
from app.entities.shared.error_codes import ErrorCode
from app.use_cases.identity.ports.credentials import RepositoryCredentialVault
from app.use_cases.repositories.ports.platform import (
    GitPlatform as GitPlatformGateway,
)
from app.use_cases.repositories.ports.worktrees import GitRevision
from app.use_cases.repositories.shared.location import LocalGitProject
from app.use_cases.shared.errors import GitRepoError
from app.use_cases.shared.ports.configuration import InstanceConfiguration


class GitRepoRepository:
    COMMIT_FORMAT = "%H%x00%s"
    REMOTE_BRANCH_REFS = "refs/remotes/origin/"
    CACHE_HEAD_REF = "refs/heads/pepeunit-cache-head"
    LOCK_BUCKETS = 64

    def __init__(
        self,
        credentials: RepositoryCredentialVault,
        platforms: GitPlatformGateway,
        *,
        cache_directory: Path,
        runtime: InstanceConfiguration,
        local_only: bool = False,
    ) -> None:
        self.credentials = credentials
        self.platforms = platforms
        self.cache_directory = cache_directory
        self.runtime = runtime
        self.local_only = local_only

    def worktree_path(self, repo: Repo | LocalGitProject) -> Path:
        return self.cache_directory / str(repo.uuid)

    @classmethod
    def origin(cls, branch: str) -> str:
        return f"{cls.REMOTE_BRANCH_REFS}{branch}"

    @staticmethod
    def parse_commits(rev_list: str) -> list[dict]:
        commits = []
        for line in rev_list.strip().split("\n"):
            commit, separator, summary = line.partition("\0")
            if separator:
                commits.append({"commit": commit, "summary": summary})
        return commits

    @staticmethod
    def find_worktree(path: Path) -> GitRepo | None:
        try:
            return GitRepo(path)
        except InvalidGitRepositoryError, NoSuchPathError:
            return None

    def sync(self, repo: Repo, url: str) -> None:
        worktree_path = self.worktree_path(repo)
        timeout = str(int(float(self.runtime.get().pu_instance_http_timeout)))
        git_env = {
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_HTTP_LOW_SPEED_LIMIT": "1000",
            "GIT_HTTP_LOW_SPEED_TIME": timeout,
        }

        with self.lock_worktree(repo):
            git_repo = self.find_worktree(worktree_path)
            try:
                if git_repo is None:
                    self.publish_clone(worktree_path, url, git_env)
                    return

                git_repo.git.fetch(
                    "--atomic",
                    "--prune",
                    "--update-head-ok",
                    "--",
                    url,
                    f"+refs/heads/*:{self.REMOTE_BRANCH_REFS}*",
                    "+refs/tags/*:refs/tags/*",
                    f"+HEAD*:{self.CACHE_HEAD_REF}*",
                    env=git_env,
                )
                git_repo.git.symbolic_ref("HEAD", self.CACHE_HEAD_REF)
            except GitCommandError:
                msg = "No valid repo_url or credentials"
                raise GitRepoError(
                    msg, code=ErrorCode.GIT_REPO_INVALID_URL_OR_CREDENTIALS
                ) from None

    @contextlib.contextmanager
    def lock_worktree(self, repo: Repo) -> Iterator[None]:
        directory = self.cache_directory
        directory.mkdir(parents=True, exist_ok=True)
        bucket = repo.uuid.int % self.LOCK_BUCKETS
        with (directory / f".sync-{bucket}.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    @staticmethod
    def publish_clone(path: Path, url: str, git_env: dict[str, str]) -> None:
        with tempfile.TemporaryDirectory(
            dir=path.parent, prefix=".clone-"
        ) as directory:
            staged = Path(directory) / path.name
            GitRepo.clone_from(url, staged, env=git_env)
            shutil.rmtree(path, ignore_errors=True)
            staged.replace(path)

    def get_cloning_url(self, repo: Repo) -> str:
        credentials = None
        if not repo.is_public_repository:
            credentials = self.credentials.open(
                repo.cipher_credentials_private_repository
            ).first_valid()
            if credentials is None:
                msg = "Physic repository not exist"
                raise GitRepoError(msg, code=ErrorCode.GIT_REPO_NOT_EXIST)

        return self.platforms.client(repo, credentials).get_cloning_url()

    def local_repository_size(self, repo: Repo) -> int:
        path = self.worktree_path(repo)
        return sum(
            file.stat().st_size for file in path.rglob("*") if file.is_file()
        )

    def get_local_repo(self) -> list[str]:
        path = self.cache_directory
        return [
            name
            for name in os.listdir(path)
            if os.path.isdir(os.path.join(path, name))
        ]

    def checkout_firmware_sources(
        self, repo: Repo, commit: str, destination: Path
    ) -> None:
        git_repo = self.get_repo(repo)
        work_tree = destination.resolve()
        with tempfile.TemporaryDirectory(dir=work_tree.parent) as git_dir:
            shutil.copytree(git_repo.git_dir, git_dir, dirs_exist_ok=True)
            Git(str(work_tree)).checkout(
                commit,
                force=True,
                env={"GIT_DIR": git_dir, "GIT_WORK_TREE": str(work_tree)},
            )

        for path in work_tree.rglob("*"):
            if path.is_symlink() and (
                path.readlink().is_absolute()
                or not path.resolve().is_relative_to(work_tree)
            ):
                name = path.relative_to(work_tree)
                msg = f"Firmware symlink {name} points outside the source tree"
                raise GitRepoError(msg, code=ErrorCode.GIT_REPO_FILE_NOT_FOUND)

        self.apply_pepeignore(
            str(work_tree), str(work_tree / StaticRepoFileName.PEPEIGNORE)
        )

    @staticmethod
    def apply_pepeignore(directory: str, pepe_ignore_path: str) -> None:
        if not os.path.exists(pepe_ignore_path):
            return

        with open(pepe_ignore_path) as f:
            pepeignore_rules = f.read().splitlines()

        spec = PathSpec.from_lines(GitWildMatchPattern, pepeignore_rules)

        for root, dirs, files in os.walk(directory, topdown=False):
            rel_root = os.path.relpath(root, directory)
            for file in files:
                if rel_root == ".":
                    file_path = file
                else:
                    file_path = os.path.join(rel_root, file)
                if spec.match_file(file_path):
                    full_path = os.path.join(directory, file_path)
                    os.remove(full_path)
            for dir_name in dirs:
                if rel_root == ".":
                    dir_path = dir_name
                else:
                    dir_path = os.path.join(rel_root, dir_name)
                if spec.match_file(dir_path) or spec.match_file(
                    f"{dir_path}/"
                ):
                    full_dir_path = os.path.join(directory, dir_path)
                    shutil.rmtree(full_dir_path, ignore_errors=True)

    def get_repo(self, repo: Repo | LocalGitProject) -> GitRepo:
        path = self.worktree_path(repo)
        git_repo = self.find_worktree(path)
        if git_repo is not None:
            return git_repo
        if not self.local_only and isinstance(repo, Repo):
            self.sync(repo, self.get_cloning_url(repo))
            git_repo = self.find_worktree(path)
            if git_repo is not None:
                return git_repo

        msg = "Physic repository not exist"
        raise GitRepoError(msg, code=ErrorCode.GIT_REPO_NOT_EXIST)

    def get_front_commit(self, repo: Repo) -> str | None:
        git_repo = self.get_repo(repo)
        try:
            tag = git_repo.git.for_each_ref(
                "--sort=refname",
                "--sort=-creatordate",
                "--count=1",
                "--format=%(refname)",
                "refs/tags",
            )
            if not tag and not git_repo.head.is_valid():
                return None
            return git_repo.commit(tag or "HEAD").hexsha
        except (BadName, BadObject, GitCommandError, ValueError) as error:
            msg = f"Cannot determine front commit for repo {repo.uuid}"
            raise GitRepoError(
                msg, code=ErrorCode.GIT_REPO_COMMIT_NOT_FOUND
            ) from error

    def get_branches(self, repo: Repo | LocalGitProject) -> list[str]:
        refs = self.get_repo(repo).git.for_each_ref(
            "--format=%(refname)%09%(symref)",
            self.REMOTE_BRANCH_REFS,
        )
        branches = []
        for line in refs.splitlines():
            ref, _, target = line.partition("\t")
            if not target:
                branches.append(ref.removeprefix(self.REMOTE_BRANCH_REFS))
        return branches

    def rev_list(
        self, repo: Repo | LocalGitProject, *revs, **kwargs
    ) -> list[dict]:
        kwargs.setdefault("pretty", self.COMMIT_FORMAT)
        return self.parse_commits(
            self.get_repo(repo).git.rev_list(*revs, **kwargs)
        )

    def tag_map(
        self,
        repo: Repo | LocalGitProject,
        commits: set | None = None,
    ) -> dict[str, str]:
        if commits is not None and not commits:
            return {}

        raw = self.get_repo(repo).git.for_each_ref(
            "refs/tags",
            format="%(objectname)\t%(*objectname)\t%(refname:short)",
            sort="refname",
        )

        tag_by_commit = {}
        for line in raw.split("\n"):
            if not line:
                continue
            objectname, peeled, name = line.split("\t", 2)
            commit_hash = peeled or objectname
            if commits is None or commit_hash in commits:
                tag_by_commit.setdefault(commit_hash, name)

        return tag_by_commit

    def with_tags(
        self, repo: Repo | LocalGitProject, commits: list[dict]
    ) -> list[dict]:
        tag_by_commit = self.tag_map(
            repo, {item["commit"] for item in commits}
        )
        for item in commits:
            item["tag"] = tag_by_commit.get(item["commit"])
        return commits

    def commit(self, repo: Repo | LocalGitProject, sha: str) -> dict | None:
        commits = self.rev_list(repo, sha, max_count=1)
        if commits:
            commits[0]["tag"] = self.tag_map(repo, {sha}).get(sha)
        return commits[0] if commits else None

    def tagged_shas(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        limit: int,
    ) -> list[tuple[str, str]]:
        tag_by_commit = self.tag_map(repo)
        if not tag_by_commit or limit <= 0:
            return []

        tagged = []
        proc = self.get_repo(repo).git.rev_list(
            self.origin(branch), as_process=True
        )
        try:
            for raw in proc.stdout:
                sha = (raw.decode() if isinstance(raw, bytes) else raw).strip()
                tag = tag_by_commit.get(sha)
                if tag:
                    tagged.append((sha, tag))
                    if len(tagged) >= limit:
                        break
        finally:
            if proc.poll() is None:
                proc.kill()
            with contextlib.suppress(GitCommandError):
                proc.wait()

        return tagged

    def get_branch_commits(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        depth: int = None,
        skip: int = None,
    ) -> list[dict]:
        self.is_valid_branch(repo, branch)
        return self.rev_list(
            repo,
            self.origin(branch),
            max_count=depth,
            skip=skip,
        )

    def get_branch_commits_page(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        offset: int,
        limit: int,
    ) -> list[dict]:
        return self.with_tags(
            repo,
            self.get_branch_commits(repo, branch, depth=limit, skip=offset),
        )

    def query_branch_commits(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        offset: int,
        limit: int,
        *,
        only_tag: bool,
        search: str | None,
    ) -> tuple[int, list[dict]]:
        self.is_valid_branch(repo, branch)
        needle = (search or "").strip().lower()
        if not needle and not only_tag:
            counted = self.get_repo(repo).git.rev_list(
                self.origin(branch), count=True
            )
            total = int(str(counted).strip())
            page = self.get_branch_commits_page(repo, branch, offset, limit)
            return total, page

        matched = self.matching_shas(
            repo, branch, only_tag=only_tag, needle=needle
        )
        page = matched[offset : offset + limit]
        summaries = (
            {
                item["commit"]: item["summary"]
                for item in self.rev_list(
                    repo,
                    *[sha for sha, _ in page],
                    no_walk="unsorted",
                )
            }
            if page
            else {}
        )
        return len(matched), [
            {
                "commit": sha,
                "summary": summaries.get(sha, ""),
                "tag": tag,
            }
            for sha, tag in page
        ]

    def matching_shas(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        *,
        only_tag: bool,
        needle: str,
    ) -> list[tuple[str, str | None]]:
        tag_by_commit = self.tag_map(repo)
        if only_tag and not tag_by_commit:
            return []

        found = []
        proc = self.get_repo(repo).git.rev_list(
            self.origin(branch), as_process=True
        )
        try:
            for raw in proc.stdout:
                sha = (raw.decode() if isinstance(raw, bytes) else raw).strip()
                if not sha:
                    continue
                tag = tag_by_commit.get(sha)
                if only_tag and not tag:
                    continue
                if (
                    needle
                    and needle not in sha.lower()
                    and needle not in (tag or "").lower()
                ):
                    continue
                found.append((sha, tag))
        finally:
            if proc.poll() is None:
                proc.kill()
            with contextlib.suppress(GitCommandError):
                proc.wait()
        return found

    def get_branch_tagged_commits_page(
        self,
        repo: Repo | LocalGitProject,
        branch: str,
        offset: int,
        limit: int,
    ) -> list[dict]:
        self.is_valid_branch(repo, branch)

        page = self.tagged_shas(repo, branch, offset + limit)[
            offset : offset + limit
        ]
        summaries = (
            {
                item["commit"]: item["summary"]
                for item in self.rev_list(
                    repo,
                    *[sha for sha, _ in page],
                    no_walk="unsorted",
                )
            }
            if page
            else {}
        )

        return [
            {"commit": sha, "summary": summaries[sha], "tag": tag}
            for sha, tag in page
        ]

    def get_commit_with_tag(
        self, repo: Repo | LocalGitProject, branch: str, commit: str
    ) -> dict | None:
        return (
            self.commit(repo, commit)
            if self.is_commit_in_branch(repo, branch, commit)
            else None
        )

    def select_revision(
        self, repo: Repo | LocalGitProject, revision: GitRevision
    ) -> tuple[str, str | None]:
        try:
            branch = revision.branch
            self.is_valid_branch(repo, branch)

            if revision.pinned_commit is None:
                resolved_commit_and_tag = self.resolve_auto_commit_and_tag(
                    repo, revision
                )
                if resolved_commit_and_tag is not None:
                    return resolved_commit_and_tag
            else:
                target_commit = revision.pinned_commit
                self.is_valid_commit(repo, branch, target_commit)
                commit_info = self.get_commit_with_tag(
                    repo, branch, target_commit
                )
                if commit_info:
                    commit, tag = commit_info["commit"], commit_info["tag"]
                    return commit, tag

            msg = "Version is missing: The tags are not in the repository"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_VERSION_MISSING)
        except GitCommandError as error:
            msg = f"Could not select firmware for repository {repo.uuid}: {error}"
            raise GitRepoError(
                msg, code=ErrorCode.GIT_REPO_VERSION_MISSING
            ) from error

    def resolve_auto_commit_and_tag(
        self, repo: Repo | LocalGitProject, revision: GitRevision
    ) -> tuple[str, str | None] | None:
        branch = revision.branch
        if revision.tags_only:
            page = self.get_branch_tagged_commits_page(repo, branch, 0, 1)
            commit_info = page[0] if page else None
        else:
            branch_head = self.get_repo(repo).git.rev_parse(
                self.origin(branch)
            )
            commit_info = self.commit(repo, branch_head)
        if not commit_info:
            return None
        resolved_commit, resolved_tag = (
            commit_info["commit"],
            commit_info["tag"],
        )
        return resolved_commit, resolved_tag

    def get_file_bytes(self, repo: Repo, commit: str, path: str) -> bytes:
        if not commit:
            msg = "Commit not found"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_COMMIT_NOT_FOUND)

        git_repo = self.get_repo(repo)
        try:
            tree = git_repo.commit(commit).tree
        except (BadName, BadObject, ValueError) as err:
            msg = f"Commit {commit} not found"
            raise GitRepoError(
                msg, code=ErrorCode.GIT_REPO_COMMIT_NOT_FOUND
            ) from err

        try:
            target_file = tree / path
        except KeyError as err:
            msg = f"File {path} not found in repo commit {commit}"
            raise GitRepoError(
                msg, code=ErrorCode.GIT_REPO_FILE_NOT_FOUND
            ) from err

        if not isinstance(target_file, Blob):
            msg = f"Expected a file at {path} in repo commit {commit}"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_FILE_NOT_FOUND)

        return target_file.data_stream.read()

    def delete_repo(self, repo: Repo) -> None:
        with self.lock_worktree(repo):
            shutil.rmtree(
                self.worktree_path(repo),
                ignore_errors=True,
            )

    def is_valid_branch(self, repo: Repo | LocalGitProject, branch: str):
        available_branches = self.get_branches(repo)
        if not branch or branch not in available_branches:
            msg = f"Branch {branch} not found, available: {available_branches}"
            raise GitRepoError(msg, code=ErrorCode.GIT_REPO_BRANCH_NOT_FOUND)

    def is_commit_in_branch(
        self, repo: Repo | LocalGitProject, branch: str, commit: str
    ) -> bool:
        in_branch = False
        if commit:
            try:
                repo = self.get_repo(repo)
                if repo.git.rev_parse(f"{commit}^{{commit}}") == commit:
                    repo.git.merge_base(
                        commit, self.origin(branch), is_ancestor=True
                    )
                    in_branch = True
            except GitCommandError:
                pass
        return in_branch

    def is_valid_commit(
        self, repo: Repo | LocalGitProject, branch: str, commit: str
    ):
        self.is_valid_branch(repo, branch)

        if not self.is_commit_in_branch(repo, branch, commit):
            msg = f"Commit {commit} not in branch {branch}"
            raise GitRepoError(
                msg, code=ErrorCode.GIT_REPO_COMMIT_NOT_IN_BRANCH
            )
