from __future__ import annotations

import json
import os
import re
import subprocess
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from .network import backup_proxy, github_transport_failed, record_backup_use
from .storage import atomic_json, canonical_json
from .weibo import ENGAGEMENT_FIELDS
from .windows_collector import BEIJING, archive_roots, log, now, process_lock, read_json, safe_error, stamp


REPOSITORY = "nateafish/weibo-hot-hub"
COLLECTOR_REPOSITORY = "nateafish/weibo-hot-hub-collector"
COORDINATION_COMMIT = "9f5dccaf3d11dd45b15c5ad27707fbfeb084dab2"
TOPIC_DIRECTORIES = {"snapshots", "trends", "posts", "post-index", "ai", "reference-index"}


class RemoteError(RuntimeError):
    pass


class ArchiveCollision(RuntimeError):
    pass


class CloudArchivePending(RuntimeError):
    pass


def json_bytes(value: dict) -> bytes:
    return (json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()


def from_time(value: str | None) -> datetime:
    if not value:
        return datetime.min.replace(tzinfo=BEIJING)
    timestamp = datetime.fromisoformat(value)
    return timestamp.replace(tzinfo=BEIJING) if timestamp.utcoffset() is None else timestamp


def archive_hour(value: str) -> datetime:
    return datetime.strptime(value, "%Y/%m/%d/%H").replace(tzinfo=BEIJING)


def merge_metadata(remote: dict, local: dict) -> dict:
    latest = max((remote, local), key=lambda item: from_time(item.get("last_seen_at")))
    first = [item["first_seen_at"] for item in (remote, local) if item.get("first_seen_at")]
    return {**latest, **({"first_seen_at": min(first, key=from_time)} if first else {})}


def merge_trends(remote: bytes, local: bytes, hour: str) -> bytes:
    rows = {
        row["capture_hour"]: row
        for row in (json.loads(line) for line in remote.splitlines() if line.strip())
    }
    for line in local.splitlines():
        row = json.loads(line)
        if row["capture_hour"] != archive_hour(hour).strftime("%Y-%m-%dT%H%z"):
            raise ArchiveCollision("trend_batch_hour")
        rows.setdefault(row["capture_hour"], row)
    return "".join(canonical_json(rows[key]) + "\n" for key in sorted(rows)).encode()


def merge_reference_trace(remote: dict, local: dict) -> dict:
    by_mid = {post["mid"]: post for post in local["posts"]}
    posts = []
    for post in remote["posts"]:
        additions = {key: value for key, value in by_mid.get(post["mid"], {}).items() if post.get(key) is None}
        posts.append({**post, **additions})
    return {**remote, "posts": posts}


def merge_post_index(remote: dict, local: dict) -> dict:
    if (
        remote.get("topic_id") != local.get("topic_id")
        or from_time(remote.get("captured_at")) != from_time(local.get("captured_at"))
    ):
        raise ArchiveCollision("post_index_identity_mismatch")
    pages = [list(page) for page in remote.get("pages") or []]
    seen = {mid for page in pages for mid in page}
    for page in local["pages"]:
        new = [mid for mid in page if mid not in seen]
        if new:
            pages.append(new)
            seen.update(new)
    accounts = {**local.get("accounts", {}), **remote.get("accounts", {})}
    engagement = dict(remote.get("engagement") or {})
    for mid, observed in (local.get("engagement") or {}).items():
        existing = engagement.get(mid)
        if not existing:
            engagement[mid] = observed
            continue
        supplemental = {
            key: observed[key] for key in ENGAGEMENT_FIELDS
            if existing.get(key) is None and observed.get(key) is not None
        }
        if not supplemental:
            continue
        origins = {
            key: (observed.get("field_observations") or {}).get(key)
            or {"source": observed.get("source"), "observed_at": observed.get("observed_at")}
            for key in supplemental
        }
        raw = observed.get("raw") or {}
        engagement[mid] = {
            **existing, **supplemental,
            "raw": {**(existing.get("raw") or {}), **{key: raw[key] for key in supplemental if key in raw}},
            "field_observations": {**(existing.get("field_observations") or {}), **origins},
        }
    return {
        **remote,
        "pages": pages,
        "unique_posts": len(seen),
        **({"accounts": accounts} if accounts else {}),
        **({"engagement": engagement} if engagement else {}),
    }


class ArchiveGit:
    def __init__(self, repo: Path, repository: str = REPOSITORY):
        if repository not in {REPOSITORY, COLLECTOR_REPOSITORY}:
            raise RemoteError("unexpected_repository")
        self.repo = repo.resolve()
        self.repository = repository
        self.origin = f"https://github.com/{repository}.git"
        self.pages_enabled = repository == REPOSITORY
        self.env = {
            key: value for key, value in os.environ.items()
            if key.upper() not in {
                "GH_TOKEN", "GITHUB_TOKEN", "GH_ENTERPRISE_TOKEN", "GITHUB_ENTERPRISE_TOKEN",
                "WEIBO_COOKIE", "WEIBO_MOBILE_COOKIE", "GIT_ASKPASS", "SSH_ASKPASS",
                "GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE",
            } and not key.upper().startswith(("GIT_TRACE", "GCM_TRACE"))
        }
        self.env.update(
            GIT_TERMINAL_PROMPT="0", GCM_INTERACTIVE="never", GCM_CREDENTIAL_STORE="wincredman",
            GH_PROMPT_DISABLED="1", GIT_NO_REPLACE_OBJECTS="1",
        )
        self.command = ["git", "-c", "credential.helper=", "-c", "credential.helper=manager"]

    @classmethod
    def from_state(cls, state: Path, default: Path) -> ArchiveGit:
        target = state / "publish-target.json"
        if target.is_file():
            settings = read_json(target)
            git = cls(Path(settings["git_directory"]), settings["repository"])
        else:
            git = cls(default)
        if (state / "local-site-only").is_file():
            git.pages_enabled = False
        return git

    def execute(
        self, argv: list[str], label: str, *, data: bytes | None = None,
        extra_env: dict | None = None, timeout: int = 45, check: bool = True, attempts: int = 1,
    ) -> subprocess.CompletedProcess[bytes]:
        error = label + "_unavailable"
        environment = {**self.env, **(extra_env or {})}
        proxy = backup_proxy()
        used_backup = False

        def invoke(env: dict) -> subprocess.CompletedProcess[bytes]:
            return subprocess.run(argv, input=data, capture_output=True, cwd=self.repo, env=env, timeout=timeout)

        for attempt in range(attempts):
            result = None
            timed_out = False
            try:
                result = invoke(environment)
            except subprocess.TimeoutExpired:
                timed_out = True
            except OSError:
                pass
            output = result.stdout + result.stderr if result is not None else b""
            if (check and proxy and not used_backup and (result is None or result.returncode)
                    and github_transport_failed(label, output, timed_out)):
                used_backup = True
                try:
                    result = invoke({**environment, "HTTPS_PROXY": proxy, "HTTP_PROXY": proxy,
                                     "NO_PROXY": "127.0.0.1,localhost"})
                except (OSError, subprocess.TimeoutExpired):
                    result = None
                if result is not None and not result.returncode:
                    record_backup_use("github")
            if result is None:
                error = label + "_unavailable"
            else:
                if not check or not result.returncode:
                    return result
                if label == "git_push" and any(token in result.stdout + result.stderr for token in (b"non-fast-forward", b"fetch first")):
                    raise RemoteError("branch_advanced")
                error = label + "_failed"
            if attempt + 1 < attempts:
                time.sleep(attempt + 1)
        raise RemoteError(error)

    def git(self, *args: str, label: str = "git", **kwargs) -> bytes:
        return self.execute(self.command + list(args), label, **kwargs).stdout

    def fetch(self, *, timeout: int = 45) -> str:
        if self.git("remote", "get-url", "--all", "origin").decode().strip() != self.origin:
            raise RemoteError("unexpected_origin")
        if self.git("remote", "get-url", "--all", "--push", "origin").decode().strip() != self.origin:
            raise RemoteError("unexpected_push_origin")
        self.git(
            "fetch", "--quiet", "--no-tags", "origin", "refs/heads/main:refs/remotes/origin/main",
            label="git_fetch", timeout=timeout, attempts=3,
        )
        return self.git("rev-parse", "refs/remotes/origin/main").decode().strip()

    def has_blob(self, base: str, path: str) -> bool:
        result = self.execute(self.command + ["cat-file", "-t", f"{base}:{path}"], "git_blob", check=False)
        return result.returncode == 0 and result.stdout.strip() == b"blob"

    def hour_exists(self, base: str, hour: str) -> bool:
        return all(self.has_blob(base, f"data/{part}/{hour}.json") for part in ("hotlists", "runs"))

    def is_ancestor(self, older: str, newer: str) -> bool:
        return self.execute(
            self.command + ["merge-base", "--is-ancestor", older, newer], "git_ancestor", check=False,
        ).returncode == 0

    def actions_runs(self, workflow: str) -> list[dict]:
        payload = self.execute(
            ["gh", "api", f"repos/{self.repository}/actions/workflows/{workflow}/runs?branch=main&per_page=25"],
            "github_actions_status", timeout=18, attempts=2,
        ).stdout
        return json.loads(payload)["workflow_runs"]

    def cloud_busy(self) -> bool:
        return any(run["status"] != "completed" for run in self.actions_runs("hourly.yml"))

    def dispatch_cloud_if_missing(self, hour: str) -> str:
        try:
            base = self.fetch(timeout=12)
        except RemoteError as exc:
            if str(exc) not in {"git_fetch_failed", "git_fetch_unavailable"}:
                raise
        else:
            if self.hour_exists(base, hour):
                return "already_archived"
        # Git transport and the Actions API can fail independently. The cloud
        # workflow also verifies that the hour is absent before it collects.
        for attempt in range(3):
            try:
                if self.cloud_busy():
                    return "already_running"
                self.execute(
                    ["gh", "api", "--method", "POST", f"repos/{self.repository}/actions/workflows/hourly.yml/dispatches",
                     "-f", "ref=main", "-f", "inputs[pages]=1", "-f", "inputs[max_topics]=0"],
                    "cloud_dispatch", timeout=12,
                )
                return "requested"
            except RemoteError:
                if attempt == 2:
                    raise
                time.sleep(2)

    def capture_status(self, hour: str, state: str, *, enrichment: bool = False) -> None:
        scope = "windows-enrichment" if enrichment else "windows"
        self.execute([
            "gh", "api", "--method", "POST", f"repos/{self.repository}/statuses/{COORDINATION_COMMIT}",
            "-f", f"context=weibo/{scope}/{hour}", "-f", f"state={state}",
            "-f", "description=Windows hourly collector",
        ], "github_capture_status", timeout=9)

    @contextmanager
    def blobs(self, base: str):
        process = subprocess.Popen(
            self.command + ["cat-file", "--batch"], cwd=self.repo, env=self.env,
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )

        def read(path: str) -> bytes | None:
            assert process.stdin is not None and process.stdout is not None
            process.stdin.write(f"{base}:{path}\n".encode())
            process.stdin.flush()
            header = process.stdout.readline().split()
            if header and header[-1] == b"missing":
                return None
            if len(header) != 3 or header[1] != b"blob":
                raise RemoteError("git_blob_failed")
            length = int(header[2])
            payload = process.stdout.read(length)
            if len(payload) != length or process.stdout.read(1) != b"\n":
                raise RemoteError("git_blob_truncated")
            return payload

        try:
            yield read
        finally:
            process.stdin.close()
            process.stdout.close()
            process.wait(timeout=10)

    def build(self, base: str, data: Path, batch: dict, extra: dict | None = None) -> str:
        with self.blobs(base) as read:
            paths = merge_archive(data, batch["hour"], read, posts_only=batch.get("collection") == "posts")
        paths.update(extra or {})
        hour = batch["hour"].replace("/", "-")
        return self.build_paths(base, data.parent, paths, f"data: hourly archive {hour} (Windows)")

    def build_paths(self, base: str, directory: Path, paths: dict[str, bytes], message: str) -> str:
        if not paths:
            raise ArchiveCollision("empty_commit")
        with TemporaryDirectory(prefix="publish-", dir=directory) as temporary:
            staging = Path(temporary)
            to_hash = []
            for index, payload in enumerate(paths.values()):
                path = staging / str(index)
                path.write_bytes(payload)
                to_hash.append(path.as_posix())
            object_ids = self.git(
                "hash-object", "-w", "--no-filters", "--stdin-paths",
                data=("\n".join(to_hash) + "\n").encode(), label="git_hash_objects",
            ).splitlines()
            if len(object_ids) != len(paths):
                raise RemoteError("git_hash_objects_incomplete")
            index_env = {"GIT_INDEX_FILE": str(staging / "index")}
            self.git("read-tree", base, extra_env=index_env, label="git_prepare_index")
            entries = b"".join(
                b"100644 " + object_id + b"\t" + path.encode() + b"\0"
                for path, object_id in zip(paths, object_ids, strict=True)
            )
            self.git("update-index", "-z", "--index-info", extra_env=index_env, data=entries, label="git_update_archive")
            tree = self.git("write-tree", extra_env=index_env, label="git_write_archive").decode().strip()
            return self.git(
                "-c", "user.name=Weibo Hot Hub Windows Collector",
                "-c", "user.email=weibo-hot-hub-windows@users.noreply.github.com",
                "commit-tree", tree, "-p", base, "-m", message,
                label="git_create_archive_commit",
            ).decode().strip()

    def push(self, sha: str) -> None:
        self.git("push", "--porcelain", "origin", f"{sha}:refs/heads/main", label="git_push", timeout=90)


def answer_path(value: str) -> PurePosixPath:
    path = PurePosixPath(value.replace("\\", "/"))
    if not path.parts or path.parts[0] != "ai" or ".." in path.parts or path.suffix != ".md":
        raise ArchiveCollision("invalid_ai_state_path")
    return path


def reusable_answer(read, topic: str, local: dict, remote: dict | None) -> PurePosixPath | None:
    if not remote:
        return None
    previous = from_time(remote.get("capture_hour") or remote.get("captured_at"))
    incoming = from_time(local.get("capture_hour") or local.get("captured_at"))
    same_revision = local.get("revision_sha256") and local["revision_sha256"] == remote.get("revision_sha256")
    if previous <= incoming and same_revision and remote.get("path"):
        path = answer_path(remote["path"])
        if read(f"{topic}/{path}") is not None:
            return path
    return None


def merge_topic(root: Path, data: Path, hour: str, read, paths: dict[str, bytes]) -> None:
    prefix = f"data/topics/{root.name}"
    state_path = f"{prefix}/ai/state.json"
    remote_state = read(state_path)
    remote_state = json.loads(remote_state) if remote_state else None
    local_state_path = root / "ai" / "state.json"
    local_state = read_json(local_state_path) if local_state_path.is_file() else None
    local_answer = answer_path(local_state["path"]) if local_state else None
    reuse = reusable_answer(read, prefix, local_state, remote_state) if local_state else None

    for source in sorted(root.rglob("*")):
        if not source.is_file():
            continue
        relative = source.relative_to(root).as_posix()
        if relative != "meta.json" and relative.split("/", 1)[0] not in TOPIC_DIRECTORIES:
            raise ArchiveCollision(f"unexpected_archive_path:{source.relative_to(data).as_posix()}")
        if source.is_symlink() or source.suffix not in {".json", ".jsonl", ".md"}:
            raise ArchiveCollision(f"unexpected_archive_file:{source.relative_to(data).as_posix()}")
        path = f"{prefix}/{relative}"
        payload = source.read_bytes()
        if reuse is not None and local_answer is not None:
            if relative == str(local_answer):
                continue
            for suffix in (".references.json", ".thinking.json"):
                if relative == str(local_answer.with_suffix(suffix)):
                    path = f"{prefix}/{reuse.with_suffix(suffix)}"
                    break
            if relative.startswith("reference-index/"):
                document = json.loads(payload)
                if answer_path(document["answer_path"]) == local_answer:
                    payload = json_bytes({**document, "answer_path": str(reuse)})
        current = read(path)
        if path == state_path:
            assert local_state is not None
            if reuse is not None or (
                remote_state and from_time(remote_state.get("capture_hour") or remote_state.get("captured_at"))
                >= from_time(local_state.get("capture_hour") or local_state.get("captured_at"))
            ):
                continue
        elif relative == "meta.json" and current is not None:
            payload = json_bytes(merge_metadata(json.loads(current), json.loads(payload)))
        elif relative.startswith("trends/"):
            payload = merge_trends(current or b"", payload, hour)
        elif current is not None and relative.startswith("posts/objects/"):
            continue
        elif current is not None and reuse is not None and path == f"{prefix}/{reuse.with_suffix('.thinking.json')}":
            continue
        elif current is not None and reuse is not None and path == f"{prefix}/{reuse.with_suffix('.references.json')}":
            payload = json_bytes(merge_reference_trace(json.loads(current), json.loads(payload)))
        elif current is not None and current != payload:
            raise ArchiveCollision(f"existing_archive_file:{path}")
        if current != payload:
            paths[path] = payload


def merge_post_archive(data: Path, hour: str, read) -> dict[str, bytes]:
    report = f"post-runs/{hour}.json"
    path = f"data/{report}"
    if read(path) is not None:
        raise ArchiveCollision("existing_post_run")
    changes = {path: (data / report).read_bytes()}
    for topic in sorted((data / "topics").glob("*")):
        if not topic.is_dir() or not re.fullmatch(r"[A-Za-z0-9_-]+", topic.name):
            raise ArchiveCollision("unexpected_topic_directory")
        prefix = f"data/topics/{topic.name}"
        index_path = f"post-index/{hour}.json"
        local_index = topic / index_path
        if not local_index.is_file():
            continue
        local_meta = topic / "meta.json"
        if local_meta.is_file() and read(f"{prefix}/meta.json") is None:
            changes[f"{prefix}/meta.json"] = local_meta.read_bytes()
        path = f"{prefix}/{index_path}"
        current = read(path)
        local = local_index.read_bytes()
        merged = json_bytes(merge_post_index(json.loads(current), json.loads(local))) if current else local
        if merged != current:
            changes[path] = merged
        for obj in sorted((topic / "posts" / "objects").glob("*.json")):
            path = f"{prefix}/posts/objects/{obj.name}"
            if not re.fullmatch(r"[0-9]+\.json", obj.name):
                raise ArchiveCollision("invalid_post_object_id")
            if read(path) is None:
                changes[path] = obj.read_bytes()
    return changes


def merge_archive(data: Path, hour: str, read, *, posts_only: bool = False) -> dict[str, bytes]:
    archive_hour(hour)
    if posts_only:
        return merge_post_archive(data, hour, read)
    paths = {}
    for kind in ("hotlists", "runs"):
        relative = f"{kind}/{hour}.json"
        path = f"data/{relative}"
        if read(path) is not None:
            raise ArchiveCollision("existing_hour_record")
        paths[path] = (data / relative).read_bytes()
    for topic in sorted((data / "topics").glob("*")):
        if not topic.is_dir() or not re.fullmatch(r"[A-Za-z0-9_-]+", topic.name):
            raise ArchiveCollision("unexpected_topic_directory")
        merge_topic(topic, data, hour, read, paths)
    return paths


def save_batch(state: Path, manifest: Path, batch: dict, event: str, **details) -> None:
    batch.update(details)
    atomic_json(manifest, batch)
    log(state, event, hour=batch["hour"], batch_id=batch["id"], **details)


def publish_batch(git: ArchiveGit, state: Path, manifest: Path, batch: dict) -> None:
    hotlist, run = (f"data/{part}/{batch['hour']}.json" for part in ("hotlists", "runs"))
    posts_only = batch.get("collection") == "posts"
    published_report = f"data/post-runs/{batch['hour']}.json" if posts_only else run
    reason = "branch_advanced"
    for _ in range(3):
        base = git.fetch()
        archive_present = git.has_blob(base, hotlist)
        run_present = git.has_blob(base, run)
        if posts_only and (not archive_present or not run_present):
            raise CloudArchivePending("waiting_for_cloud_archive")
        published = git.has_blob(base, published_report) if posts_only else archive_present and run_present
        if published:
            with git.blobs(base) as read:
                remote = json.loads(read(published_report) or b"{}")
            staged = batch.get("staged_sha")
            if remote.get("collector", {}).get("batch_id") == batch["id"] and staged and git.is_ancestor(staged, base):
                save_batch(state, manifest, batch, "upload_recovered", status="uploaded", commit=staged,
                           repository=git.repository, uploaded_at=stamp(),
                           pages="pending" if git.pages_enabled else "disabled", last_error=None)
            else:
                save_batch(state, manifest, batch, "remote_hour_already_published", status="duplicate",
                           remote_head=base, last_error=None)
            return
        if not posts_only and (archive_present or run_present):
            raise ArchiveCollision("partially_published_hour")
        if git.cloud_busy():
            raise RemoteError("cloud_hourly_active")
        sha = git.build(base, manifest.parent / "data", batch)
        if git.fetch() != base:
            log(state, "branch_advanced", hour=batch["hour"], previous_head=base)
            continue
        if git.cloud_busy():
            raise RemoteError("cloud_hourly_active")
        batch["staged_sha"] = sha
        atomic_json(manifest, batch)
        try:
            git.push(sha)
        except RemoteError as exc:
            reason = str(exc)
            if reason not in {"branch_advanced", "git_push_failed", "git_push_unavailable"}:
                raise
            log(state, "upload_push_retry", hour=batch["hour"], previous_head=base, reason=reason)
            continue
        save_batch(state, manifest, batch, "upload_finished", status="uploaded", commit=sha,
                   repository=git.repository, uploaded_at=stamp(),
                   pages="pending" if git.pages_enabled else "disabled", last_error=None)
        return
    raise RemoteError(reason)


def pages_status(git: ArchiveGit, state: Path, manifest: Path, batch: dict, *, retry: bool) -> bool:
    runs = git.actions_runs("deploy-pages.yml")
    commit = batch.get("reference_commit") or batch["commit"]
    candidates = [
        run for run in runs
        if run["head_sha"] == commit or git.is_ancestor(commit, run["head_sha"])
    ]
    success = next((run for run in candidates if run["conclusion"] == "success"), None)
    selected = success or (candidates[0] if candidates else None)
    if selected is not None:
        pages = selected["conclusion"] if selected["status"] == "completed" else selected["status"]
        if pages != batch.get("pages") or selected["id"] != batch.get("pages_run"):
            save_batch(state, manifest, batch, "pages_status", pages=pages, pages_run=selected["id"],
                       pages_url=selected["html_url"], pages_commit=selected["head_sha"])
        if pages == "success" or selected["status"] != "completed":
            return False
    if not retry:
        return False
    if any(run["status"] != "completed" for run in runs):
        return False
    last_request = from_time(batch.get("pages_dispatch_at") or batch.get("reference_uploaded_at") or batch["uploaded_at"])
    if (now() - last_request).total_seconds() < 90:
        return False
    git.execute(
        ["gh", "workflow", "run", "deploy-pages.yml", "--repo", git.repository, "--ref", "main"],
        "pages_dispatch", timeout=20,
    )
    save_batch(state, manifest, batch, "pages_dispatched", pages="requested", pages_dispatch_at=stamp())
    return True


def process_queue(state: Path, repo: Path, *, pages_only: bool = False) -> int:
    with process_lock(state, "upload.lock") as locked:
        if not locked:
            return 0
        return upload_batches(state, repo, pages_only=pages_only)


def upload_batches(state: Path, repo: Path, *, pages_only: bool) -> int:
    git = ArchiveGit.from_state(state, repo)
    failures = False
    retry_pages = pages_only
    refreshed_pages = False
    uploads_available = not pages_only
    pages_available = git.pages_enabled
    reference_maintenance = (state / "reference-maintenance-task").is_file()
    manifests = (
        path for root in archive_roots(state) for group in ("enrichment-batches", "batches")
        for path in (root / group).glob("*/batch.json")
    )
    queue = sorted(
        manifests, key=lambda path: (path.parent.name, path.parent.parent.name == "enrichment-batches"), reverse=True,
    )
    for manifest in queue:
        batch = read_json(manifest)
        if uploads_available and batch["status"] == "pending":
            try:
                publish_batch(git, state, manifest, batch)
                if batch.get("windows_claimed") and batch["status"] in {"uploaded", "duplicate"}:
                    try:
                        git.capture_status(batch["hour"], "success", enrichment=batch.get("collection") == "enrichment")
                    except RemoteError as exc:
                        log(state, "capture_status_unavailable", hour=batch["hour"], reason=str(exc))
            except (RemoteError, ArchiveCollision) as exc:
                save_batch(state, manifest, batch, "upload_retained", last_error=str(exc))
                failures = True
                if isinstance(exc, RemoteError):
                    uploads_available = False
            except CloudArchivePending as exc:
                if batch.get("last_error") != str(exc):
                    save_batch(state, manifest, batch, "waiting_for_cloud", last_error=str(exc))
        if (not reference_maintenance and uploads_available and batch.get("collection") == "posts"
                and batch["status"] == "uploaded"
                and batch.get("repository", REPOSITORY) == git.repository and not batch.get("reference_status")):
            from .windows_reference import repair_references

            try:
                repair_references(git, state, manifest, batch)
            except Exception as exc:
                message = str(exc) if isinstance(exc, RemoteError) else safe_error(exc)
                log(state, "reference_upload_retained", hour=batch["hour"], reason=message)
                failures = True
        if pages_available and batch["status"] == "uploaded" and batch.get("pages") != "success":
            try:
                if pages_only and not refreshed_pages:
                    git.fetch()
                    refreshed_pages = True
                if pages_status(git, state, manifest, batch, retry=retry_pages):
                    retry_pages = False
            except RemoteError as exc:
                log(state, "pages_check_failed", hour=batch["hour"], reason=str(exc))
                failures = True
                pages_available = False
    return int(failures)
