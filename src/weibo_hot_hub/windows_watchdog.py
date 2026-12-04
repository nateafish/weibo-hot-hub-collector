from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
from contextlib import closing
from datetime import datetime, timedelta
from http.client import HTTPConnection, HTTPException
from pathlib import Path

from .storage import atomic_json
from .weibo import LoginRequired
from .windows_audit import AUDIT_VERSION, audit
from .windows_collector import (
    archive_roots, configured_path, hour_directory, local_enrichment_primary, log, now, process_lock, read_json, request_task,
    safe_error,
)
from .windows_publish import COLLECTOR_REPOSITORY, ArchiveGit, RemoteError
from .windows_mirror import SOURCE_MARKER
from .windows_site import PORT, active_site


TRACKING_REF = "refs/remotes/origin/main"


def site_available() -> bool:
    try:
        with closing(HTTPConnection("127.0.0.1", PORT, timeout=3)) as connection:
            connection.request("HEAD", "/site-data/manifest.json")
            return connection.getresponse().status == 200
    except (OSError, HTTPException):
        return False


def site_hour_available(hour: str, evidence: dict) -> bool:
    y, m, d, slot = hour.split("/")
    date = f"{y}-{m}-{d}"
    with closing(HTTPConnection("127.0.0.1", PORT, timeout=3)) as connection:
        try:
            connection.request("GET", f"/site-data/hotlists/{date}.json")
            response = connection.getresponse()
            if response.status != 200:
                return False
            day = json.load(response)
            if not any(item["hour"] == slot and len(item["topics"]) == evidence["hotlist"] for item in day["hours"]):
                return False
            sample = evidence["site_post_sample"]
            if sample is None:
                return False
            connection.request("GET", f"/site-data/topics/{sample['topic']}/posts/{date}.json")
            response = connection.getresponse()
            if response.status != 200:
                return False
            entry = json.load(response)["hours"].get(slot, {})
            if entry.get("pages") != sample["pages"] or entry.get("unique_posts") != sample["unique_posts"]:
                return False
            source = evidence.get("site_reference_sample")
            if source is None:
                return True
            connection.request("GET", f"/site-data/topics/{source['topic']}/ai/{source['version']}.json")
            response = connection.getresponse()
            if response.status != 200:
                return False
            posts = json.load(response).get("reference_trace", {}).get("posts", [])
            return any(
                post["mid"] == source["mid"] and post.get("url") == source["url"]
                and (not source["excerpt"] or post.get("excerpt") == source["excerpt"])
                for post in posts
            )
        except (OSError, HTTPException, ValueError, KeyError):
            return False


def due_audit_hours(state: Path, current: datetime) -> list[str]:
    hours = {current, current - timedelta(hours=1)}
    config = state / "first-day-report.json"
    start = read_json(config).get("acceptance_start") if config.is_file() else None
    if start:
        first = datetime.strptime(start, "%Y/%m/%d/%H").replace(tzinfo=current.tzinfo)
        hours.update(first + timedelta(hours=offset) for offset in range(24) if first + timedelta(hours=offset) <= current)
    return sorted({hour.strftime("%Y/%m/%d/%H") for hour in hours})


def verify_saved_hours(
    state: Path, mirror: ArchiveGit, head: str, check_time: datetime,
    origin: ArchiveGit, site_head: str | None, site_serving: bool,
) -> None:
    if len(head) != 40:
        return
    with mirror.blobs(head) as read:
        merged = (read(SOURCE_MARKER) or b"").decode().strip()
        try:
            if (not re.fullmatch(r"[0-9a-f]{40}", merged)
                    or mirror.git("rev-parse", "--verify", f"{head}:data")
                    != origin.git("rev-parse", "--verify", f"{merged}:data")):
                raise RemoteError("mirror_source_mismatch")
        except Exception as exc:
            log(state, "watchdog_audit", status="needs_attention",
                reason=str(exc) if isinstance(exc, RemoteError) else safe_error(exc))
            return
        for hour in due_audit_hours(state, check_time):
            suffix = f"{hour}.json"
            receipt = state / "hourly-audits" / f"{hour_directory(hour)}.json"
            try:
                supplement = hashlib.sha256(read(f"data/reference-runs/{suffix}") or b"").hexdigest()
                saved = read_json(receipt) if receipt.is_file() else {}
                if (saved.get("audit_version") == AUDIT_VERSION and saved.get("merged_commit")
                        and saved.get("supplement_sha256") == supplement):
                    if not saved.get("local_site") and site_serving and site_hour_available(hour, saved):
                        atomic_json(receipt, {**saved, "local_site": True})
                    continue
                if not all(read(f"data/{name}/{suffix}") is not None for name in ("hotlists", "runs", "post-runs")):
                    continue
                result = audit(state, mirror, head, hour)
                if any(commit and not origin.is_ancestor(commit, merged)
                       for commit in (result["window_commit"], result["enrichment_commit"])):
                    raise RemoteError("batch_commit_missing_from_source")
                site_ready = bool(site_serving and site_head and origin.has_blob(site_head, f"data/post-runs/{suffix}")
                                  and site_hour_available(hour, result))
                atomic_json(receipt, {
                    **result, "local_site": site_ready, "merged_commit": merged,
                    "merged_repository": origin.repository, "supplement_sha256": supplement,
                })
                log(state, "watchdog_audit", hour=hour, status="passed", commit=head, merged_commit=merged,
                    ordinary_posts=result["ordinary_posts"], reference_posts=result["reference_posts"], local_site=site_ready)
            except Exception as exc:
                log(state, "watchdog_audit", hour=hour, status="needs_attention",
                    reason=str(exc) if isinstance(exc, RemoteError) else safe_error(exc))


def data_tree(git: ArchiveGit, revision: str | None) -> bytes:
    if not revision or not re.fullmatch(r"[0-9a-f]{40}", revision):
        return b""
    return git.git("rev-parse", "--verify", f"{revision}:data", check=False).strip()


def inspect(state: Path, repo: Path) -> int:
    with process_lock(state, "watchdog.lock") as locked:
        if not locked:
            return 0
        check_time = now()
        hour = check_time.strftime("%Y/%m/%d/%H")
        task_timing = json.loads(os.environ.get("WEIBO_WATCHDOG_TASK_TIMING", "{}"))
        if task_timing:
            log(state, "watchdog_task_timing", hour=hour, tasks=task_timing)
        directory = hour_directory(hour)
        git = ArchiveGit.from_state(state, configured_path(state, "publish-repo.txt", repo))
        actions = {}
        try:
            revision = git.fetch(timeout=15)
            remote = "reachable"
        except RemoteError as exc:
            if str(exc) not in {"git_fetch_failed", "git_fetch_unavailable"}:
                log(state, "watchdog_error", hour=hour, reason=str(exc))
                return 1
            revision = git.git("rev-parse", TRACKING_REF).decode().strip()
            remote = "temporarily_unavailable"
        cloud = git.hour_exists(revision, hour)
        merged = git.has_blob(revision, f"data/post-runs/{hour}.json")
        candidates = (root / "batches" / directory / "batch.json" for root in archive_roots(state))
        manifest = next((path for path in candidates if path.is_file()), None)
        batch = read_json(manifest) if manifest else None

        if not cloud and now().strftime("%Y/%m/%d/%H") == hour:
            if local_enrichment_primary(state, hour):
                actions["windows_enrichment"] = request_task("Windows Enrichment")
            with process_lock(state, "cloud-dispatch.lock") as dispatch_locked:
                if dispatch_locked:
                    try:
                        actions["cloud"] = git.dispatch_cloud_if_missing(hour)
                    except RemoteError as exc:
                        actions["cloud"] = str(exc)
        if not batch and check_time.minute >= 45 and now().strftime("%Y/%m/%d/%H") == hour:
            with process_lock(state) as collector_idle:
                pass
            if collector_idle:
                actions["windows"] = request_task("Windows Collection")
        if batch and batch["status"] == "pending" and cloud:
            actions["upload"] = request_task("Upload Queue")
        if (batch and not batch.get("reference_status") and check_time.minute >= 30
                and (state / "reference-maintenance-task").is_file()):
            actions["reference_maintenance"] = request_task("Reference Maintenance")

        mirror_path = configured_path(state, "mirror-repo.txt", repo)
        mirror = ArchiveGit(mirror_path, COLLECTOR_REPOSITORY)
        mirror_head = mirror.git("rev-parse", TRACKING_REF, check=False).decode().strip()
        source_tree = data_tree(git, revision)
        mirror_current = bool(source_tree and data_tree(mirror, mirror_head) == source_tree)
        mirrored = merged and mirror_current
        if source_tree and not mirror_current:
            actions["mirror"] = request_task("Archive Mirror")
        site_root = configured_path(state, "site-root.txt", state / "site")
        site_head = active_site(site_root).get("revision")
        site_current = bool(source_tree and data_tree(git, site_head) == source_tree)
        site_data = merged and site_current
        site_serving = site_available()
        if source_tree and not site_current:
            actions["site"] = request_task("Local Website Refresh")
        if site_head and not site_serving:
            actions["site_server"] = request_task("Local Website")

        log(state, "watchdog_hour", hour=hour, remote=remote, cloud=cloud,
            windows=batch["status"] if batch else "no_completed_batch", merged=merged,
            mirror=mirrored, local_site=site_data and site_serving, actions=actions)
        verify_saved_hours(state, mirror, mirror_head, check_time, git, site_head, site_serving)
        from .windows_credentials import path_for, recover

        for role, account, task in (
            ("posts", state, "Daily Login Check"),
            ("enrichment", state / "enrichment-session", "AI Daily Login Check"),
        ):
            if path_for(account).is_file():
                try:
                    recover(account)
                    log(state, "watchdog_credentials", hour=hour, role=role, status="valid")
                except LoginRequired as exc:
                    receipt = account / "cookie-health.json"
                    previous = read_json(receipt) if receipt.is_file() else {}
                    if previous.get("status") != "sign_in" or previous.get("date") != check_time.date().isoformat():
                        atomic_json(receipt, {**previous, "status": "needs_verification"})
                        recovery = request_task(task)
                    else:
                        recovery = "sign_in_pending"
                    log(state, "watchdog_credentials", hour=hour, role=role, status="unavailable",
                        reason=safe_error(exc), recovery=recovery)
                except Exception as exc:
                    log(state, "watchdog_credentials", hour=hour, role=role, status="unavailable", reason=safe_error(exc))
        from .windows_report import refresh

        refresh(state)
        return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--repo", required=True, type=Path)
    args = parser.parse_args()
    raise SystemExit(inspect(args.state, args.repo))
