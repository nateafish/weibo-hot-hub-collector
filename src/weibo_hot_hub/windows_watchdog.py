from __future__ import annotations

import argparse
import subprocess
from contextlib import closing
from datetime import datetime, timedelta
from http.client import HTTPConnection, HTTPException
from pathlib import Path

from .storage import atomic_json
from .weibo import LoginRequired
from .windows_audit import audit
from .windows_collector import (
    archive_roots, configured_path, hour_directory, local_enrichment_primary, log, now, process_lock, read_json,
    safe_error,
)
from .windows_publish import COLLECTOR_REPOSITORY, ArchiveGit, RemoteError
from .windows_site import PORT, active_site


TRACKING_REF = "refs/remotes/origin/main"


def request_task(name: str) -> str:
    try:
        result = subprocess.run(
            ["schtasks.exe", "/Run", "/TN", f"Weibo Hot Hub - {name}"], stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        return "requested" if result.returncode == 0 else "unavailable"
    except (OSError, subprocess.TimeoutExpired):
        return "unavailable"


def site_available() -> bool:
    try:
        with closing(HTTPConnection("127.0.0.1", PORT, timeout=3)) as connection:
            connection.request("HEAD", "/site-data/manifest.json")
            return connection.getresponse().status == 200
    except (OSError, HTTPException):
        return False


def verify_saved_hours(
    state: Path, mirror: ArchiveGit, head: str, check_time: datetime,
    origin: ArchiveGit, site_head: str | None, site_serving: bool,
) -> None:
    if len(head) != 40:
        return
    for offset in (1, 0):
        hour = (check_time - timedelta(hours=offset)).strftime("%Y/%m/%d/%H")
        suffix = f"{hour}.json"
        receipt = state / "hourly-audits" / f"{hour_directory(hour)}.json"
        names = ("hotlists", "runs", "post-runs")
        site_ready = bool(site_serving and site_head and origin.has_blob(site_head, f"data/post-runs/{suffix}"))
        if receipt.is_file():
            saved = read_json(receipt)
            if site_ready and not saved.get("local_site"):
                atomic_json(receipt, {**saved, "local_site": True})
            continue
        if not all(mirror.has_blob(head, f"data/{name}/{suffix}") for name in names):
            continue
        try:
            result = audit(state, mirror, head, hour)
            atomic_json(receipt, {**result, "local_site": site_ready})
            log(state, "watchdog_audit", hour=hour, status="passed", commit=head,
                ordinary_posts=result["ordinary_posts"], reference_posts=result["reference_posts"])
        except Exception as exc:
            log(state, "watchdog_audit", hour=hour, status="needs_attention", reason=safe_error(exc))


def inspect(state: Path, repo: Path) -> int:
    with process_lock(state, "watchdog.lock") as locked:
        if not locked:
            return 0
        check_time = now()
        hour = check_time.strftime("%Y/%m/%d/%H")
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

        mirror_path = configured_path(state, "mirror-repo.txt", repo)
        mirror = ArchiveGit(mirror_path, COLLECTOR_REPOSITORY)
        mirror_head = mirror.git("rev-parse", TRACKING_REF, check=False).decode().strip()
        mirrored = len(mirror_head) == 40 and mirror.has_blob(mirror_head, f"data/post-runs/{hour}.json")
        if merged and not mirrored:
            actions["mirror"] = request_task("Archive Mirror")
        site_root = configured_path(state, "site-root.txt", state / "site")
        site_head = active_site(site_root).get("revision")
        site_data = bool(site_head and git.has_blob(site_head, f"data/post-runs/{hour}.json"))
        site_serving = site_available()
        if merged and not site_data:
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
