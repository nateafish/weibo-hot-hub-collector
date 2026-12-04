from __future__ import annotations

import argparse
import tempfile
import uuid
from pathlib import Path

from .ai_search import WINDOWS_REFERENCE_INTERVAL_SECONDS
from .hourly import run_hourly
from .storage import atomic_json
from .weibo import LoginRequired
from .windows_chrome import read_or_launch
from .windows_collector import (
    archive_roots, configured_path, finish_batch, hour_directory, local_enrichment_primary,
    log, now, process_lock, recover_batches, request_task, safe_error, stamp,
)
from .windows_credentials import recover, refresh
from .windows_publish import ArchiveGit, RemoteError


def run(state: Path, repo: Path, chrome: Path, *, smoke_topics: int = 0) -> int:
    with process_lock(state, "enrichment.lock") as locked:
        if not locked:
            return 0
        try:
            return collect(state, repo, chrome, smoke_topics=smoke_topics)
        except Exception as exc:
            log(state, "enrichment_failed", reason=safe_error(exc))
            return 1


def collect(state: Path, repo: Path, chrome: Path, *, smoke_topics: int) -> int:
    invoked = stamp()
    roots = archive_roots(state)
    git = ArchiveGit.from_state(state, configured_path(state, "publish-repo.txt", repo))
    if not smoke_topics:
        recover_batches(state, enrichment=True)
        hour = now().strftime("%Y/%m/%d/%H")
        if not local_enrichment_primary(state, hour):
            return 0
        if any((root / "enrichment-batches" / hour_directory(hour)).exists() for root in roots):
            request_task("Upload Queue")
            return 0
        try:
            if git.hour_exists(git.fetch(timeout=8), hour):
                log(state, "enrichment_remote_already_archived", hour=hour)
                return 0
            if now().minute >= 40 and git.cloud_busy():
                log(state, "enrichment_hosted_worker_active", hour=hour)
                return 0
        except RemoteError as exc:
            log(state, "enrichment_remote_check_unavailable", hour=hour, reason=str(exc))
    session = state / "enrichment-session"
    session.mkdir(exist_ok=True)
    try:
        pc, _ = recover(session)
    except LoginRequired:
        pc, _ = read_or_launch(session / "chrome-profile", chrome, pc_only=True)
        refresh(session, pc, "")
    started = now()
    hour = started.strftime("%Y/%m/%d/%H")
    if not smoke_topics and not local_enrichment_primary(state, hour):
        return 0
    if not smoke_topics and any((root / "enrichment-batches" / hour_directory(hour)).exists() for root in roots):
        request_task("Upload Queue")
        return 0
    batch_id = uuid.uuid4().hex
    directory = (Path(tempfile.mkdtemp(prefix="enrichment-smoke-", dir=state)) if smoke_topics
                 else roots[-1] / "enrichment-in-progress" / batch_id)
    batch = {
        "id": batch_id, "hour": hour, "collection": "enrichment", "status": "collecting",
        "trigger": "manual" if smoke_topics else "scheduled", "invoked_at": invoked,
        "started_at": started.isoformat(timespec="seconds"),
    }
    atomic_json(directory / "batch.json", batch)
    if not smoke_topics:
        try:
            git.capture_status(hour, "pending", enrichment=True)
            batch["windows_claimed"] = True
            atomic_json(directory / "batch.json", batch)
        except RemoteError as exc:
            log(state, "enrichment_claim_unavailable", hour=hour, reason=str(exc))
    log(state, "enrichment_started", hour=hour, workers=2, path=str(directory), smoke=bool(smoke_topics))
    report = run_hourly(
        directory / "data", pages=1, max_topics=smoke_topics, started_at=started, pc_cookie=pc,
        error_message=safe_error, allow_public_hotlist=True, enrichment_only=True, workers=2,
        reference_request_interval=WINDOWS_REFERENCE_INTERVAL_SECONDS,
    )
    if smoke_topics:
        log(state, "enrichment_smoke_finished", hour=hour, path=str(directory), workers=2,
            quality=report["status"], summary=report["summary"], references=report["references"],
            started_at=report["started_at"], finished_at=report["finished_at"])
        return int(report["status"] != "ok")
    finish_batch(state, directory, batch)
    log(state, "enrichment_upload_queue_requested", hour=hour, result=request_task("Upload Queue"))
    return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--repo", required=True, type=Path)
    parser.add_argument("--chrome", required=True, type=Path)
    parser.add_argument("--smoke-topics", type=int, default=0)
    args = parser.parse_args()
    if args.smoke_topics < 0:
        parser.error("smoke-topics must not be negative")
    raise SystemExit(run(args.state, args.repo, args.chrome, smoke_topics=args.smoke_topics))
