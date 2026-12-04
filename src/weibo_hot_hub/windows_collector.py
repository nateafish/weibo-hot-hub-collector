from __future__ import annotations

import argparse
import ctypes
import json
import os
import subprocess
import tempfile
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from threading import Thread
from zoneinfo import ZoneInfo

import httpx

from .hourly import run_hourly
from .post_hourly import run_posts_hourly
from .storage import atomic_json
from .weibo import ENGAGEMENT_FIELDS, LoginRequired
from .windows_chrome import ChromeSessionError, debugger_endpoint, open_chrome, read_or_launch


BEIJING = ZoneInfo("Asia/Shanghai")


def now() -> datetime:
    return datetime.now(BEIJING)


def stamp() -> str:
    return now().isoformat(timespec="seconds")


def read_json(path: Path) -> dict:
    return json.loads(path.read_bytes())


def hour_directory(hour: str) -> str:
    if datetime.strptime(hour, "%Y/%m/%d/%H").strftime("%Y/%m/%d/%H") != hour:
        raise ValueError("invalid archive hour")
    return hour.replace("/", "-")


def local_enrichment_primary(state: Path, hour: str) -> bool:
    setting = state / "local-enrichment-from.txt"
    if not setting.is_file():
        return False
    start = setting.read_text(encoding="ascii").strip()
    return len(start) == 10 and start.isdigit() and hour.replace("/", "") >= start


def configured_path(state: Path, filename: str, default: Path) -> Path:
    setting = state / filename
    return Path(setting.read_text(encoding="utf-8-sig").strip()).resolve() if setting.is_file() else default


def archive_roots(state: Path) -> tuple[Path, ...]:
    return tuple(dict.fromkeys((state, configured_path(state, "archive-root.txt", state))))


def log(state: Path, event: str, **details: object) -> None:
    record = {"at": stamp(), "event": event, **details}
    text = json.dumps(record, ensure_ascii=True)
    path = state / "logs" / "collector.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(text + "\n")
    print(text, flush=True)


@contextmanager
def process_lock(state: Path, name: str = "collector.lock"):
    import msvcrt

    with (state / name).open("a+b") as handle:
        handle.seek(0)
        try:
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            yield False
            return
        try:
            yield True
        finally:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)


def safe_error(exc: Exception) -> str:
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    if isinstance(exc, LoginRequired):
        return "mobile_login_check" if "mobile" in str(exc).lower() else "pc_login_or_hotlist_check"
    if any(marker in str(exc) for marker in ("403", "429", "432")):
        return f"{type(exc).__name__}: upstream access or rate limit"
    return type(exc).__name__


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


def notify_login(*, enrichment: bool = False) -> None:
    session = ctypes.c_ulong()
    if ctypes.windll.kernel32.ProcessIdToSessionId(os.getpid(), ctypes.byref(session)) and session.value:
        try:
            message = ("Weibo Hot Hub: sign in at s.weibo.com in the dedicated AI Search Chrome window (OpenAiChrome)."
                       if enrichment else "Weibo Hot Hub: sign in at s.weibo.com and m.weibo.cn in the dedicated posts Chrome window (OpenChrome).")
            subprocess.Popen(
                [
                    "msg.exe", str(session.value), "/TIME:45",
                    message,
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
        except OSError:
            pass


def engagement_summary(data: Path) -> dict:
    result = {}
    for name in ("post-index", "reference-index"):
        counts = {field: {"value": 0, "zero": 0, "null": 0} for field in ENGAGEMENT_FIELDS}
        files = list(data.glob(f"topics/*/{name}/**/*.json"))
        rows = 0
        for path in files:
            document = read_json(path)
            entries = (
                document["engagement"].values()
                if name == "post-index"
                else (item["engagement"] for item in document["posts"])
            )
            for entry in entries:
                rows += 1
                for field, stats in counts.items():
                    value = entry[field]
                    if value is None:
                        stats["null"] += 1
                    elif type(value) is not int or value < 0:
                        raise ValueError("invalid engagement count")
                    else:
                        stats["value"] += 1
                        stats["zero"] += value == 0
        result[name] = {"files": len(files), "rows": rows, "fields": counts}
    return result


def finish_batch(state: Path, directory: Path, batch: dict) -> None:
    archive = directory.parent.parent.resolve()
    if archive not in archive_roots(state):
        raise ValueError("unexpected archive root")
    enrichment = batch.get("collection") == "enrichment"
    ready_root = archive / ("enrichment-batches" if enrichment else "batches")
    ready = ready_root / hour_directory(batch["hour"])
    staging_root = archive / ("enrichment-in-progress" if enrichment else "in-progress")
    if not directory.resolve().is_relative_to(staging_root.resolve()):
        raise ValueError("unexpected batch directory")
    if not ready.resolve().is_relative_to(ready_root.resolve()):
        raise ValueError("unexpected destination for batch")
    data = directory / "data"
    suffix = batch["hour"] + ".json"
    report_kind = "post-runs" if batch.get("collection") == "posts" else "runs"
    report_path = data / report_kind / suffix
    report = read_json(report_path)
    hotlist = read_json(data / "hotlists" / suffix)
    for archive in (report, hotlist):
        archive_time = datetime.fromisoformat(archive["captured_at"]).astimezone(BEIJING)
        if archive_time.strftime("%Y/%m/%d/%H") != batch["hour"]:
            raise ValueError("archive hour does not match the batch")
    counts = engagement_summary(data)
    report["collector"] = {"platform": "windows", "trigger": batch["trigger"], "batch_id": batch["id"]}
    if enrichment:
        report["collector"]["role"] = "local_enrichment"
    if report_kind == "post-runs":
        report["engagement_summary"] = counts["post-index"]
    atomic_json(report_path, report)
    batch.update(
        status="pending",
        finished_at=report["finished_at"],
        quality=report["status"],
        summary=report["summary"],
        engagement=counts,
        hotlist_count=report["hotlist_count"],
        selected_count=report["selected_count"],
    )
    if "at_30_minutes" in report:
        batch["at_30_minutes"] = report["at_30_minutes"]
        batch["page_limit"] = report["page_limit"]
        batch["benchmark"] = report["benchmark"]
    atomic_json(directory / "batch.json", batch)
    ready_root.mkdir(parents=True, exist_ok=True)
    if ready.exists():
        log(state, "local_hour_collision", hour=batch["hour"], batch_id=batch["id"], path=str(directory))
        return
    directory.rename(ready)
    log(state, "batch_ready", **batch)


def recover_batches(state: Path, *, enrichment: bool = False) -> None:
    staging = "enrichment-in-progress" if enrichment else "in-progress"
    completed = "enrichment-batches" if enrichment else "batches"
    for root in archive_roots(state):
        for manifest in sorted((root / staging).glob("*/batch.json")):
            batch = read_json(manifest)
            ready = root / completed / hour_directory(batch["hour"])
            report_kind = "post-runs" if batch.get("collection") == "posts" else "runs"
            report = manifest.parent / "data" / report_kind / (batch["hour"] + ".json")
            if report.is_file() and not ready.exists():
                finish_batch(state, manifest.parent, batch)


def check_cloud_start(state: Path, repo: Path, hour: str) -> None:
    from .windows_publish import ArchiveGit, RemoteError

    if local_enrichment_primary(state, hour) and now().minute < 40:
        return
    with process_lock(state, "cloud-dispatch.lock") as locked:
        if not locked:
            return
        receipt = state / "cloud-request.json"
        if receipt.is_file() and read_json(receipt).get("hour") == hour:
            return
        try:
            result = ArchiveGit.from_state(state, repo).dispatch_cloud_if_missing(hour)
            if result in {"already_archived", "requested"}:
                atomic_json(receipt, {"hour": hour, "result": result})
            log(state, "cloud_start_check", hour=hour, result=result)
        except RemoteError as exc:
            log(state, "cloud_start_unavailable", hour=hour, reason=str(exc))


def capture(args: argparse.Namespace, invoked_at: str, *, smoke: bool = False) -> None:
    state = args.state
    profile = state / "chrome-profile"
    posts_only = args.posts_only or (state / "cloud-and-windows").is_file()
    try:
        pc_cookie, mobile_cookie = read_or_launch(profile, args.chrome)
    except ChromeSessionError:
        from .windows_credentials import path_for, recover

        if not path_for(state).is_file():
            raise
        pc_cookie, mobile_cookie = recover(state)
        log(state, "encrypted_session_used", reason="dedicated_chrome_session_unavailable")

    remote = base = None
    if not smoke and not args.defer_upload and not posts_only:
        from .windows_publish import ArchiveGit, RemoteError

        try:
            remote = ArchiveGit.from_state(state, args.repo)
            base = remote.fetch()
        except RemoteError as exc:
            log(state, "remote_check_unavailable", reason=str(exc))
    started_at = now()
    hour = started_at.strftime("%Y/%m/%d/%H")
    claimed = False
    if not smoke:
        if any((root / "batches" / hour_directory(hour)).exists() for root in archive_roots(state)):
            log(state, "local_hour_exists", hour=hour)
            return
        if posts_only and args.trigger == "scheduled":
            Thread(target=check_cloud_start, args=(state, args.repo, hour), daemon=True).start()
        if remote and base and remote.hour_exists(base, hour):
            log(state, "remote_hour_exists", hour=hour)
            return
        if remote and base and (state / "windows-primary").is_file():
            try:
                if started_at.minute >= 40:
                    remote.cloud_busy()
                    log(state, "cloud_fallback_window", hour=hour)
                    return
                remote.capture_status(hour, "pending")
                claimed = True
                actual = now()
                if actual.minute >= 40 or actual.strftime("%Y/%m/%d/%H") != hour:
                    try:
                        remote.capture_status(hour, "failure")
                    except RemoteError as exc:
                        log(state, "capture_status_unavailable", hour=hour, reason=str(exc))
                    log(state, "cloud_fallback_window", hour=hour)
                    return
                started_at = actual
            except RemoteError as exc:
                log(state, "capture_status_unavailable", hour=hour, reason=str(exc))
                started_at = now()
                hour = started_at.strftime("%Y/%m/%d/%H")

    batch_id = uuid.uuid4().hex
    if smoke:
        directory = Path(tempfile.mkdtemp(prefix="smoke-", dir=state))
    else:
        directory = archive_roots(state)[-1] / "in-progress" / batch_id
    batch = {
        "id": batch_id, "hour": hour, "started_at": started_at.isoformat(timespec="seconds"),
        "invoked_at": invoked_at, "trigger": args.trigger, "status": "collecting",
    }
    if posts_only:
        batch["collection"] = "posts"
    if claimed:
        batch["windows_claimed"] = True
    atomic_json(directory / "batch.json", batch)
    log(state, "capture_started", **batch, smoke=smoke)
    try:
        options = {
            "max_topics": args.max_topics if smoke else 0, "started_at": started_at,
            "pc_cookie": pc_cookie, "mobile_cookie": mobile_cookie, "error_message": safe_error,
        }
        if posts_only:
            benchmark = state / "benchmark-hour"
            setting = state / "pages-per-topic"
            pages = int(setting.read_text(encoding="ascii").strip()) if setting.is_file() else 8
            if pages < 1:
                raise ValueError("pages per topic must be positive")
            if not smoke and benchmark.is_file() and benchmark.read_text(encoding="ascii").strip() == hour:
                pages = None
            report = run_posts_hourly(directory / "data", max_pages=pages, **options)
        else:
            report = run_hourly(directory / "data", pages=1, **options)
    except Exception:
        if claimed:
            try:
                remote.capture_status(hour, "failure")
            except RemoteError as exc:
                log(state, "capture_status_unavailable", hour=hour, reason=str(exc))
        raise
    if smoke:
        counts = engagement_summary(directory / "data")
        log(state, "smoke_finished", hour=hour, path=str(directory), quality=report["status"],
            summary=report["summary"], engagement=counts)
        if posts_only:
            log(state, "pagination_smoke", elapsed_seconds=report["elapsed_seconds"], stop=report["stop"],
                topics=[{"pages": item["pages"], "posts": item["unique_posts"], "stop": item["stop"]}
                        for item in report["topics"]])
        return
    finish_batch(state, directory, batch)


def main() -> int:
    parser = argparse.ArgumentParser(description="Weibo Hot Hub on Windows")
    parser.add_argument(
        "command", choices=("smoke", "collect", "retry-upload", "retry-pages", "maintain-references", "status", "open-chrome"),
    )
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--repo", type=Path, default=Path.cwd())
    parser.add_argument("--chrome", type=Path, default=Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe"))
    parser.add_argument("--trigger", choices=("manual", "scheduled"), default="manual")
    parser.add_argument("--max-topics", type=int, default=4, help="topic limit for smoke only")
    parser.add_argument("--defer-upload", action="store_true", help="keep this collection queued locally")
    parser.add_argument("--background", action="store_true", help="start Chrome with the window hidden")
    parser.add_argument("--pc-only", action="store_true", help="open the dedicated PC-only Chrome profile")
    parser.add_argument("--posts-only", action="store_true", help="use paged collection for a smoke test")
    args = parser.parse_args()
    if args.command == "smoke" and args.max_topics < 1:
        parser.error("smoke requires a positive topic limit")
    state = args.state.resolve()
    args.state = state
    args.repo = configured_path(state, "publish-repo.txt", args.repo)
    state.mkdir(parents=True, exist_ok=True)
    invoked_at = stamp()
    profile = state / "chrome-profile"
    if args.command == "open-chrome":
        if args.background:
            try:
                debugger_endpoint(profile)
                return 0
            except (OSError, ValueError, ChromeSessionError, subprocess.SubprocessError):
                pass
        open_chrome(args.chrome, profile, background=args.background, pc_only=args.pc_only)
        return 0
    if args.command == "status":
        try:
            debugger_endpoint(profile)
            print("Chrome: ready (loopback)")
        except Exception:
            print("Chrome: unavailable. Use OpenChrome, then sign in on both Weibo sites.")
        print("Archive directory:", archive_roots(state)[-1])
        for directory in ("batches", "in-progress", "enrichment-batches", "enrichment-in-progress"):
            manifests = sorted(
                (path for root in archive_roots(state) for path in (root / directory).glob("*/batch.json")),
                key=lambda path: path.parent.name,
            )
            recent = set(manifests[-5:])
            for path in manifests:
                batch = read_json(path)
                if path in recent or batch["status"] == "pending":
                    print(json.dumps(batch, ensure_ascii=True))
        return 0
    if args.command == "retry-upload" and args.trigger == "scheduled" and (state / "cloud-and-windows").is_file():
        check_cloud_start(state, args.repo, now().strftime("%Y/%m/%d/%H"))
    capturing = args.command in {"smoke", "collect"}
    result = 0
    try:
        if args.command == "maintain-references":
            from .windows_reference import run_reference_maintenance

            return run_reference_maintenance(state, args.repo)
        with process_lock(state) as locked:
            if not locked and capturing:
                log(state, "busy", trigger=args.trigger, invoked_at=invoked_at)
                return 0
            log(state, "invoked", trigger=args.trigger, command=args.command, invoked_at=invoked_at)
            if locked:
                recover_batches(state)
            if capturing:
                try:
                    capture(args, invoked_at, smoke=args.command == "smoke")
                except (ChromeSessionError, LoginRequired) as exc:
                    log(state, "check_weibo_login", reason=str(exc) if isinstance(exc, ChromeSessionError) else safe_error(exc),
                        action="OpenChrome and sign in at s.weibo.com and m.weibo.cn")
                    if args.trigger == "scheduled":
                        notify_login()
                    result = 2
        if args.command == "smoke" or args.defer_upload:
            return result
        if capturing and args.trigger == "scheduled":
            log(state, "upload_queue_requested", result=request_task("Upload Queue"))
            return result
        from .windows_publish import process_queue

        uploaded = process_queue(state, args.repo, pages_only=args.command == "retry-pages")
        return result or uploaded
    except Exception as exc:
        log(state, "operation_failed", error=safe_error(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
