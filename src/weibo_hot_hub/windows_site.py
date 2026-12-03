from __future__ import annotations

import argparse
import os
import re
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import unquote, urlsplit

from .site_export import export_site_data
from .storage import atomic_json
from .windows_collector import configured_path, log, process_lock, read_json, safe_error
from .windows_publish import ArchiveGit, RemoteError


SLOTS = ("data-a", "data-b")
PORT = 8765
TRACKING_REF = "refs/remotes/origin/main"


def active_site(root: Path) -> dict:
    pointer = root / "active-data.json"
    try:
        current = read_json(pointer)
    except (OSError, ValueError):
        return {}
    return current if current.get("slot") in SLOTS else {}


class SiteHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, root: Path, **kwargs):
        self.root = root
        super().__init__(*args, directory=root / "frontend" / "out", **kwargs)

    def translate_path(self, path: str) -> str:
        local = Path(super().translate_path(path))
        relative = local.relative_to(self.directory)
        if relative.parts and relative.parts[0] == "site-data":
            slot = active_site(self.root).get("slot", "unavailable")
            return os.fspath(self.root / slot / Path(*relative.parts[1:]))
        return os.fspath(local)

    def list_directory(self, path):
        self.send_error(404)
        return None

    def end_headers(self) -> None:
        if unquote(urlsplit(self.path).path).startswith("/site-data/"):
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def log_message(self, _format, *_args) -> None:
        pass


def changed_data(git: ArchiveGit, previous: str, revision: str) -> list[tuple[bytes, bytes]] | None:
    if not re.fullmatch(r"[0-9a-f]{40}", previous):
        return None
    try:
        fields = git.git("diff", "--name-status", "--no-renames", "-z", previous, revision, "--", "data")
    except RemoteError:
        return None
    if not fields:
        return []
    marks = fields.removesuffix(b"\0").split(b"\0")
    return list(zip(marks[::2], marks[1::2], strict=True))


def update_files(stage: Path, published: Path) -> None:
    files = [path for path in stage.rglob("*.json") if path.name != "manifest.json"]
    files.append(stage / "manifest.json")
    for path in files:
        dest = published / path.relative_to(stage)
        if path.is_symlink() or not dest.resolve().is_relative_to(published):
            raise RemoteError("unexpected_site_output")
        dest.parent.mkdir(parents=True, exist_ok=True)
        for attempt in range(4):
            try:
                path.replace(dest)
                break
            except PermissionError:
                if attempt == 3:
                    raise
                time.sleep(0.1)


def refresh(root: Path, state: Path) -> int:
    with process_lock(state, "site-refresh.lock") as locked:
        if not locked:
            return 0
        try:
            legacy_path = configured_path(state, "publish-repo.txt", Path.cwd())
            origin = ArchiveGit.from_state(state, legacy_path)
            revision = origin.git("rev-parse", TRACKING_REF).decode().strip()
            if not re.fullmatch(r"[0-9a-f]{40}", revision):
                raise RemoteError("invalid_site_revision")
            current = active_site(root)
            if current.get("revision") == revision:
                return 0
            worktree = root / "archive-view"
            if worktree.resolve() != worktree or not (worktree / ".git").is_file():
                raise RemoteError("site_archive_view_missing")
            git = ArchiveGit(worktree)
            common = git.git("rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
            if Path(common).resolve() != legacy_path.resolve():
                raise RemoteError("unexpected_site_archive_view")
            if origin.repo != legacy_path:
                git.git("fetch", "--quiet", "--no-tags", os.fspath(origin.repo), TRACKING_REF,
                        label="site_archive_fetch", timeout=180)
            if git.git("rev-parse", "HEAD").decode().strip() != revision:
                git.git("-c", "core.longpaths=true", "reset", "--hard", "--quiet", revision,
                        label="site_archive_update", timeout=600)
            slot = SLOTS[1] if current.get("slot") == SLOTS[0] else SLOTS[0]
            output = (root / slot).resolve()
            if output != root / slot:
                raise RemoteError("unexpected_site_output")
            changes = changed_data(git, current.get("revision", ""), revision)
            previous = None
            topics = None
            if current and changes is not None and all(status != b"D" for status, _ in changes):
                previous = (root / current["slot"]).resolve()
                if previous != root / current["slot"]:
                    raise RemoteError("unexpected_site_output")
                if not changes:
                    atomic_json(root / "active-data.json", {**current, "revision": revision})
                    return 0
                topics = {
                    path.split(b"/", 3)[2].decode()
                    for _, path in changes if path.startswith(b"data/topics/") and path.count(b"/") >= 3
                }
            log(state, "local_site_refresh_started", revision=revision, incremental=previous is not None)
            result = export_site_data(worktree / "data", output, previous_root=previous, changed_topics=topics)
            if not result["latest_date"]:
                raise RemoteError("local_site_empty")
            if previous is not None:
                update_files(output, previous)
                slot = current["slot"]
            atomic_json(root / "active-data.json", {"revision": revision, "slot": slot})
            log(state, "local_site_refreshed", revision=revision, latest_date=result["latest_date"],
                latest_hour=result["latest_hour"], dates=len(result["available_dates"]), topics=result["topic_count"])
            return 0
        except Exception as exc:
            log(state, "local_site_refresh_retained", reason=str(exc) if isinstance(exc, RemoteError) else safe_error(exc))
            return 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("serve", "refresh"))
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    root = configured_path(args.state, "site-root.txt", args.state / "site").resolve()
    if args.command == "refresh":
        return refresh(root, args.state)
    if not (root / "frontend" / "out" / "index.html").is_file():
        return 1
    with ThreadingHTTPServer(("127.0.0.1", PORT), partial(SiteHandler, root=root)) as server:
        log(args.state, "local_site_started", port=PORT)
        server.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
