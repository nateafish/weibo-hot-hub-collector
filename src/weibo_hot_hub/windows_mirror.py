from __future__ import annotations

import argparse
import re
from pathlib import Path

from .windows_collector import configured_path, log, process_lock, safe_error
from .windows_publish import COLLECTOR_REPOSITORY, ArchiveGit, RemoteError


TRACKING_REF = "refs/remotes/origin/main"
SOURCE_MARKER = ".archive-source"


def mirror(state: Path) -> int:
    with process_lock(state, "archive-mirror.lock") as locked:
        if not locked:
            return 0
        try:
            legacy = ArchiveGit(configured_path(state, "publish-repo.txt", Path.cwd()))
            target = ArchiveGit(configured_path(state, "mirror-repo.txt", Path.cwd()), COLLECTOR_REPOSITORY)
            try:
                recent = legacy.fetch(timeout=35)
            except RemoteError as exc:
                if str(exc) not in {"git_fetch_failed", "git_fetch_unavailable"}:
                    raise
                recent = legacy.git("rev-parse", TRACKING_REF).decode().strip()
            base = target.fetch(timeout=90)
            old_tree = target.git("ls-tree", "-z", base, "--", "data")
            source_tree = target.git("ls-tree", "-z", recent, "--", "data")
            if not source_tree or not re.fullmatch(r"[0-9a-f]{40}", recent):
                raise RemoteError("mirror_source_invalid")
            if old_tree == source_tree:
                return 0
            if target.has_blob(base, SOURCE_MARKER):
                previous = target.git("show", f"{base}:{SOURCE_MARKER}").decode().strip()
                if (not re.fullmatch(r"[0-9a-f]{40}", previous) or not target.is_ancestor(previous, recent)
                        or target.git("ls-tree", "-z", previous, "--", "data") != old_tree):
                    raise RemoteError("mirror_history_diverged")
            elif old_tree:
                raise RemoteError("mirror_data_exists_without_source")
            marker = target.git("hash-object", "-w", "--stdin", data=(recent + "\n").encode()).strip()
            entries = target.git("ls-tree", "-z", base).split(b"\0")
            entries = [
                item for item in entries
                if item and item.split(b"\t", 1)[1] not in {b"data", SOURCE_MARKER.encode()}
            ]
            entries.extend([source_tree.removesuffix(b"\0"), b"100644 blob " + marker + b"\t" + SOURCE_MARKER.encode()])
            tree = target.git("mktree", "-z", data=b"\0".join(entries) + b"\0").decode().strip()
            sha = target.git(
                "-c", "user.name=Weibo Archive", "-c", "user.email=weibo-archive@users.noreply.github.com",
                "commit-tree", tree, "-p", base, "-m", "data: update archive", "-m", f"Source: {recent}",
            ).decode().strip()
            log(state, "archive_mirror_started", source=recent, commit=sha)
            target.git("push", "--porcelain", "origin", f"{sha}:refs/heads/main", label="git_push", timeout=840)
            log(state, "archive_mirror_finished", source=recent, commit=sha, repository=target.repository)
            return 0
        except Exception as exc:
            log(state, "archive_mirror_retained", reason=str(exc) if isinstance(exc, RemoteError) else safe_error(exc))
            return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    raise SystemExit(mirror(parser.parse_args().state))
