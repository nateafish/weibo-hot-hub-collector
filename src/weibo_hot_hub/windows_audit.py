from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

from .storage import slug_id
from .weibo import ENGAGEMENT_FIELDS
from .windows_collector import BEIJING, archive_roots, hour_directory, read_json
from .windows_publish import ArchiveGit, archive_hour


def record_time(value: str, hour: str) -> None:
    captured = datetime.fromisoformat(value)
    if captured.utcoffset() is None or captured.astimezone(BEIJING).strftime("%Y/%m/%d/%H") != hour:
        raise ValueError("capture hour mismatch")


def check_counts(engagement: dict, totals: dict) -> None:
    for field in ENGAGEMENT_FIELDS:
        value = engagement[field]
        if value is None:
            totals[field]["null"] += 1
            continue
        if type(value) is not int or value < 0:
            raise ValueError(f"invalid engagement count {field}")
        totals[field]["value"] += 1
        totals[field]["zero"] += value == 0


def counts() -> dict:
    return {field: {"value": 0, "zero": 0, "null": 0} for field in ENGAGEMENT_FIELDS}


def audit(state: Path, git: ArchiveGit, revision: str, hour: str) -> dict:
    archive_hour(hour)
    suffix = f"{hour}.json"
    directory = hour_directory(hour)
    batch = next((
        root / "batches" / directory / "data"
        for root in reversed(archive_roots(state))
        if (root / "batches" / directory / "data" / "post-runs" / suffix).is_file()
    ), None)
    if batch is None:
        raise ValueError(f"Windows batch is missing for {hour}")
    local = read_json(batch / "post-runs" / suffix)
    record_time(local["started_at"], hour)
    post_totals = counts()
    reference_totals = counts()
    reference_posts = accounts = ordinary_posts = pages = 0
    lookups = []
    with git.blobs(revision) as read:
        cloud = json.loads(read(f"data/runs/{suffix}"))
        hotlist = json.loads(read(f"data/hotlists/{suffix}"))
        remote = json.loads(read(f"data/post-runs/{suffix}"))
        for record in (cloud, hotlist, local, remote):
            record_time(record["captured_at"], hour)
        supplement = read(f"data/reference-runs/{suffix}")
        if supplement:
            report = json.loads(supplement)
            record_time(report["captured_at"], hour)
            lookups = report.get("lookups", [])
            for lookup in lookups:
                begin = datetime.fromisoformat(lookup["started_at"])
                end = datetime.fromisoformat(lookup["finished_at"])
                if begin.utcoffset() is None or end.utcoffset() is None or begin > end:
                    raise ValueError("invalid supplement observation time")
        if (len(hotlist["topics"]) != cloud["hotlist_count"]
                or remote["collector"]["batch_id"] != local["collector"]["batch_id"]
                or remote["summary"] != local["summary"]):
            raise ValueError("cloud or Windows report mismatch")
        paths = sorted(batch.glob(f"topics/*/post-index/{suffix}"))
        for path in paths:
            relative = path.relative_to(batch).as_posix()
            index = read_json(path)
            published = json.loads(read(f"data/{relative}"))
            record_time(index["captured_at"], hour)
            members = [mid for group in index["pages"] for mid in group]
            if len(members) != len(set(members)) or len(members) != index["unique_posts"]:
                raise ValueError(f"duplicate or uncounted post in {relative}")
            for mid in members:
                check_counts(index["engagement"][mid], post_totals)
                if index["engagement"][mid] != published["engagement"][mid]:
                    raise ValueError(f"changed Windows observation in {relative}")
            ordinary_posts += len(members)
            pages += len(index["pages"])
        if (ordinary_posts, pages, len(paths)) != (
            local["summary"]["posts"], local["summary"]["pages"], local["summary"]["topics_with_posts"],
        ):
            raise ValueError("Windows run totals do not match its indices")
        topics = {slug_id(row["topic_id"]) for row in cloud["topics"] if row.get("topic_id")}
        ref_dirs = [f"data/topics/{topic}/reference-index/{hour}" for topic in sorted(topics)]
        refs = git.git("ls-tree", "-rz", "--name-only", revision, "--", *ref_dirs).decode().strip("\0").split("\0")
        refs = [path for path in refs if path]
        for path in refs:
            snapshot = json.loads(read(path))
            record_time(snapshot["capture_hour"], hour)
            posts = snapshot["posts"]
            if len(posts) != snapshot["reported_count"] or len(posts) != len({row["mid"] for row in posts}):
                raise ValueError(f"reference index count mismatch in {path}")
            for post in posts:
                accounts += bool(post.get("account"))
                check_counts(post["engagement"], reference_totals)
            reference_posts += len(posts)
    if (len(refs), reference_posts) != (cloud["references"]["snapshots"], cloud["references"]["posts"]):
        raise ValueError("cloud reference totals do not match the archive")
    return {
        "hour": hour, "commit": revision, "hotlist": len(hotlist["topics"]), "ordinary_posts": ordinary_posts,
        "ordinary_pages": pages, "post_engagement": post_totals, "reference_posts": reference_posts,
        "reference_indices": len(refs), "references_with_account": accounts, "reference_engagement": reference_totals,
        "window_started_at": local["started_at"], "window_finished_at": local["finished_at"],
        "enrichment_started_at": cloud.get("started_at"), "enrichment_finished_at": cloud.get("finished_at"),
        "enrichment_source": cloud.get("collector", {}).get("role") or "github_actions",
        "supplement_lookups": lookups,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", required=True, type=Path)
    parser.add_argument("--git", required=True, type=Path)
    parser.add_argument("--hour", required=True)
    args = parser.parse_args()
    repository = ArchiveGit(args.git)
    revision = repository.git("rev-parse", "refs/remotes/origin/main").decode().strip()
    print(json.dumps(audit(args.state, repository, revision, args.hour), ensure_ascii=False, indent=2))
