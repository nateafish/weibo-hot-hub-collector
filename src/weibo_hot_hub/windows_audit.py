from __future__ import annotations

import argparse
import json
from datetime import datetime
from pathlib import Path

from .storage import slug_id
from .weibo import ENGAGEMENT_FIELDS
from .windows_collector import BEIJING, archive_roots, hour_directory, read_json
from .windows_publish import ArchiveGit, answer_path, archive_hour


AUDIT_VERSION = 3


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


def capture_manifest(directory: Path, run: dict) -> dict:
    manifest = read_json(directory / "batch.json")
    if (manifest["id"], manifest["trigger"], manifest["started_at"], manifest["finished_at"]) != (
        run["collector"]["batch_id"], run["collector"]["trigger"], run["started_at"], run["finished_at"],
    ):
        raise ValueError("stored batch manifest differs from the run")
    times = [datetime.fromisoformat(manifest[key]) for key in ("invoked_at", "started_at", "finished_at")]
    if any(value.utcoffset() is None for value in times) or times != sorted(times):
        raise ValueError("invalid capture timeline")
    return manifest


def verify_reference_capture(original: dict, published: dict, path: str) -> None:
    for field in ("capture_hour", "captured_at", "answer_version"):
        if original[field] != published[field]:
            raise ValueError(f"changed reference capture in {path}")
    before, after = original["posts"], published["posts"]
    if [row["mid"] for row in before] != [row["mid"] for row in after]:
        raise ValueError(f"changed reference membership in {path}")
    for saved, row in zip(before, after):
        if (saved["category"] != row["category"]
                or (saved["account"] is not None and saved["account"] != row["account"])
                or any(saved["engagement"][field] is not None and saved["engagement"][field] != row["engagement"][field]
                       for field in ENGAGEMENT_FIELDS)):
            raise ValueError(f"changed reference observation in {path}")


def audit(state: Path, git: ArchiveGit, revision: str, hour: str) -> dict:
    archive_hour(hour)
    suffix = f"{hour}.json"
    directory = hour_directory(hour)
    roots = tuple(reversed(archive_roots(state)))
    batch = next((
        root / "batches" / directory / "data"
        for root in roots
        if (root / "batches" / directory / "data" / "post-runs" / suffix).is_file()
    ), None)
    if batch is None:
        raise ValueError(f"Windows batch is missing for {hour}")
    local = read_json(batch / "post-runs" / suffix)
    window = capture_manifest(batch.parent, local)
    record_time(local["started_at"], hour)
    post_totals = counts()
    reference_totals = counts()
    reference_posts = accounts = ordinary_posts = pages = 0
    reference_links = reference_excerpts = 0
    lookups = []
    sample = None
    reference_sample = None
    with git.blobs(revision) as read:
        cloud = json.loads(read(f"data/runs/{suffix}"))
        hotlist = json.loads(read(f"data/hotlists/{suffix}"))
        remote = json.loads(read(f"data/post-runs/{suffix}"))
        for record in (cloud, hotlist, local, remote):
            record_time(record["captured_at"], hour)
        source = cloud.get("collector", {}).get("role") or "github_actions"
        enrichment = {}
        ai_batch = None
        if source == "local_enrichment":
            record_time(cloud["started_at"], hour)
            ai_batch = next((
                root / "enrichment-batches" / directory for root in roots
                if (root / "enrichment-batches" / directory / "data" / "runs" / suffix).is_file()
            ), None)
            if ai_batch is None or read_json(ai_batch / "data" / "runs" / suffix) != cloud:
                raise ValueError("local enrichment batch differs from the published run")
            enrichment = capture_manifest(ai_batch, cloud)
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
        if len(hotlist["topics"]) != cloud["hotlist_count"] or remote != local:
            raise ValueError("cloud or Windows report mismatch")
        paths = sorted(batch.glob(f"topics/*/post-index/{suffix}"))
        for path in paths:
            relative = path.relative_to(batch).as_posix()
            topic = relative.split("/")[1]
            objects = batch / "topics" / topic / "posts" / "objects"
            index = read_json(path)
            published = json.loads(read(f"data/{relative}"))
            record_time(index["captured_at"], hour)
            if published != index:
                raise ValueError(f"changed Windows post index in {relative}")
            members = [mid for group in index["pages"] for mid in group]
            if len(members) != len(set(members)) or len(members) != index["unique_posts"]:
                raise ValueError(f"duplicate or uncounted post in {relative}")
            for mid in members:
                if not (objects / f"{mid}.json").is_file():
                    raise ValueError(f"ordinary post object missing in {relative}")
                check_counts(index["engagement"][mid], post_totals)
            if sample is None and members:
                sample = {
                    "topic": topic, "pages": published["pages"],
                    "unique_posts": published["unique_posts"],
                }
            ordinary_posts += len(members)
            pages += len(index["pages"])
        if (ordinary_posts, pages, len(paths)) != (
            local["summary"]["posts"], local["summary"]["pages"], local["summary"]["topics_with_posts"],
        ):
            raise ValueError("Windows run totals do not match its indices")
        topics = {slug_id(row["topic_id"]) for row in cloud["topics"] if row.get("topic_id")}
        ref_dirs = [f"data/topics/{topic}/reference-index/{hour}" for topic in sorted(topics)]
        paths = git.git("ls-tree", "-rz", "--name-only", revision, "--", *ref_dirs) if ref_dirs else b""
        refs = paths.decode().split("\0")
        refs = [path for path in refs if path]
        for path in refs:
            snapshot = json.loads(read(path))
            record_time(snapshot["capture_hour"], hour)
            topic = path.split("/")[2]
            topic_root = f"data/topics/{topic}"
            answer = answer_path(snapshot["answer_path"])
            published_answer = read(f"{topic_root}/{answer}")
            if not published_answer:
                raise ValueError(f"reference answer missing in {path}")
            if ai_batch is not None:
                original = read_json(ai_batch / path)
                verify_reference_capture(original, snapshot, path)
                local_answer = (ai_batch / topic_root / answer_path(original["answer_path"])).read_bytes()
                local_body = local_answer.partition(b"\n---\n")[2]
                if not local_body or local_body != published_answer.partition(b"\n---\n")[2]:
                    raise ValueError(f"changed reference answer in {path}")
            posts = snapshot["posts"]
            if len(posts) != snapshot["reported_count"] or len(posts) != len({row["mid"] for row in posts}):
                raise ValueError(f"reference index count mismatch in {path}")
            trace = json.loads(read(f"{topic_root}/{answer.with_suffix('.references.json')}") or b"{}")
            trace_posts = {row["mid"]: row for row in trace.get("posts", [])}
            for post in posts:
                row = trace_posts.get(post["mid"], {})
                reference_links += bool(row.get("url"))
                reference_excerpts += bool(row.get("excerpt"))
                if row.get("url") and (
                    reference_sample is None or (not reference_sample["excerpt"] and row.get("excerpt"))
                ):
                    reference_sample = {
                        "topic": topic,
                        "version": "-".join(answer.parts[1:]).removesuffix(".md"),
                        "mid": post["mid"], "url": row["url"], "excerpt": row.get("excerpt"),
                    }
                accounts += bool(post.get("account"))
                check_counts(post["engagement"], reference_totals)
            reference_posts += len(posts)
    if (len(refs), reference_posts) != (cloud["references"]["snapshots"], cloud["references"]["posts"]):
        raise ValueError("cloud reference totals do not match the archive")
    return {
        "audit_version": AUDIT_VERSION, "hour": hour, "commit": revision,
        "hotlist": len(hotlist["topics"]), "ordinary_posts": ordinary_posts,
        "ordinary_pages": pages, "post_engagement": post_totals, "reference_posts": reference_posts,
        "reference_indices": len(refs), "references_with_account": accounts, "reference_engagement": reference_totals,
        "references_with_link": reference_links, "references_with_excerpt": reference_excerpts,
        "window_started_at": local["started_at"], "window_finished_at": local["finished_at"],
        "window_invoked_at": window["invoked_at"], "window_trigger": window["trigger"], "window_commit": window.get("commit"),
        "enrichment_started_at": cloud.get("started_at"), "enrichment_finished_at": cloud.get("finished_at"),
        "enrichment_source": source, "enrichment_invoked_at": enrichment.get("invoked_at"),
        "enrichment_trigger": enrichment.get("trigger"), "enrichment_commit": enrichment.get("commit"),
        "enrichment_selected": cloud["selected_count"], "enrichment_summary": cloud["summary"],
        "supplement_lookups": lookups, "site_post_sample": sample, "site_reference_sample": reference_sample,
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
