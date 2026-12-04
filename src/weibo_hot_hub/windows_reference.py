from __future__ import annotations

import json
from collections import defaultdict
from pathlib import Path, PurePosixPath

from .ai_search import (
    REFERENCE_CATEGORIES, REFERENCE_STOP_STATUSES, WINDOWS_REFERENCE_INTERVAL_SECONDS,
    fetch_reference_posts, pace_reference_requests,
)
from .storage import atomic_json, slug_id
from .weibo import ENGAGEMENT_FIELDS, INTERACTION_FIELDS, client
from .windows_chrome import ChromeSessionError, read_cookies
from .windows_collector import local_enrichment_primary, log, now, read_json, safe_error, stamp
from .windows_publish import ArchiveGit, RemoteError, json_bytes, save_batch


CATEGORY_LOOKUP = "all_public_categories"


def cloud_references(git: ArchiveGit, base: str, hour: str) -> tuple[dict, list[str]]:
    run_path = f"data/runs/{hour}.json"
    with git.blobs(base) as read:
        contents = read(run_path)
        run = json.loads(contents) if contents else {}
    if run.get("collection") != "enrichment":
        return {}, []
    commit = git.git("log", "-1", "--format=%H", base, "--", run_path).decode().strip()
    paths = git.git("diff-tree", "--no-commit-id", "--name-only", "-r", commit, "--", "data/topics")
    return run, [path for path in paths.decode().splitlines() if f"/reference-index/{hour}/" in path]


def fill_counts(original: dict, samples: list[dict]) -> dict:
    output = dict(original)
    raw = dict(original.get("raw") or {})
    observations = dict(original.get("field_observations") or {})
    for sample in samples:
        source = sample.get("engagement") or {}
        for field in ENGAGEMENT_FIELDS:
            if output.get(field) is not None or source.get(field) is None:
                continue
            output[field] = source[field]
            if field in (source.get("raw") or {}):
                raw[field] = source["raw"][field]
            observations[field] = (source.get("field_observations") or {}).get(field) or {
                "source": source.get("source"), "observed_at": source.get("observed_at"),
            }
            if output.get("source") is None:
                output["source"] = source.get("source")
                output["observed_at"] = source.get("observed_at")
    if observations:
        output["raw"] = raw
        output["field_observations"] = observations
    return output


def supplement_snapshot(document: dict, sources: dict) -> dict:
    rows = []
    for row in document["posts"]:
        samples = sources.get(row["mid"], [])
        account = row.get("account") or next((sample["account"] for sample in samples if sample.get("account")), None)
        rows.append({**row, "account": account, "engagement": fill_counts(row["engagement"], samples)})
    resolved = sum(bool(row.get("account")) or any(
        row["engagement"].get(field) is not None for field in INTERACTION_FIELDS
    ) for row in rows)
    return {**document, "posts": rows, "resolved_count": max(resolved, document.get("resolved_count", 0))}


def lookup_sources(git: ArchiveGit, base: str, paths: list[str], run: dict, data: Path,
                   hour: str, state: Path, *, category_only: bool = False) -> dict:
    by_topic = defaultdict(list)
    with git.blobs(base) as read:
        for path in paths:
            content = read(path)
            if content:
                by_topic[path.split("/")[2]].extend(json.loads(content)["posts"])
    queries = {
        slug_id(item["topic_id"]): item["query"] for item in run["topics"] if item.get("topic_id")
    }
    source = {}
    categories = [category for category in REFERENCE_CATEGORIES if category != "media"]
    pc = None
    initial_responses = (run.get("reference_http") or {}).get("responses", {})
    stop_statuses = sorted(status for status in REFERENCE_STOP_STATUSES if initial_responses.get(str(status)))
    if stop_statuses:
        log(state, "reference_network_supplement_paused", hour=hour, statuses=stop_statuses)
    elif now().strftime("%Y/%m/%d/%H") == hour:
        try:
            if local_enrichment_primary(state, hour):
                from .windows_credentials import recover

                pc, _ = recover(state / "enrichment-session")
            else:
                pc, _ = read_cookies(state / "chrome-profile")
        except Exception as exc:
            log(state, "reference_chrome_unavailable", hour=hour,
                reason=str(exc) if isinstance(exc, ChromeSessionError) else safe_error(exc))
    with client(pc) as http:
        http_stats = pace_reference_requests(http, WINDOWS_REFERENCE_INTERVAL_SECONDS) if pc else None
        for topic, rows in by_topic.items():
            topic_data = data / "topics" / topic
            path = topic_data / "post-index" / (hour + ".json")
            index = read_json(path) if path.is_file() else {}
            matching = {}
            wanted = set()
            for row in rows:
                mid = row["mid"]
                post = {
                    "account": index.get("accounts", {}).get(mid),
                    "engagement": index.get("engagement", {}).get(mid),
                }
                archived_path = topic_data / "posts" / "objects" / f"{mid}.json"
                if archived_path.is_file():
                    archived = read_json(archived_path)
                    post.update({
                        "excerpt": (archived.get("body") or "")[:240],
                        "username": archived.get("username"),
                        "uid": archived.get("uid"),
                        "created_at_text": archived.get("created_at_text"),
                    })
                if post["account"] or post["engagement"] or post.get("excerpt"):
                    matching[mid] = [post]
                merged = supplement_snapshot({"posts": [row]}, matching)["posts"][0]
                if not merged["account"] or any(merged["engagement"].get(field) is None for field in INTERACTION_FIELDS):
                    wanted.add(mid)
            if pc and wanted and topic in queries and now().strftime("%Y/%m/%d/%H") == hour:
                query = queries[topic]
                if not category_only:
                    add_reference_posts(matching, fetch_reference_posts(http, query, wanted))
                pending = set()
                for row in rows:
                    mid = row["mid"]
                    if mid not in wanted:
                        continue
                    merged = supplement_snapshot({"posts": [row]}, matching)["posts"][0]
                    if not merged["account"] or any(
                        merged["engagement"].get(field) is None for field in INTERACTION_FIELDS
                    ):
                        pending.add(mid)
                for category in categories:
                    if not pending or now().strftime("%Y/%m/%d/%H") != hour:
                        break
                    found = fetch_reference_posts(http, query, pending, category=category)
                    add_reference_posts(matching, found)
                    pending.difference_update(
                        mid for mid, post in found.items()
                        if post.account and all((post.engagement or {}).get(key) is not None for key in INTERACTION_FIELDS)
                    )
            source[topic] = matching
    if http_stats:
        log(state, "reference_supplement_http", hour=hour, **http_stats)
    return source


def add_reference_posts(matching: dict, found: dict) -> None:
    for mid, post in found.items():
        matching.setdefault(mid, []).insert(0, {
            "account": post.account, "engagement": post.engagement, "username": post.username,
            "uid": post.uid, "created_at_text": post.created_at_text, "excerpt": post.body[:240],
        })


def plan_reference_changes(git: ArchiveGit, base: str, paths: list[str], sources: dict) -> tuple[dict, dict]:
    changes = {}
    counts = {"snapshots": 0, "posts": 0, "with_account": 0, **dict.fromkeys(ENGAGEMENT_FIELDS, 0)}
    with git.blobs(base) as read:
        for path in paths:
            content = read(path)
            if not content:
                continue
            document = json.loads(content)
            topic = path.split("/")[2]
            samples = sources.get(topic, {})
            enriched = supplement_snapshot(document, samples)
            counts["snapshots"] += 1
            for post in enriched["posts"]:
                counts["posts"] += 1
                counts["with_account"] += bool(post.get("account"))
                for field in ENGAGEMENT_FIELDS:
                    counts[field] += post["engagement"].get(field) is not None
            if enriched != document:
                changes[path] = json_bytes(enriched)
            answer = PurePosixPath(document["answer_path"].replace("\\", "/"))
            if answer.parts and answer.parts[0] == "ai" and ".." not in answer.parts:
                trace = f"data/topics/{topic}/{answer.with_suffix('.references.json')}"
                value = changes.get(trace) or read(trace)
                if value:
                    original_trace = json.loads(value)
                    rows = []
                    for row in original_trace["posts"]:
                        additions = {}
                        for sample in samples.get(row["mid"], []):
                            for key in ("account", "username", "uid", "created_at_text", "excerpt"):
                                if sample.get(key) and not row.get(key):
                                    additions.setdefault(key, sample[key])
                        rows.append({**row, **additions})
                    if rows != original_trace["posts"]:
                        changes[trace] = json_bytes({**original_trace, "posts": rows})
    return changes, counts


def prepare_references(git: ArchiveGit, state: Path, manifest: Path, batch: dict, base: str,
                       *, category_only: bool = False) -> tuple[dict, dict]:
    hour = batch["hour"]
    report_path = f"data/reference-runs/{hour}.json"
    with git.blobs(base) as read:
        previous = read(report_path)
    old_report = json.loads(previous) if previous else None
    if old_report and (not category_only or old_report.get("category_lookup") == CATEGORY_LOOKUP):
        return {}, {"reference_status": "complete", "reference_coverage": old_report["coverage"]}
    run, paths = cloud_references(git, base, hour)
    if not paths:
        return {}, {"reference_status": "unavailable"}
    cache = manifest.parent / ("reference-all-categories.json" if category_only else "reference-supplement.json")
    if cache.is_file():
        payload = read_json(cache)
    else:
        log(state, "reference_lookup_started", hour=hour, snapshots=len(paths))
        started_at = stamp()
        sources = lookup_sources(git, base, paths, run, manifest.parent / "data", hour, state,
                                 category_only=category_only)
        payload = {"started_at": started_at, "finished_at": stamp(), "sources": sources}
        atomic_json(cache, payload)
    changes, coverage = plan_reference_changes(git, base, paths, payload["sources"])
    if category_only and old_report and not changes:
        return {}, {"reference_status": "complete", "reference_coverage": coverage}
    lookup = {"started_at": payload["started_at"], "finished_at": payload["finished_at"]}
    lookups = (old_report.get("lookups") or [{
        "started_at": old_report["lookup_started_at"], "finished_at": old_report["lookup_finished_at"],
    }]) if old_report else []
    changes[report_path] = json_bytes({
        "captured_at": run["captured_at"], "batch_id": batch["id"], "coverage": coverage,
        "cloud_coverage": run.get("references"), "category_lookup": CATEGORY_LOOKUP, "lookups": [*lookups, lookup],
        "original_capture": {
            "cloud": {"started_at": run.get("started_at"), "finished_at": run.get("finished_at")},
            "windows": {"started_at": batch.get("started_at"), "finished_at": batch.get("finished_at")},
        },
    })
    return changes, {"reference_status": "complete", "reference_coverage": coverage}


def repair_references(git: ArchiveGit, state: Path, manifest: Path, batch: dict, *,
                      category_only: bool = False) -> None:
    hour = batch["hour"]
    report_path = f"data/reference-runs/{hour}.json"
    for _ in range(3):
        base = git.fetch()
        with git.blobs(base) as read:
            previous = read(report_path)
        if previous and (not category_only or json.loads(previous).get("category_lookup") == CATEGORY_LOOKUP):
            record = json.loads(previous)
            details = {"reference_status": "complete", "reference_coverage": record["coverage"]}
            if record.get("batch_id") == batch["id"] and batch.get("reference_candidate"):
                details["reference_commit"] = batch["reference_candidate"]
                details["pages"] = "pending"
            save_batch(
                state, manifest, batch, "reference_merge_recovered", **details,
            )
            return
        if git.cloud_busy():
            raise RemoteError("cloud_hourly_active")
        changes, details = prepare_references(git, state, manifest, batch, base, category_only=category_only)
        if not changes:
            event = "reference_no_new_fields" if details["reference_status"] == "complete" else "reference_unavailable"
            save_batch(state, manifest, batch, event, **details)
            return
        candidate = git.build_paths(base, manifest.parent, changes, f"data: fill reference engagement {hour}")
        if git.fetch() != base:
            log(state, "reference_branch_advanced", hour=hour)
            continue
        batch["reference_candidate"] = candidate
        atomic_json(manifest, batch)
        try:
            git.push(candidate)
        except RemoteError as exc:
            if str(exc) == "branch_advanced":
                continue
            raise
        save_batch(
            state, manifest, batch, "reference_merge_finished",
            reference_commit=candidate, pages="pending" if git.pages_enabled else "disabled",
            reference_uploaded_at=stamp(), **details,
        )
        return
    raise RemoteError("branch_advanced")
