from __future__ import annotations

import json
from collections import defaultdict
from contextlib import nullcontext
from datetime import datetime
from itertools import islice
from pathlib import Path, PurePosixPath

import httpx

from .ai_search import (
    REFERENCE_CATEGORIES, REFERENCE_STOP_STATUSES, WINDOWS_REFERENCE_INTERVAL_SECONDS,
    fetch_reference_posts, pace_reference_requests,
)
from .storage import atomic_json, slug_id
from .weibo import ENGAGEMENT_FIELDS, INTERACTION_FIELDS, client, fetch_full_mblog, mobile_client, post_from_mblog
from .windows_chrome import ChromeSessionError, read_cookies
from .windows_collector import (
    archive_roots, configured_path, hour_directory, local_enrichment_primary, log, now,
    process_lock, read_json, safe_error, stamp,
)
from .windows_publish import ArchiveGit, RemoteError, json_bytes, save_batch


CATEGORY_LOOKUP = "all_public_categories"
DIRECT_DETAIL_LIMIT = 120
RETRYABLE_DETAIL_STATUSES = {408, 500, 502, 503, 504}


class LocalReferenceArchive:
    def __init__(self, root: Path):
        self.root = root

    def blobs(self, _revision: str):
        def read(path: str) -> bytes | None:
            target = self.root / path
            return target.read_bytes() if target.is_file() else None

        return nullcontext(read)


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
        account_sample = next((sample for sample in samples if sample.get("account")), {})
        account = row.get("account") or account_sample.get("account")
        enriched = {**row, "account": account, "engagement": fill_counts(row["engagement"], samples)}
        if not row.get("account") and account_sample.get("reference_observation"):
            enriched["reference_observations"] = {
                **(row.get("reference_observations") or {}), "account": account_sample["reference_observation"],
            }
        rows.append(enriched)
    resolved = sum(bool(row.get("account")) or any(
        row["engagement"].get(field) is not None for field in INTERACTION_FIELDS
    ) for row in rows)
    return {**document, "posts": rows, "resolved_count": max(resolved, document.get("resolved_count", 0))}


def reference_needs_details(row: dict, samples: list[dict]) -> bool:
    account = row.get("account") or any(sample.get("account") for sample in samples)
    engagement = fill_counts(row["engagement"], samples)
    return not account or any(engagement.get(field) is None for field in INTERACTION_FIELDS)


def lookup_sources(git: ArchiveGit, base: str, paths: list[str], run: dict, data: Path,
                   hour: str, state: Path, *, category_only: bool = False,
                   direct_only: bool = False, allow_network: bool = True,
                   previous_sources: dict | None = None, review: dict | None = None) -> dict:
    by_topic = defaultdict(list)
    with git.blobs(base) as read:
        for path in paths:
            content = read(path)
            if content:
                by_topic[path.split("/")[2]].extend(json.loads(content)["posts"])
    queries = {
        slug_id(item["topic_id"]): item["query"] for item in run["topics"] if item.get("topic_id")
    }
    source = previous_sources if previous_sources is not None else {}
    categories = {label: category for category, label in REFERENCE_CATEGORIES.items() if category != "media"}
    pc = None
    initial_responses = (run.get("reference_http") or {}).get("responses", {})
    stop_statuses = sorted(status for status in REFERENCE_STOP_STATUSES if initial_responses.get(str(status)))
    if stop_statuses:
        log(state, "reference_network_supplement_paused", hour=hour, statuses=stop_statuses)
    elif allow_network and not direct_only and now().strftime("%Y/%m/%d/%H") == hour:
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
            matching = source.setdefault(topic, {})
            wanted = {}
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
                    samples = matching.setdefault(mid, [])
                    if post not in samples:
                        samples.append(post)
                if reference_needs_details(row, matching.get(mid, [])):
                    wanted[mid] = row
            if pc and wanted and topic in queries and now().strftime("%Y/%m/%d/%H") == hour:
                query = queries[topic]
                if not category_only:
                    add_reference_posts(matching, fetch_reference_posts(http, query, set(wanted)))
                pending = {mid for mid, row in wanted.items() if reference_needs_details(row, matching.get(mid, []))}
                for category in categories.values():
                    if not pending or now().strftime("%Y/%m/%d/%H") != hour:
                        break
                    eligible = {mid for mid in pending if categories.get(wanted[mid].get("category"), category) == category}
                    if not eligible:
                        continue
                    found = fetch_reference_posts(http, query, eligible, category=category)
                    add_reference_posts(matching, found)
                    pending.difference_update(
                        mid for mid in found if not reference_needs_details(wanted[mid], matching[mid])
                    )
            source[topic] = matching
    if http_stats:
        log(state, "reference_supplement_http", hour=hour, **http_stats)
    responses = http_stats["responses"] if http_stats else initial_responses
    restricted = any(responses.get(str(status)) for status in REFERENCE_STOP_STATUSES | {401, 403})
    if allow_network and not restricted and (http_stats or direct_only):
        try:
            lookup_original_details(git, base, paths, hour, state, source, maintenance_window=direct_only,
                                    review=review)
        except Exception as exc:
            log(state, "reference_original_lookup_incomplete", hour=hour, reason=safe_error(exc))
    return source


def lookup_original_details(
    git: ArchiveGit, base: str, paths: list[str], hour: str, state: Path, sources: dict,
    *, maintenance_window: bool = False, review: dict | None = None,
) -> None:
    def within_window() -> bool:
        current = now()
        return current.strftime("%Y/%m/%d/%H") == hour and (not maintenance_window or 30 <= current.minute < 58)

    if not within_window():
        return
    completed = set(review.get("checked_mids", [])) if review is not None else set()
    targets = defaultdict(set)
    interaction_targets = defaultdict(set)
    with git.blobs(base) as read:
        for path in paths:
            document = json.loads(read(path))
            if not document.get("answer_path"):
                continue
            topic = path.split("/")[2]
            answer = PurePosixPath(document["answer_path"].replace("\\", "/")).with_suffix(".references.json")
            content = read(f"data/topics/{topic}/{answer}")
            if not content:
                continue
            excerpts = {row["mid"] for row in json.loads(content)["posts"] if row.get("excerpt")}
            existing = sources.get(topic, {})
            for row in document["posts"]:
                mid = row["mid"]
                if mid in completed:
                    continue
                samples = existing.get(mid, [])
                has_account = row.get("account") or any(sample.get("account") for sample in samples)
                has_excerpt = mid in excerpts or any(sample.get("excerpt") for sample in samples)
                if not has_account or not has_excerpt:
                    targets[mid].add(topic)
                elif maintenance_window:
                    engagement = fill_counts(row["engagement"], samples)
                    if all(engagement.get(field) is None for field in INTERACTION_FIELDS):
                        interaction_targets[mid].add(topic)
    for mid, topics in interaction_targets.items():
        targets[mid].update(topics)
    if not targets:
        return
    from .windows_credentials import recover

    try:
        _, mobile = recover(state)
    except Exception as exc:
        if review is not None:
            review["retry_needed"] = isinstance(exc, httpx.RequestError) or (
                isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code in RETRYABLE_DETAIL_STATUSES
            )
        log(state, "reference_original_session_unavailable", hour=hour, reason=safe_error(exc))
        return
    if not mobile:
        return
    resolved = 0
    transient_failures = 0
    restricted = False
    with mobile_client(mobile) as http:
        http.timeout = httpx.Timeout(10)
        stats = pace_reference_requests(http, WINDOWS_REFERENCE_INTERVAL_SECONDS, path_prefix="/detail/")
        queue = targets.items() if maintenance_window else islice(targets.items(), DIRECT_DETAIL_LIMIT)
        for mid, topics in queue:
            if not within_window():
                break
            started_at = stamp()
            try:
                raw = fetch_full_mblog(http, mid)
                post = post_from_mblog(raw) if raw else None
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code in REFERENCE_STOP_STATUSES | {401, 403}:
                    restricted = True
                    break
                if exc.response.status_code in RETRYABLE_DETAIL_STATUSES:
                    transient_failures += 1
                    if transient_failures >= 3:
                        break
                else:
                    completed.add(mid)
                continue
            except httpx.RequestError:
                transient_failures += 1
                if transient_failures >= 3:
                    break
                continue
            except ValueError:
                completed.add(mid)
                continue
            completed.add(mid)
            if not post or post.mid != mid or not (post.body or post.account):
                continue
            observation = {"source": "m.weibo.cn/detail", "window": {
                "started_at": started_at, "finished_at": stamp(),
            }}
            for topic in topics:
                add_reference_posts(sources.setdefault(topic, {}), {mid: post}, observation=observation)
            resolved += 1
    log(state, "reference_original_http", hour=hour, targets=len(targets),
        without_interactions=len(interaction_targets), resolved=resolved, **stats)
    if review is not None:
        review["checked_mids"] = sorted(completed)
        review["retry_needed"] = bool(transient_failures) and not restricted


def add_reference_posts(matching: dict, found: dict, *, observation: dict | None = None) -> None:
    for mid, post in found.items():
        sample = {
            "account": post.account, "engagement": post.engagement, "username": post.username,
            "uid": post.uid, "created_at_text": post.created_at_text, "excerpt": post.body[:240],
            **({"reference_observation": observation} if observation else {}),
        }
        samples = matching.setdefault(mid, [])
        if observation:
            samples.append(sample)
        else:
            samples.insert(0, sample)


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
                        observations = {}
                        for sample in samples.get(row["mid"], []):
                            for key in ("account", "username", "uid", "created_at_text", "excerpt"):
                                if sample.get(key) and not row.get(key) and key not in additions:
                                    additions[key] = sample[key]
                                    if key in ("account", "excerpt") and sample.get("reference_observation"):
                                        observations[key] = sample["reference_observation"]
                        if observations:
                            additions["reference_observations"] = {
                                **(row.get("reference_observations") or {}), **observations,
                            }
                        rows.append({**row, **additions})
                    if rows != original_trace["posts"]:
                        changes[trace] = json_bytes({**original_trace, "posts": rows})
    return changes, counts


def prepare_references(git: ArchiveGit, state: Path, manifest: Path, batch: dict, base: str,
                       *, category_only: bool = False, direct_only: bool = False,
                       allow_network: bool = True) -> tuple[dict, dict]:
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
    payload = read_json(cache) if cache.is_file() else {}
    source_id = run.get("collector", {}).get("batch_id")
    if payload.get("enrichment_batch_id") and payload["enrichment_batch_id"] != source_id:
        cache = manifest.parent / "reference-supplement-published.json"
        payload = read_json(cache) if cache.is_file() else {}
    if not payload:
        log(state, "reference_lookup_started", hour=hour, snapshots=len(paths))
        started_at = stamp()
        sources = lookup_sources(git, base, paths, run, manifest.parent / "data", hour, state,
                                 category_only=category_only, direct_only=direct_only, allow_network=allow_network)
        payload = {"started_at": started_at, "finished_at": stamp(), "sources": sources}
        atomic_json(cache, payload)
    changes, coverage = plan_reference_changes(git, base, paths, payload["sources"])
    if category_only and old_report and not changes:
        return {}, {"reference_status": "complete", "reference_coverage": coverage}
    new_lookups = payload.get("lookups") or [{"started_at": payload["started_at"], "finished_at": payload["finished_at"]}]
    lookups = (old_report.get("lookups") or [{
        "started_at": old_report["lookup_started_at"], "finished_at": old_report["lookup_finished_at"],
    }]) if old_report else []
    changes[report_path] = json_bytes({
        "captured_at": run["captured_at"], "batch_id": batch["id"], "coverage": coverage,
        "cloud_coverage": run.get("references"), "category_lookup": CATEGORY_LOOKUP, "lookups": [*lookups, *new_lookups],
        "original_capture": {
            "cloud": {"started_at": run.get("started_at"), "finished_at": run.get("finished_at")},
            "windows": {"started_at": batch.get("started_at"), "finished_at": batch.get("finished_at")},
        },
    })
    return changes, {"reference_status": "complete", "reference_coverage": coverage}


def repair_references(git: ArchiveGit, state: Path, manifest: Path, batch: dict, *,
                      category_only: bool = False, direct_only: bool = False, allow_network: bool = True) -> None:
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
        changes, details = prepare_references(
            git, state, manifest, batch, base, category_only=category_only,
            direct_only=direct_only, allow_network=allow_network,
        )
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


def prepare_current_local_batch(state: Path, roots: tuple[Path, ...]) -> None:
    current = now()
    if not 30 <= current.minute < 58:
        return
    hour = current.strftime("%Y/%m/%d/%H")
    directory = hour_directory(hour)
    ordinary = next((root / "batches" / directory for root in roots
                     if (root / "batches" / directory / "batch.json").is_file()), None)
    enrichment = next((root / "enrichment-batches" / directory for root in roots
                       if (root / "enrichment-batches" / directory / "data/runs" / (hour + ".json")).is_file()), None)
    if ordinary is None or enrichment is None:
        return
    batch = read_json(ordinary / "batch.json")
    cache = ordinary / "reference-supplement.json"
    if batch["status"] not in {"pending", "uploaded"} or batch.get("reference_status"):
        return
    previous = read_json(cache) if cache.is_file() else {}
    if previous:
        if not previous.get("retry_pending"):
            return
        if (current - datetime.fromisoformat(previous["finished_at"])).total_seconds() < 300:
            return
    run = read_json(enrichment / "data/runs" / (hour + ".json"))
    paths = [path.relative_to(enrichment).as_posix()
             for path in (enrichment / "data/topics").glob(f"*/reference-index/{hour}/*.json")]
    started = stamp()
    log(state, "reference_maintenance_started", hour=hour, topic_indices=len(paths), retry=bool(previous))
    review = {"checked_mids": previous.get("checked_mids", []), "retry_needed": False}
    sources = lookup_sources(
        LocalReferenceArchive(enrichment), "", paths, run, ordinary / "data", hour, state, direct_only=True,
        previous_sources=previous.get("sources"), review=review,
    )
    finished = stamp()
    retry_pending = not previous and review["retry_needed"]
    lookups = [*previous.get("lookups", []), {"started_at": started, "finished_at": finished}]
    atomic_json(cache, {
        "started_at": previous.get("started_at", started), "finished_at": finished, "sources": sources,
        "enrichment_batch_id": run.get("collector", {}).get("batch_id"),
        "lookups": lookups, "checked_mids": review["checked_mids"], "retry_pending": retry_pending,
    })
    log(state, "reference_maintenance_cached", hour=hour, topic_indices=len(paths), retry_pending=retry_pending)


def run_reference_maintenance(state: Path, repo: Path) -> int:
    with process_lock(state, "reference-maintenance.lock") as locked:
        if not locked:
            return 0
        roots = archive_roots(state)
        try:
            prepare_current_local_batch(state, roots)
        except Exception as exc:
            log(state, "reference_maintenance_local_incomplete", reason=safe_error(exc))
        git = ArchiveGit.from_state(state, configured_path(state, "publish-repo.txt", repo))
        manifests = sorted(
            (path for root in roots for path in (root / "batches").glob("*/batch.json")),
            key=lambda path: path.parent.name,
            reverse=True,
        )
        failure = False
        for manifest in manifests:
            batch = read_json(manifest)
            current = now()
            if (batch.get("collection") != "posts" or batch.get("status") != "uploaded"
                    or batch.get("reference_status") or batch.get("repository", git.repository) != git.repository):
                continue
            if (batch["hour"] == current.strftime("%Y/%m/%d/%H") and current.minute < 30
                    and not (manifest.parent / "reference-supplement.json").is_file()):
                continue
            cache = manifest.parent / "reference-supplement.json"
            if (batch["hour"] == current.strftime("%Y/%m/%d/%H") and current.minute < 58
                    and cache.is_file() and read_json(cache).get("retry_pending")):
                continue
            try:
                base = git.fetch(timeout=15)
                prepare_references(git, state, manifest, batch, base, direct_only=True)
                with process_lock(state, "upload.lock") as publish:
                    if not publish:
                        log(state, "reference_maintenance_publish_deferred", hour=batch["hour"])
                        return 0
                    repair_references(
                        git, state, manifest, read_json(manifest), direct_only=True, allow_network=False,
                    )
            except Exception as exc:
                reason = str(exc) if isinstance(exc, RemoteError) else safe_error(exc)
                log(state, "reference_upload_retained", hour=batch["hour"], reason=reason)
                failure = True
                if isinstance(exc, RemoteError) and reason.startswith(("git_fetch_", "github_actions_status_")):
                    break
        return int(failure)
