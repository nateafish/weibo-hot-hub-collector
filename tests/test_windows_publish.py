import json
import subprocess
from contextlib import nullcontext
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from weibo_hot_hub import windows_credentials, windows_publish, windows_reference
from weibo_hot_hub.ai_search import normalize_ai_answer
from weibo_hot_hub.hotlist import HotTopic
from weibo_hot_hub.post_hourly import run_posts_hourly
from weibo_hot_hub.storage import atomic_json, save_ai_answer
from weibo_hot_hub.topic import TopicIdentityMissing
from weibo_hot_hub.weibo import Post
from weibo_hot_hub.windows_collector import recover_batches
from weibo_hot_hub.windows_publish import ArchiveCollision, ArchiveGit, json_bytes, merge_archive, merge_post_index
from weibo_hot_hub.windows_reference import supplement_snapshot


HOUR = "2026/12/03/10"
PREFIX = "data/topics/sample"


def archive(tmp_path: Path) -> Path:
    root = tmp_path / "data"
    for kind in ("hotlists", "runs"):
        atomic_json(root / kind / (HOUR + ".json"), {"captured_at": "2026-12-03T10:00:00+08:00"})
    return root


@pytest.mark.parametrize(("current", "responses"), [
    ("2026-12-03T11:00:00+08:00", {}),
    ("2026-12-03T10:24:00+08:00", {"200": 12, "418": 1}),
])
def test_reference_lookup_reuses_archived_post_excerpt(tmp_path, monkeypatch, current, responses):
    monkeypatch.setattr(windows_reference, "now", lambda: datetime.fromisoformat(current))
    monkeypatch.setattr(windows_reference, "read_cookies", lambda _: pytest.fail("unexpected network lookup"))
    monkeypatch.setattr(windows_reference, "client", lambda cookie: nullcontext(None))
    body = "正文" * 140
    atomic_json(tmp_path / "topics/sample/posts/objects/123.json", {"mid": "123", "body": body})
    reference = f"{PREFIX}/reference-index/{HOUR}/100000.json"
    trace = f"{PREFIX}/ai/2026/12/03/100000-sample.references.json"
    remote = {
        reference: json_bytes({
            "answer_path": "ai/2026/12/03/100000-sample.md", "resolved_count": 0,
            "posts": [{"mid": "123", "account": None, "engagement": {}}],
        }),
        trace: json_bytes({"posts": [{"mid": "123", "url": "https://m.weibo.cn/detail/123", "excerpt": None}]}),
    }
    git = SimpleNamespace(blobs=lambda revision: nullcontext(remote.get))

    run = {"topics": [], "reference_http": {"responses": responses}}
    sources = windows_reference.lookup_sources(git, "base", [reference], run, tmp_path, HOUR, tmp_path)
    changes, _ = windows_reference.plan_reference_changes(git, "base", [reference], sources)

    assert list(changes) == [trace]
    assert json.loads(changes[trace])["posts"][0] == {
        "mid": "123", "url": "https://m.weibo.cn/detail/123", "excerpt": body[:240],
    }


def test_reference_category_lookups_skip_completed_and_unrelated_posts(tmp_path, monkeypatch):
    reference = f"{PREFIX}/reference-index/{HOUR}/100000.json"
    rows = [
        {"mid": mid, "account": {"badge": "蓝V"}, "category": category,
         "engagement": {"reposts_count": None, "comments_count": 2, "attitudes_count": 3}}
        for mid, category in (("1", "认证用户"), ("2", None))
    ]
    git = SimpleNamespace(blobs=lambda _: nullcontext({reference: json_bytes({"posts": rows})}.get))
    requested = []

    def lookup(_http, _query, mids, *, category):
        requested.append((category, mids))
        return {mid: Post(mid, None, None, None, "excerpt", None, engagement={"reposts_count": 0}) for mid in mids}

    monkeypatch.setattr(windows_reference, "now", lambda: datetime.fromisoformat("2026-12-03T10:24:00+08:00"))
    monkeypatch.setattr(windows_reference, "local_enrichment_primary", lambda *_: False)
    monkeypatch.setattr(windows_reference, "read_cookies", lambda _: ("session", ""))
    monkeypatch.setattr(windows_reference, "client", lambda _: nullcontext(None))
    monkeypatch.setattr(windows_reference, "pace_reference_requests", lambda *_: {})
    monkeypatch.setattr(windows_reference, "fetch_reference_posts", lookup)

    run = {"topics": [{"topic_id": "sample", "query": "#sample#"}]}
    sources = windows_reference.lookup_sources(git, "base", [reference], run, tmp_path, HOUR, tmp_path, category_only=True)

    assert requested == [("gold_orange_v", {"2"}), ("verified", {"1"})]
    assert {mid: samples[0]["engagement"]["reposts_count"] for mid, samples in sources["sample"].items()} == {"1": 0, "2": 0}


def test_original_reference_is_fetched_once_and_keeps_its_observation_time(tmp_path, monkeypatch):
    references = [f"data/topics/{topic}/reference-index/{HOUR}/100000.json" for topic in ("first", "second")]
    traces = [f"data/topics/{topic}/ai/2026/12/03/100000-sample.references.json" for topic in ("first", "second")]
    archive = {
        **{path: json_bytes({
            "answer_path": "ai/2026/12/03/100000-sample.md", "resolved_count": 0,
            "posts": [
                {"mid": "123", "account": None, "engagement": {"comments_count": 0}},
                {"mid": "456", "account": {"badge": "蓝V"}, "engagement": {}},
            ],
        }) for path in references},
        **{path: json_bytes({"posts": [
            {"mid": "123", "excerpt": None}, {"mid": "456", "excerpt": "已有正文"},
        ]}) for path in traces},
    }
    git = SimpleNamespace(blobs=lambda _: nullcontext(archive.get))
    requests = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request.url.path)
        status = {"id": request.url.path.rsplit("/", 1)[-1], "text": "正文",
                  "user": {"id": "11", "screen_name": "作者", "verified": False},
                  "comments_count": 9}
        return httpx.Response(200, text="var $render_data = " + json.dumps([{"status": status}]) + "[0]")

    monkeypatch.setattr(windows_reference, "now", lambda: datetime.fromisoformat("2026-12-03T10:31:00+08:00"))
    monkeypatch.setattr(windows_reference, "WINDOWS_REFERENCE_INTERVAL_SECONDS", 0)
    monkeypatch.setattr(windows_credentials, "recover", lambda _: ("pc", "mobile"))
    monkeypatch.setattr(
        windows_reference, "mobile_client", lambda _: httpx.Client(transport=httpx.MockTransport(respond)),
    )
    sources = {}

    windows_reference.lookup_original_details(git, "base", references, HOUR, tmp_path, sources, maintenance_window=True)
    changes, totals = windows_reference.plan_reference_changes(git, "base", references, sources)

    assert requests == ["/detail/123", "/detail/456"]
    assert totals["with_account"] == 4
    for path in references:
        row, interactions = json.loads(changes[path])["posts"]
        assert row["engagement"]["comments_count"] == 0
        assert row["reference_observations"]["account"]["source"] == "m.weibo.cn/detail"
        assert interactions["engagement"]["comments_count"] == 9
        assert interactions["account"] == {"badge": "蓝V"}
    for path in traces:
        row, existing = json.loads(changes[path])["posts"]
        assert row["excerpt"] == "正文"
        assert row["reference_observations"]["excerpt"]["source"] == "m.weibo.cn/detail"
        assert existing["excerpt"] == "已有正文"


@pytest.mark.parametrize("temporary_failure", [False, True])
def test_half_hour_review_prepares_raw_files_once_even_before_upload(tmp_path, monkeypatch, temporary_failure):
    root = tmp_path / "archive"
    state = tmp_path / "state"
    ordinary = root / "batches/2026-12-03-10"
    enrichment = root / "enrichment-batches/2026-12-03-10"
    reference = f"data/topics/sample/reference-index/{HOUR}/100000.json"
    atomic_json(ordinary / "batch.json", {"status": "pending"})
    atomic_json(enrichment / "data/runs" / (HOUR + ".json"), {"collector": {"batch_id": "original-ai"}})
    atomic_json(enrichment / reference, {"posts": [{"mid": "123"}]})
    calls = []
    clock = "2026-12-03T10:24:00+08:00"

    def lookup(archive, revision, paths, _run, raw_posts, hour, _state, *, direct_only, previous_sources, review):
        assert direct_only and hour == HOUR and raw_posts == ordinary / "data"
        if not calls:
            assert previous_sources is None and review["checked_mids"] == []
            review["retry_needed"] = temporary_failure
            review["checked_mids"] = ["123"]
        else:
            assert previous_sources["sample"]["123"][0]["excerpt"] == "原帖摘录"
            assert review["checked_mids"] == ["123"]
        assert paths == [reference]
        with archive.blobs(revision) as read:
            assert json.loads(read(reference))["posts"][0]["mid"] == "123"
        calls.append(hour)
        return {"sample": {"123": [{"excerpt": "原帖摘录"}]}}

    monkeypatch.setattr(windows_reference, "lookup_sources", lookup)
    monkeypatch.setattr(windows_reference, "now", lambda: datetime.fromisoformat(clock))
    monkeypatch.setattr(windows_reference, "stamp", lambda: clock)
    windows_reference.prepare_current_local_batch(state, (root,))
    assert not calls
    clock = "2026-12-03T10:31:00+08:00"
    windows_reference.prepare_current_local_batch(state, (root,))
    windows_reference.prepare_current_local_batch(state, (root,))
    assert calls == [HOUR]
    clock = "2026-12-03T10:41:00+08:00"
    windows_reference.prepare_current_local_batch(state, (root,))
    clock = "2026-12-03T10:51:00+08:00"
    windows_reference.prepare_current_local_batch(state, (root,))
    assert len(calls) == (2 if temporary_failure else 1)
    payload = json.loads((ordinary / "reference-supplement.json").read_bytes())
    assert payload["enrichment_batch_id"] == "original-ai"
    assert not payload["retry_pending"]


def test_older_batch_merges_history_and_preserves_newer_topic_state(tmp_path):
    data = archive(tmp_path)
    topic = data / "topics/sample"
    old_at = "2026-12-03T10:00:00+08:00"
    new_at = "2026-12-03T11:00:00+08:00"
    trend = topic / "trends/2026/12-03.jsonl"
    trend.parent.mkdir(parents=True)
    trend.write_text('{"capture_hour":"2026-12-03T10+0800","reads":3}\n', encoding="utf-8")
    atomic_json(topic / "meta.json", {"title": "early", "first_seen_at": old_at, "last_seen_at": old_at})
    atomic_json(topic / "ai/state.json", {"capture_hour": old_at, "path": "ai/2026/12/03/100000-old.md"})
    atomic_json(topic / "posts/objects/123.json", {"mid": "123", "body": "local"})
    remote = {
        f"{PREFIX}/meta.json": json_bytes({"title": "later", "first_seen_at": new_at, "last_seen_at": new_at}),
        f"{PREFIX}/ai/state.json": json_bytes({"capture_hour": new_at, "path": "ai/2026/12/03/110000-new.md"}),
        f"{PREFIX}/posts/objects/123.json": json_bytes({"mid": "123", "body": "remote"}),
        f"{PREFIX}/trends/2026/12-03.jsonl": b'{"capture_hour":"2026-12-03T11+0800","reads":22}\n',
    }
    files = merge_archive(data, HOUR, remote.get)
    assert json.loads(files[f"{PREFIX}/meta.json"]) == {"title": "later", "first_seen_at": old_at, "last_seen_at": new_at}
    assert f"{PREFIX}/ai/state.json" not in files
    assert f"{PREFIX}/posts/objects/123.json" not in files
    trends = [json.loads(row) for row in files[f"{PREFIX}/trends/2026/12-03.jsonl"].splitlines()]
    assert [row["reads"] for row in trends] == [3, 22]


def test_ordinary_upload_survives_a_reference_supplement_failure(tmp_path, monkeypatch):
    state = tmp_path / "state"
    archive_root = tmp_path / "archive"
    manifest = archive_root / "batches/2026-12-03-10/batch.json"
    atomic_json(manifest, {"id": "recorded-batch", "hour": HOUR, "status": "pending", "collection": "posts"})
    pushes = []
    attempts = []
    git = SimpleNamespace(
        repository=windows_publish.REPOSITORY, pages_enabled=False,
        fetch=lambda: "base",
        has_blob=lambda _base, path: "/post-runs/" not in path,
        cloud_busy=lambda: False,
        build=lambda *_: "ordinary-commit",
        push=pushes.append,
    )
    monkeypatch.setattr(windows_publish, "archive_roots", lambda _: (archive_root,))
    monkeypatch.setattr(ArchiveGit, "from_state", lambda *_: git)
    monkeypatch.setattr(windows_reference, "prepare_references", lambda *_: pytest.fail("ordinary upload waited for references"))

    def supplement(_git, _state, path, batch):
        attempts.append(path)
        assert json.loads(path.read_text(encoding="utf-8"))["commit"] == "ordinary-commit"
        if len(attempts) == 1:
            raise RuntimeError("provider unavailable")
        windows_publish.save_batch(state, path, batch, "reference_merge_finished", reference_status="complete")

    monkeypatch.setattr(windows_reference, "repair_references", supplement)
    assert windows_publish.upload_batches(state, tmp_path, pages_only=False) == 1
    first = json.loads(manifest.read_text(encoding="utf-8"))
    assert first["status"] == "uploaded"
    assert "reference_status" not in first
    assert windows_publish.upload_batches(state, tmp_path, pages_only=False) == 0
    assert attempts == [manifest, manifest]
    assert pushes == ["ordinary-commit"]
    assert json.loads(manifest.read_text(encoding="utf-8"))["reference_status"] == "complete"


def test_upload_queue_prioritizes_current_capture_over_backlog(tmp_path, monkeypatch):
    archive = tmp_path / "archive"
    records = (
        ("batches", "2026-12-03-09", "older"),
        ("batches", "2026-12-03-10", "posts"),
        ("enrichment-batches", "2026-12-03-10", "enrichment"),
    )
    for directory, timestamp, name in records:
        atomic_json(archive / directory / timestamp / "batch.json", {
            "id": name, "hour": timestamp.replace("-", "/"), "status": "pending",
        })
    seen = []

    def publish(_git, _state, _path, batch):
        seen.append(batch["id"])
        if batch["id"] == "older":
            raise windows_publish.RemoteError("git_fetch_failed")

    monkeypatch.setattr(windows_publish, "archive_roots", lambda _: (archive,))
    monkeypatch.setattr(ArchiveGit, "from_state", lambda *_: SimpleNamespace(pages_enabled=False))
    monkeypatch.setattr(windows_publish, "publish_batch", publish)
    assert windows_publish.upload_batches(tmp_path / "state", tmp_path, pages_only=False) == 1
    assert seen == ["enrichment", "posts", "older"]


def test_existing_hour_or_conflicting_snapshot_is_protected(tmp_path):
    data = archive(tmp_path)
    with pytest.raises(ArchiveCollision, match="existing_hour_record"):
        merge_archive(data, HOUR, {f"data/runs/{HOUR}.json": b"{}"}.get)
    relative = f"topics/sample/post-index/{HOUR}.json"
    atomic_json(data / relative, {"pages": [["local"]]})
    with pytest.raises(ArchiveCollision, match="existing_archive_file"):
        merge_archive(data, HOUR, {f"data/{relative}": b'{"pages":[["remote"]]}\n'}.get)


def test_identical_ai_answer_reuses_existing_markdown_and_keeps_hourly_reference(tmp_path):
    data = archive(tmp_path)
    topic = data / "topics/sample"
    old_path = "ai/2026/12/03/090000-aaaa.md"
    local_path = "ai/2026/12/03/100000-bbbb.md"
    reference = f"reference-index/{HOUR}/100000-abcd.json"
    body = topic / local_path
    body.parent.mkdir(parents=True)
    body.write_text("same answer", encoding="utf-8")
    atomic_json(topic / "ai/state.json", {
        "capture_hour": "2026-12-03T10:00:00+08:00", "path": local_path, "revision_sha256": "same",
    })
    atomic_json(topic / reference, {"answer_path": local_path, "posts": []})
    remote = {
        f"{PREFIX}/ai/state.json": json_bytes({
            "capture_hour": "2026-12-03T09:00:00+08:00", "path": old_path, "revision_sha256": "same",
        }),
        f"{PREFIX}/{old_path}": b"same answer",
    }
    files = merge_archive(data, HOUR, remote.get)
    assert f"{PREFIX}/{local_path}" not in files
    assert json.loads(files[f"{PREFIX}/{reference}"])["answer_path"] == old_path


def test_ai_paths_use_capture_date_when_collection_crosses_midnight(tmp_path):
    started = datetime.fromisoformat("2026-12-03T23:00:00+08:00")
    observed = datetime.fromisoformat("2026-12-04T00:02:30+08:00")
    answer = normalize_ai_answer({
        "query": "#sample#", "msg": "sample answer", "version": "1",
        "reliable_tips": {"normal_mids": ["123"]},
    })
    output = save_ai_answer(tmp_path, "sample", observed, answer, "https://s.weibo.com/", capture_hour=started)
    assert output is not None
    topic = tmp_path / "topics/sample"
    assert output.relative_to(topic).as_posix().startswith("ai/2026/12/03/")
    [reference] = (topic / "reference-index/2026/12/03/23").glob("*.json")
    assert json.loads(reference.read_bytes())["answer_path"] == output.relative_to(topic).as_posix()


def test_recovery_finalizes_complete_capture_and_leaves_incomplete_capture(tmp_path):
    completed = tmp_path / "in-progress" / "completed"
    data = archive(completed)
    record = data / "runs" / (HOUR + ".json")
    atomic_json(record, {
        "captured_at": "2026-12-03T10:00:00+08:00",
        "finished_at": "2026-12-03T11:04:00+08:00",
        "status": "ok",
        "summary": {},
        "hotlist_count": 51,
        "selected_count": 51,
    })
    atomic_json(completed / "batch.json", {
        "id": "completed", "hour": HOUR, "status": "collecting", "trigger": "scheduled",
    })
    incomplete = tmp_path / "in-progress/incomplete"
    atomic_json(incomplete / "batch.json", {
        "id": "incomplete", "hour": "2026/12/03/09", "status": "collecting", "trigger": "scheduled",
    })

    recover_batches(tmp_path)

    ready = tmp_path / "batches/2026-12-03-10"
    stored = json.loads((ready / "batch.json").read_bytes())
    assert stored["status"] == "pending"
    assert stored["finished_at"] == "2026-12-03T11:04:00+08:00"
    assert json.loads((ready / "data/runs" / (HOUR + ".json")).read_bytes())["collector"]["batch_id"] == "completed"
    assert (incomplete / "batch.json").exists()


def test_split_merge_keeps_original_posts_and_observations(tmp_path):
    data = tmp_path / "data"
    topic = data / "topics/sample"
    index = f"post-index/{HOUR}.json"
    captured = {"topic_id": "sample", "captured_at": "2026-12-03T10:00:00+08:00"}
    old = {
        **captured, "pages": [["1", "2"]],
        "engagement": {"1": {"reposts_count": 0, "views_count": None}},
    }
    new = {
        **captured, "pages": [["1", "3"], ["4", "2"]],
        "engagement": {"1": {"reposts_count": 13, "views_count": 50, "source": "mobile_mblog"}},
    }
    assert merge_post_index(old, new)["pages"] == [["1", "2"], ["3"], ["4"]]
    atomic_json(topic / index, new)
    atomic_json(topic / "posts/objects/3.json", {"mid": "3"})
    atomic_json(data / "post-runs" / (HOUR + ".json"), captured)
    files = merge_archive(data, HOUR, {f"{PREFIX}/{index}": json_bytes(old)}.get, posts_only=True)
    stored = json.loads(files[f"{PREFIX}/{index}"])
    assert stored["engagement"]["1"]["reposts_count"] == 0
    assert stored["engagement"]["1"]["views_count"] == 50
    assert stored["engagement"]["1"]["field_observations"]["views_count"]["source"] == "mobile_mblog"
    assert f"{PREFIX}/posts/objects/3.json" in files
    assert f"data/post-runs/{HOUR}.json" in files
    assert not any(path.startswith(("data/hotlists/", "data/runs/")) for path in files)


def test_benchmark_still_finishes_first_page_for_every_topic(tmp_path, monkeypatch):
    from weibo_hot_hub import post_hourly

    clock = [0]
    seen = []
    topics = [
        HotTopic(1, "one", "#one#", "https://s.weibo.com/", 1, None),
        HotTopic(2, "two", "#two#", "https://s.weibo.com/", 1, None),
    ]
    for name in ("hotlist_client", "topic_client", "mobile_client"):
        monkeypatch.setattr(post_hourly, name, lambda *_: nullcontext(None))
    monkeypatch.setattr(post_hourly.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(post_hourly, "fetch_hotlist", lambda _http: topics)
    monkeypatch.setattr(post_hourly, "check_mobile_login", lambda _http: True)
    monkeypatch.setattr(post_hourly, "fetch_topic_identity", lambda _http, q: (q.strip("#"), q))
    monkeypatch.setattr(post_hourly, "_sleep_with_jitter", lambda *_: None)

    def page(_http, query, **kwargs):
        seen.append((query, kwargs["start_page"]))
        clock[0] += 901
        return [[Post(str(len(seen)), None, None, None, "sample", None)]]

    monkeypatch.setattr(post_hourly, "collect_mobile_search_pages", page)
    report = run_posts_hourly(
        tmp_path / "data", started_at=datetime.fromisoformat("2026-12-03T10:00:00+08:00"),
        pc_cookie="", mobile_cookie="", error_message=str, max_pages=None,
    )
    assert seen == [("#one#", 1), ("#two#", 1)]
    assert report["summary"]["topics_with_posts"] == 2
    assert report["at_30_minutes"]["topics_with_posts"] == 1
    assert report["at_30_minutes"]["complete_rounds"] == 0


def test_search_term_without_platform_topic_id_still_saves_posts_and_ai(tmp_path, monkeypatch):
    from weibo_hot_hub import hourly, post_hourly

    topic = HotTopic(1, "临时热搜", "临时热搜", "https://s.weibo.com/", 1, None)

    def no_platform_id(*_):
        raise TopicIdentityMissing("Topic detail is missing a stable id")

    for module in (hourly, post_hourly):
        for name in ("hotlist_client", "topic_client"):
            monkeypatch.setattr(module, name, lambda *_: nullcontext(None))
        monkeypatch.setattr(module, "fetch_hotlist", lambda _: [topic])
        monkeypatch.setattr(module, "fetch_topic_identity", no_platform_id)
    for name in ("client", "ai_client"):
        monkeypatch.setattr(hourly, name, lambda *_: nullcontext(None))
    monkeypatch.setattr(hourly, "fetch_topic_bundle", no_platform_id)
    monkeypatch.setattr(hourly, "fetch_ai_answer", lambda *_: normalize_ai_answer({"msg": "智搜答复"}))
    monkeypatch.setattr(post_hourly, "mobile_client", lambda *_: nullcontext(None))
    monkeypatch.setattr(post_hourly, "check_mobile_login", lambda _: True)
    monkeypatch.setattr(
        post_hourly, "collect_mobile_search_pages", lambda *_, **__: [[Post("1", None, None, None, "原帖", None)]],
    )
    started = datetime.fromisoformat("2026-12-03T10:00:00+08:00")

    ai = hourly.run_hourly(tmp_path / "ai", started_at=started, pc_cookie="session", enrichment_only=True)
    posts = run_posts_hourly(
        tmp_path / "posts", started_at=started, pc_cookie="session", mobile_cookie="mobile",
        error_message=str, max_pages=1,
    )

    [topic_record] = ai["topics"]
    [post_record] = posts["topics"]
    key = topic_record["topic_id"]
    assert topic_record["metrics"] == "failed"
    assert topic_record["ai"] == "saved"
    assert post_record["topic_id"] == key
    assert posts["summary"]["topics_with_posts"] == 1
    assert list((tmp_path / "ai/topics" / key / "ai").rglob("*.md"))
    published = merge_archive(tmp_path / "posts", HOUR, lambda _: None, posts_only=True)
    assert json.loads(published[f"data/topics/{key}/meta.json"])["platform_topic_id"] is None


def test_pc_search_is_used_for_a_mobile_first_page_with_no_posts(monkeypatch):
    from weibo_hot_hub import post_hourly

    hot = HotTopic(1, "临时热搜", "临时热搜", "https://s.weibo.com/", 1, None)
    topic = post_hourly.TopicPosts(hot, "platform-topic")
    requested = []

    def no_mobile_posts(*_, **__):
        requested.append("mobile")
        return [[]]

    def pc_page(_http, query, page):
        requested.append((query, page))
        return [Post(str(page), None, None, None, "原帖", None)]

    monkeypatch.setattr(post_hourly, "collect_mobile_search_pages", no_mobile_posts)
    monkeypatch.setattr(post_hourly, "fetch_pc_search_page", pc_page)
    assert post_hourly.collect_regular_page(topic, 1, None, None)[0].mid == "1"
    assert post_hourly.collect_regular_page(topic, 2, None, None)[0].mid == "2"
    assert requested == ["mobile", (hot.query, 1), (hot.query, 2)]


@pytest.mark.parametrize(
    ("archived", "running", "outcome"),
    [(True, False, "already_archived"), (False, True, "already_running"), (False, False, "requested")],
)
def test_cloud_dispatch_runs_only_when_needed(tmp_path, monkeypatch, archived, running, outcome):
    git = ArchiveGit(tmp_path)
    dispatched = []
    monkeypatch.setattr(git, "fetch", lambda **_kwargs: "base")
    monkeypatch.setattr(git, "hour_exists", lambda _sha, _hour: archived)
    monkeypatch.setattr(git, "cloud_busy", lambda: running)
    monkeypatch.setattr(git, "execute", lambda argv, *_args, **_kwargs: dispatched.append(argv))
    assert git.dispatch_cloud_if_missing(HOUR) == outcome
    assert bool(dispatched) == (outcome == "requested")


@pytest.mark.parametrize("initial_failure", [b"connection reset by peer", b"HTTP 429"])
def test_github_transport_uses_local_proxy_for_connection_failure(tmp_path, monkeypatch, initial_failure):
    attempts = []
    git = ArchiveGit(tmp_path)

    def run(argv, *, env, **_kwargs):
        attempts.append(env.get("HTTPS_PROXY"))
        if len(attempts) == 1:
            return subprocess.CompletedProcess(argv, 1, b"", initial_failure)
        return subprocess.CompletedProcess(argv, 0, b"ok", b"")

    monkeypatch.setenv("WEIBO_CONNECTIVITY_PROXY", "http://127.0.0.1:17897")
    monkeypatch.delenv("WEIBO_NETWORK_STATE", raising=False)
    monkeypatch.setattr(windows_publish.subprocess, "run", run)
    if initial_failure == b"HTTP 429":
        with pytest.raises(windows_publish.RemoteError, match="git_fetch_failed"):
            git.execute(["git", "fetch"], "git_fetch")
        assert len(attempts) == 1
    else:
        assert git.execute(["git", "fetch"], "git_fetch").stdout == b"ok"
        assert attempts[1] == "http://127.0.0.1:17897"


def test_reference_fallback_preserves_zero_and_records_real_observation_source():
    doc = {
        "posts": [{"mid": "1", "account": None, "engagement": {
            "reposts_count": 0, "comments_count": None, "attitudes_count": None, "views_count": None,
        }}],
        "resolved_count": 0,
    }
    sources = {"1": [
        {"account": {"badge": "蓝V"}, "engagement": {
            "reposts_count": 4, "comments_count": 1, "source": "pc_search_card",
            "observed_at": "2026-12-03T04:20:00+00:00",
        }},
        {"engagement": {"attitudes_count": 0, "source": "mobile_mblog"}},
    ]}
    [post] = supplement_snapshot(doc, sources)["posts"]
    assert post["account"]["badge"] == "蓝V"
    assert post["engagement"]["reposts_count"] == 0
    assert post["engagement"]["comments_count"] == 1
    assert post["engagement"]["attitudes_count"] == 0
    assert post["engagement"]["views_count"] is None
    assert post["engagement"]["field_observations"]["comments_count"]["source"] == "pc_search_card"
