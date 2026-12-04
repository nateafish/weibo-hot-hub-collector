from __future__ import annotations

import time
from dataclasses import dataclass, field
from datetime import datetime
from itertools import count
from pathlib import Path
from statistics import median
from typing import Callable

from .hotlist import HotTopic, fetch_hotlist, hotlist_client, save_hotlist
from .storage import atomic_json, save_post_pages, save_search_topic
from .topic import TopicIdentityMissing, fetch_topic_identity, topic_client
from .trend_watch import is_rate_limit_error
from .weibo import (
    LoginRequired,
    ParseError,
    Post,
    _sleep_with_jitter,
    check_mobile_login,
    client,
    collect_mobile_search_pages,
    fetch_pc_search_page,
    mobile_client,
    retry_transient,
)


@dataclass
class TopicPosts:
    topic: HotTopic
    topic_id: str
    pages: list[list[Post]] = field(default_factory=list)
    seen: set[str] = field(default_factory=set)
    stop: str | None = None
    first_observed_at: str | None = None
    last_observed_at: str | None = None
    elapsed_after_pages: list[float] = field(default_factory=list)
    page_retries: int = 0
    use_pc_search: bool = False

    def record_retry(self) -> None:
        self.page_retries += 1

    def save(self, data: Path, captured_at: datetime) -> dict:
        if self.pages:
            save_post_pages(data, self.topic_id, captured_at, self.pages)
        return {
            "rank": self.topic.rank,
            "title": self.topic.title,
            "query": self.topic.query,
            "topic_id": self.topic_id,
            "pages": len(self.pages),
            "page_retries": self.page_retries,
            "unique_posts": len(self.seen),
            "stop": self.stop,
            "first_observed_at": self.first_observed_at,
            "last_observed_at": self.last_observed_at,
            "pages_at_30_minutes": sum(at <= 30 * 60 for at in self.elapsed_after_pages),
            **({"search_source": "pc"} if self.use_pc_search else {}),
        }


def no_search_results(message: str) -> bool:
    return any(term in message for term in ("暂无", "没有内容", "找不到", "没有找到"))


def collect_regular_page(topic: TopicPosts, page: int, mobile, pc) -> list[Post]:
    query = topic.topic.query
    if not topic.use_pc_search:
        try:
            [posts] = retry_transient(
                lambda: collect_mobile_search_pages(
                    mobile, query, pages=1, start_page=page, attempts=1, verify_login=False, fetch_full_text=page == 1,
                ),
                on_retry=topic.record_retry,
            )
        except ParseError as exc:
            if page != 1 or not no_search_results(str(exc)):
                raise
            posts = []
        if posts or page > 1:
            return posts
    posts = retry_transient(lambda: fetch_pc_search_page(pc, query, page), on_retry=topic.record_retry)
    if posts:
        topic.use_pc_search = True
    return posts


def run_posts_hourly(
    data: Path,
    *,
    started_at: datetime,
    pc_cookie: str,
    mobile_cookie: str,
    error_message: Callable[[Exception], str],
    max_topics: int = 0,
    max_pages: int | None = 8,
) -> dict:
    captured_at = started_at.replace(minute=0, second=0, microsecond=0)
    start = time.monotonic()
    with hotlist_client(pc_cookie) as http:
        hotlist = retry_transient(lambda: fetch_hotlist(http))
    save_hotlist(data, captured_at, hotlist)
    selected = hotlist[:max_topics] if max_topics else hotlist
    work: list[TopicPosts] = []
    skipped = []
    reason = "page_limit"
    rounds_at_30 = 0
    with topic_client() as topics, mobile_client(mobile_cookie) as mobile, client(pc_cookie) as pc:
        if not retry_transient(lambda: check_mobile_login(mobile)):
            raise LoginRequired("mobile_api_config_reports_logged_out")
        identities = set()
        for topic in selected:
            try:
                topic_id, _ = retry_transient(lambda: fetch_topic_identity(topics, topic.query))
            except TopicIdentityMissing:
                topic_id = save_search_topic(data, topic.title, topic.query, captured_at)
            except Exception as exc:
                skipped.append({"query": topic.query, "error": error_message(exc)})
                if is_rate_limit_error(str(exc)):
                    reason = "upstream_rate_limit"
                    break
                continue
            if topic_id not in identities:
                work.append(TopicPosts(topic, topic_id))
                identities.add(topic_id)
        if reason != "upstream_rate_limit":
            page_numbers = range(1, max_pages + 1) if max_pages is not None else count(1)
            for page in page_numbers:
                if max_pages is None and page > 1 and time.monotonic() - start >= 30 * 60:
                    reason = "benchmark_round_finished"
                    break
                active = [topic for topic in work if topic.stop is None]
                if not active:
                    reason = "topics_exhausted_or_at_target"
                    break
                for topic in active:
                    _sleep_with_jitter(2.5, 0.35)
                    try:
                        posts = collect_regular_page(topic, page, mobile, pc)
                    except Exception as exc:
                        if is_rate_limit_error(str(exc)):
                            reason = "upstream_rate_limit"
                            break
                        message = str(exc)
                        topic.stop = (
                            "no_more_results"
                            if no_search_results(message)
                            else error_message(exc)
                        )
                        continue
                    new = []
                    for post in posts:
                        if post.mid.isascii() and post.mid.isdecimal() and post.mid not in topic.seen:
                            topic.seen.add(post.mid)
                            new.append(post)
                    if not new:
                        topic.stop = "no_new_results"
                        continue
                    topic.pages.append(new)
                    topic.elapsed_after_pages.append(time.monotonic() - start)
                    observed = datetime.now(started_at.tzinfo).isoformat(timespec="seconds")
                    topic.first_observed_at = topic.first_observed_at or observed
                    topic.last_observed_at = observed
                if reason == "upstream_rate_limit":
                    break
                if time.monotonic() - start <= 30 * 60:
                    rounds_at_30 = page
                atomic_json(data.parent / "progress.json", {
                    "elapsed_seconds": round(time.monotonic() - start, 1),
                    "round": page,
                    "topics_with_posts": sum(bool(topic.pages) for topic in work),
                    "pages": sum(len(topic.pages) for topic in work),
                    "posts": sum(len(topic.seen) for topic in work),
                })
    for topic in work:
        if topic.stop is None:
            topic.stop = reason
    records = [topic.save(data, captured_at) for topic in work]
    successful = sum(bool(record["pages"]) for record in records)
    by_topic_at_30 = [
        [(page, at) for page, at in zip(topic.pages, topic.elapsed_after_pages, strict=True) if at <= 30 * 60]
        for topic in work
    ]
    page_counts = [len(pages) for pages in by_topic_at_30] + [0] * (len(selected) - len(work))
    expected_stops = {"page_limit", "topics_exhausted_or_at_target", "benchmark_round_finished",
                      "no_more_results", "no_new_results"}
    complete = successful == len(selected) and all(record["stop"] in expected_stops for record in records)
    report = {
        "captured_at": captured_at.isoformat(),
        "started_at": started_at.isoformat(timespec="seconds"),
        "finished_at": datetime.now(started_at.tzinfo).isoformat(timespec="seconds"),
        "hotlist_count": len(hotlist),
        "selected_count": len(selected),
        "page_limit": max_pages,
        "benchmark": max_pages is None,
        "elapsed_seconds": round(time.monotonic() - start, 1),
        "stop": reason,
        "summary": {
            "topics_with_posts": successful,
            "pages": sum(record["pages"] for record in records),
            "posts": sum(record["unique_posts"] for record in records),
            "page_retries": sum(record["page_retries"] for record in records),
        },
        "at_30_minutes": {
            "topics_with_posts": sum(bool(pages) for pages in by_topic_at_30),
            "complete_rounds": rounds_at_30,
            "pages": sum(page_counts),
            "posts": sum(len(page) for pages in by_topic_at_30 for page, _ in pages),
            "pages_per_topic_min": min(page_counts),
            "pages_per_topic_median": median(page_counts),
            "pages_per_topic_max": max(page_counts),
        },
        "status": "ok" if complete else "degraded",
        "topics": records,
        "unresolved_topics": skipped,
    }
    atomic_json(data / "post-runs" / captured_at.strftime("%Y/%m/%d/%H.json"), report)
    return report
