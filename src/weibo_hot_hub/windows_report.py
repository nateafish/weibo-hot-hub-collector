from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta
from pathlib import Path
from statistics import median
from tempfile import NamedTemporaryFile

from .weibo import ENGAGEMENT_FIELDS
from .windows_collector import BEIJING, archive_roots, hour_directory, now, read_json


def batch_at(roots: tuple[Path, ...], hour: datetime, directory_name: str = "batches") -> dict | None:
    directory = hour_directory(hour.strftime("%Y/%m/%d/%H"))
    for root in reversed(roots):
        path = root / directory_name / directory / "batch.json"
        if path.is_file():
            return read_json(path)
    return None


def elapsed_minutes(batch: dict) -> tuple[int, int]:
    elapsed = datetime.fromisoformat(batch["finished_at"]) - datetime.fromisoformat(batch["started_at"])
    return divmod(round(elapsed.total_seconds()), 60)


def render(state: Path, start: datetime, *, current: datetime) -> str:
    rows = [
        "# Windows 8 页首日观察",
        "",
        f"北京时间 {start:%Y-%m-%d %H:%M} 至 {start + timedelta(days=1):%Y-%m-%d %H:%M}，共 24 个小时。",
        "话题覆盖按有微博落盘的话题数占本轮话题数计算。页数为有内容写入的页数。",
        "",
        f"更新于 {current:%Y-%m-%d %H:%M:%S}。",
        "",
        "| 采集小时 | 话题覆盖 | 条数 | 有效页 | 用时 | 归档状态 |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    counts = []
    roots = archive_roots(state)
    for offset in range(24):
        hour = start + timedelta(hours=offset)
        label = hour.strftime("%m-%d %H:00")
        batch = batch_at(roots, hour)
        if batch is None:
            status = "待触发" if current < hour else "本小时尚未落盘" if current < hour + timedelta(hours=1) else "未采到"
            rows.append(f"| {label} | — | — | — | — | {status} |")
            continue
        if batch.get("page_limit") != 8 or batch.get("benchmark"):
            rows.append(f"| {label} | — | — | — | — | 使用了其他翻页参数 |")
            continue
        summary = batch["summary"]
        covered = summary["topics_with_posts"]
        selected = batch["selected_count"]
        minutes, seconds = elapsed_minutes(batch)
        status = {
            "uploaded": "已上传",
            "duplicate": "远端已有，保留本地",
            "pending": "已落盘，待合并上传",
        }.get(batch["status"], "已落盘")
        if batch.get("last_error") == "waiting_for_cloud_archive":
            status = "已落盘，等待同小时云端结果"
        rows.append(f"| {label} | {covered}/{selected} | {summary['posts']} | {summary['pages']} | {minutes} 分 {seconds:02d} 秒 | {status} |")
        counts.append((summary["posts"], summary["pages"], covered, selected))
    if counts:
        posts, pages, covered, total = map(sum, zip(*counts))
        rows.extend([
            "",
            f"目前有 {len(counts)}/24 轮 8 页批次，累计 {posts} 条微博、{pages} 个有效页，话题覆盖 {covered}/{total}。",
            "每轮的微博数独立统计，同一微博可能在多个小时或话题中出现。",
        ])
    return "\n".join([*rows, ""])


def render_month(state: Path, start: datetime, end: datetime, *, current: datetime) -> str:
    rows = [
        "# 微博采集首月运行统计",
        "",
        f"北京时间 {start:%Y-%m-%d %H:%M} 至 {end:%Y-%m-%d %H:%M}。更新于 {current:%Y-%m-%d %H:%M:%S}。",
        "汇总 Windows 原始批次。覆盖为写到微博的话题数与选中话题数。应到小时在该小时结束后计入。",
        "",
        "| 日期 | 落盘 / 已到小时 | 话题覆盖 | 微博条数 | 有效页 | 用时中位数 | 合并上传 | 本机待传 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    roots = archive_roots(state)
    cursor = start
    while cursor < end:
        day = cursor.date()
        hours = []
        while cursor < end and cursor.date() == day:
            hours.append(cursor)
            cursor += timedelta(hours=1)
        if hours[0] > current:
            break
        due = [hour for hour in hours if hour + timedelta(hours=1) <= current]
        parts = [batch_at(roots, hour) for hour in due]
        batches = [batch for batch in parts if batch and batch.get("collection") == "posts"]
        covered = sum(batch["summary"]["topics_with_posts"] for batch in batches)
        topics = sum(batch["selected_count"] for batch in batches)
        posts = sum(batch["summary"]["posts"] for batch in batches)
        pages = sum(batch["summary"]["pages"] for batch in batches)
        durations = [minutes * 60 + seconds for minutes, seconds in map(elapsed_minutes, batches)]
        mins, secs = divmod(round(median(durations)), 60) if durations else (0, 0)
        duration = f"{mins} 分 {secs:02d} 秒" if durations else "—"
        uploaded = sum(batch["status"] in {"uploaded", "duplicate"} for batch in batches)
        pending = sum(batch["status"] == "pending" for batch in batches)
        rows.append(f"| {day:%m-%d} | {len(batches)}/{len(due)} | {covered}/{topics} | {posts} | {pages} | {duration} | {uploaded} | {pending} |")
    return "\n".join([*rows, ""])


def render_acceptance(state: Path, start: datetime, *, current: datetime) -> str:
    def clock_time(value: str | None) -> str:
        if not value:
            return "—"
        local = datetime.fromisoformat(value).astimezone(BEIJING)
        return local.strftime("%m-%d %H:%M:%S" if local.date() != start.date() else "%H:%M:%S")

    def capture_interval(record: dict, prefix: str = "") -> str:
        started = record.get(f"{prefix}started_at")
        if not started:
            return "—"
        return f"{clock_time(started)} 至 {clock_time(record.get(f'{prefix}finished_at'))}"

    def field_counts(source: dict) -> str:
        return "／".join(str(source[name]["value"]) for name in ENGAGEMENT_FIELDS)

    lines = [
        "# 12 月 4 日逐时验收", "",
        f"北京时间 {start:%Y-%m-%d %H:%M} 起的 24 轮。更新于 {current:%Y-%m-%d %H:%M:%S}。", "",
        "| 归档小时 | 触发（普通／智搜） | 普通微博实采 | 智搜实采及来源 | 核对与补查时间 | 普通／引用条数 | 合并与公开归档 | 本机网站 |",
        "| --- | --- | --- | --- | --- | ---: | --- | --- |",
    ]
    roots = archive_roots(state)
    passed = 0
    archived = 0
    coverage = []
    for offset in range(24):
        hour = start + timedelta(hours=offset)
        label = f"{hour:%H}:00"
        receipt = state / "hourly-audits" / f"{hour:%Y-%m-%d-%H}.json"
        if not receipt.is_file():
            if current < hour:
                lines.append(f"| {label} | — | — | — | — | — | 待触发 | — |")
                continue
            window = batch_at(roots, hour) or {}
            ai = batch_at(roots, hour, "enrichment-batches") or {}
            if window.get("status") == "pending" or ai.get("status") == "pending":
                note = "已落盘，有批次待传"
            elif window or ai:
                note = "有本机批次，待核对"
            elif current < hour + timedelta(hours=1):
                note = "本小时待落盘"
            else:
                note = "未找到本机已完成批次"
            invoked = f"{clock_time(window.get('invoked_at'))}／{clock_time(ai.get('invoked_at'))}"
            posts = window.get("summary", {}).get("posts", "—")
            lines.append(
                f"| {label} | {invoked} | {capture_interval(window)} | {capture_interval(ai)} | "
                f"— | {posts}／— | {note} | — |"
            )
            continue
        data = read_json(receipt)
        archived += 1
        passed += bool(data.get("local_site"))
        invoked = f"{clock_time(data.get('window_invoked_at'))}／{clock_time(data.get('enrichment_invoked_at'))}"
        ordinary = capture_interval(data, "window_")
        source = "Windows" if data["enrichment_source"] == "local_enrichment" else "GitHub Actions"
        enrichment = f"{capture_interval(data, 'enrichment_')}（{source}）"
        supplement = "、".join(
            f"{clock_time(lookup['started_at'])} 至 {clock_time(lookup['finished_at'])}"
            for lookup in data["supplement_lookups"]
        ) or "—"
        sha = data["commit"]
        url = f"https://github.com/nateafish/weibo-hot-hub-collector/commit/{sha}"
        archive_links = f"[公开归档]({url})"
        if data.get("merged_commit") and data.get("merged_repository"):
            canonical = f"https://github.com/{data['merged_repository']}/commit/{data['merged_commit']}"
            archive_links = f"[合并]({canonical}) · {archive_links}"
        lines.append(
            f"| {label} | {invoked} | {ordinary} | {enrichment} | {supplement} | "
            f"{data['ordinary_posts']}／{data['reference_posts']} | {archive_links} | "
            f"{'通过' if data.get('local_site') else '待核对'} |"
        )
        summary = data.get("enrichment_summary", {})
        ai_results = "／".join(str(summary.get(f"ai_{key}", "—")) for key in ("saved", "unchanged", "refused"))
        coverage.append(
            f"| {label} | {summary.get('metrics_saved', '—')}/{data.get('enrichment_selected', '—')} | "
            f"{ai_results} | {data['references_with_account']}/{data['reference_posts']} | "
            f"{data.get('references_with_link', '—')}／{data.get('references_with_excerpt', '—')} | "
            f"{field_counts(data['post_engagement'])} | {field_counts(data['reference_engagement'])} |"
        )
    lines.extend(["", f"公开归档已核对 {archived}/24 轮，公开归档和本机网站均已核对 {passed}/24 轮。"
                  "缺失互动量按 `null` 留存。", ""])
    if coverage:
        lines.extend([
            "## 智搜覆盖与互动量", "",
            "互动量列按转发、评论、点赞、阅读排序，各数字为平台返回该字段的记录数。明确的 0 计入有值。",
            "认证资料包含平台明确提供的未认证状态。信源追溯的正文摘录每条最多 240 字。", "",
            "| 归档小时 | 已获取话题指标 | 智搜新答／原答不变／拒答 | 引用含认证资料 | 引用有原帖链接／正文摘录 | 普通互动量有值 | 引用互动量有值 |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
            *coverage, "",
        ])
    return "\n".join(lines)


def write_report(output: Path, contents: str) -> None:
    with NamedTemporaryFile(dir=output.parent, delete=False) as handle:
        temporary = Path(handle.name)
        handle.write(contents.encode("utf-8"))
    try:
        os.replace(temporary, output)
    finally:
        temporary.unlink(missing_ok=True)


def refresh(state: Path) -> None:
    setting = state / "first-day-report.json"
    if not setting.is_file():
        return
    config = read_json(setting)
    current = now()
    start = datetime.strptime(config["start"], "%Y/%m/%d/%H").replace(tzinfo=BEIJING)
    write_report(Path(config["output"]), render(state, start, current=current))
    if "month_output" in config:
        end = datetime.strptime(config["month_end"], "%Y/%m/%d/%H").replace(tzinfo=BEIJING)
        write_report(Path(config["month_output"]), render_month(state, start, end, current=current))
    if "acceptance_output" in config:
        begin = datetime.strptime(config["acceptance_start"], "%Y/%m/%d/%H").replace(tzinfo=BEIJING)
        write_report(Path(config["acceptance_output"]), render_acceptance(state, begin, current=current))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    refresh(parser.parse_args().state)
