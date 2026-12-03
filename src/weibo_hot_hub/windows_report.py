from __future__ import annotations

import argparse
import os
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

from .windows_collector import BEIJING, archive_roots, hour_directory, now, read_json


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
        key = hour.strftime("%Y/%m/%d/%H")
        candidates = (root / "batches" / hour_directory(key) / "batch.json" for root in reversed(roots))
        path = next((candidate for candidate in candidates if candidate.is_file()), None)
        if path is None:
            status = "待触发" if current < hour else "本小时尚未落盘" if current < hour + timedelta(hours=1) else "未采到"
            rows.append(f"| {label} | — | — | — | — | {status} |")
            continue
        batch = read_json(path)
        if batch.get("page_limit") != 8 or batch.get("benchmark"):
            rows.append(f"| {label} | — | — | — | — | 使用了其他翻页参数 |")
            continue
        summary = batch["summary"]
        covered = summary["topics_with_posts"]
        selected = batch["selected_count"]
        elapsed = datetime.fromisoformat(batch["finished_at"]) - datetime.fromisoformat(batch["started_at"])
        minutes, seconds = divmod(round(elapsed.total_seconds()), 60)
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


def refresh(state: Path) -> None:
    setting = state / "first-day-report.json"
    if not setting.is_file():
        return
    config = read_json(setting)
    start = datetime.strptime(config["start"], "%Y/%m/%d/%H").replace(tzinfo=BEIJING)
    output = Path(config["output"])
    contents = render(state, start, current=now())
    with NamedTemporaryFile(dir=output.parent, delete=False) as handle:
        temporary = Path(handle.name)
        handle.write(contents.encode("utf-8"))
    try:
        os.replace(temporary, output)
    finally:
        temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    refresh(parser.parse_args().state)
