"""Đối chiếu batch view với real-time view của cùng một ngày (M5.3).

batch-publish xóa các ô rt_window trước mốc T, nên phải chụp số real-time trước khi batch của ngày đó chạy:

    # trước 01:00 (giờ chạy batch), trong pod API:
    python3 -m api.reconcile snapshot --date 2026-12-16 > rt-2026-12-16.json
    # sau khi batch publish xong:
    python3 -m api.reconcile compare --date 2026-12-16 < rt-2026-12-16.json

Dùng cùng biến môi trường kết nối MongoDB như API. Khác biệt có chủ đích: batch đếm cả bản ghi đến muộn và
chấm bài báo trên toàn văn, speed layer chỉ chấm tóm tắt (contracts/batch-serving.md mục 2).
"""

import argparse
import json
import sys
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta

from api.views import COUNTS, vn_midnight

FIELDS = ("total", "positive", "neutral", "negative")


def snapshot(db, day: date) -> dict:
    start, end = vn_midnight(day), vn_midnight(day + timedelta(days=1))
    cells = defaultdict(lambda: dict.fromkeys(COUNTS, 0))
    windows = db.rt_window.find({"window_start": {"$gte": start.astimezone(UTC), "$lt": end.astimezone(UTC)}})
    covered = 0
    for window in windows:
        covered += 1
        cell = cells[f"{window['source']}|{window['site']}"]
        for name in COUNTS:
            cell[name] += window[name]
    return {
        "date": day.isoformat(),
        "taken_at": datetime.now(UTC).isoformat(),
        "windows": covered,
        "cells": dict(cells),
    }


def compare(db, day: date, realtime: dict) -> dict:
    if realtime["date"] != day.isoformat():
        raise ValueError(f"snapshot là của ngày {realtime['date']}, không phải {day}")
    batch = {f"{row['source']}|{row['site']}": row for row in db.batch_daily.find({"date": day.isoformat()})}
    rows = []
    for key in sorted(set(batch) | set(realtime["cells"])):
        speed = realtime["cells"].get(key, dict.fromkeys(COUNTS, 0))
        final = batch.get(key, dict.fromkeys(COUNTS, 0))
        row = {"source|site": key}
        for name in FIELDS:
            row[f"rt_{name}"], row[f"batch_{name}"] = speed[name], final[name]
        row["missing_in_rt"] = final["total"] - speed["total"]
        row["rt_avg_score"] = speed["score_sum"] / speed["total"] if speed["total"] else None
        row["batch_avg_score"] = final["score_sum"] / final["total"] if final["total"] else None
        rows.append(row)
    rt_total = sum(row["rt_total"] for row in rows)
    batch_total = sum(row["batch_total"] for row in rows)
    return {
        "date": day.isoformat(),
        "rows": rows,
        "rt_total": rt_total,
        "batch_total": batch_total,
        # Tỷ lệ tài liệu batch có mà real-time chưa đếm (đến muộn hoặc lúc speed layer dừng).
        "late_or_missed_ratio": (batch_total - rt_total) / batch_total if batch_total else None,
    }


def main(argv=None):
    from api.main import get_db

    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("command", choices=("snapshot", "compare"))
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="ngày theo giờ Việt Nam")
    args = parser.parse_args(argv)
    db = get_db()
    if args.command == "snapshot":
        result = snapshot(db, args.date)
    else:
        result = compare(db, args.date, json.load(sys.stdin))
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))


if __name__ == "__main__":
    main()
