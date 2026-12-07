"""Đo độ trễ từ lúc bản ghi vào Kafka tới lúc API (nguồn của dashboard) trả ra bản ghi đó.

    python -m crawlers.measure_latency --samples 20 --output docs/evidence/latency-compose.json

Mỗi mẫu là một bình luận giả (record_id bắt đầu bằng replay:) thuộc một trang riêng, nên đo được cả hai đường:
search là Kafka → Elasticsearch → /search, timeline là Kafka → cửa sổ 5 phút → MongoDB → /timeline.
"""

import argparse
import json
import statistics
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen
from uuid import uuid4

from common.envelope import kafka_key, make_envelope
from crawlers.replay import send


def api(url: str, path: str, **params) -> dict:
    with urlopen(f"{url.rstrip('/')}{path}?{urlencode(params)}", timeout=15) as response:
        return json.load(response)


def summary(values: list[float | None]) -> dict:
    found = sorted(value for value in values if value is not None)
    if not found:
        return {"samples": len(values), "missing": len(values)}
    return {
        "samples": len(values),
        "missing": len(values) - len(found),
        "min": found[0],
        "p50": round(statistics.median(found), 2),
        "p95": found[min(len(found) - 1, round(0.95 * (len(found) - 1)))],
        "max": found[-1],
    }


def measure(args, token: str) -> dict[str, float | None]:
    """Gửi một bản ghi rồi hỏi API liên tục tới khi cả hai đường đều thấy nó."""
    site = f"latency-{token}"
    now = datetime.now(UTC)
    payload = {"site": site, "comment_id": token, "article_id": "replay", "content": f"đo độ trễ {token}"}
    envelope = make_envelope("news_comment", f"replay:latency:{token}", now, payload, now)
    checks = {
        "search": lambda: api(args.api_url, "/search", q=token)["total"],
        "timeline": lambda: api(args.api_url, "/timeline", site=site)["points"],
    }
    times: dict[str, float | None] = dict.fromkeys(checks)
    started = time.monotonic()
    send([(kafka_key(envelope), json.dumps(envelope, ensure_ascii=False))], args.bootstrap)
    while None in times.values() and time.monotonic() - started < args.timeout:
        for name, check in checks.items():
            if times[name] is None and check():
                times[name] = round(time.monotonic() - started, 2)
        time.sleep(0.5)
    return times


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--bootstrap", default="localhost:9094")
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--samples", type=int, default=20)
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    results = []
    for index in range(args.samples):
        times = measure(args, f"vplat{uuid4().hex[:10]}")
        results.append(times)
        print(f"{index + 1}/{args.samples}: {times}", flush=True)
        # Lệch pha với trigger 30 giây, để mẫu không rơi mãi vào cùng một thời điểm của micro-batch.
        time.sleep((index * 7) % 30)
    result = {
        "measured_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "unit": "seconds",
        **{name: summary([times[name] for times in results]) for name in ("search", "timeline")},
    }
    print(json.dumps(result, indent=2))
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
