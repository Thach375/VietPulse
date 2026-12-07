"""Phát lại 5 tình huống biên vào Kafka để trình bày và kiểm thử chịu lỗi (M5).

    python -m crawlers.replay build --output data/replay/edge_cases.parquet
    python -m crawlers.replay send --scenario all                       # in ra mã lượt chạy
    python -m crawlers.replay verify --run <mã> --es-url http://localhost:9200

Mọi record_id bắt đầu bằng replay:, nên batch-clean bỏ khỏi số liệu chuẩn. Trang (site) là "replay" để lọc
được trên dashboard. Mỗi lượt có mã riêng nên phát lại nhiều lần không bị bỏ trùng với lượt trước.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from common.envelope import kafka_key, make_envelope, to_utc_iso

TOPIC = "raw.news.comments"
SITE = "replay"
SCENARIOS = {
    "burst": "lượng tin tăng vọt",
    "duplicate": "bản ghi trùng",
    "late": "bản ghi đến muộn",
    "invalid": "bản ghi sai định dạng, phải vào DLQ",
    "hard_text": "văn bản khó: teencode, emoji, không dấu, HTML, rỗng, rất dài",
}
# Đến muộn 1-5 giờ còn trong watermark 6 giờ; 8-30 giờ thì ô real-time bỏ qua, batch tính lại sau.
LATE_HOURS = (1, 3, 5, 8, 30)
HARD_TEXTS = (
    "dv tệ vcl, k bao h quay lại 😡😡😡",
    "ko ngờ lun á, đỉnh quá trời quá đất 😍😍",
    "hay ghê, mưa một tí là ngập tới cổ, quy hoạch tài tình thật",
    "Khong the chap nhan duoc kieu lam viec nay",
    "<p>Tin <b>vui</b> &amp; đáng mừng</p><script>alert(1)</script>",
    "Service thì ok nhưng mà giá hơi bị chát nha mọi người",
    "Không phải là không tốt, nhưng cũng chẳng thể gọi là hay",
    "👍",
    "",
    "   ",
    "quááááá chánnnnnn",
    "Đoạn bình luận rất dài về tình hình giao thông. " * 200,
)
_NOW, _RUN = "{now}", "{run}"


@dataclass(frozen=True)
class Row:
    scenario: str
    suffix: str
    age_seconds: int  # event_time = lúc gửi - age_seconds
    copies: int
    content: str
    raw: str | None = None  # chuỗi gửi nguyên văn thay cho envelope; {run}, {now} được thay lúc gửi


def _invalid(suffix: str, **changes) -> Row:
    record = {
        "source": "news_comment",
        "record_id": f"replay:{_RUN}:invalid:{suffix}",
        "event_time": _NOW,
        "ingest_time": _NOW,
        "schema_version": 1,
        "payload": {"site": SITE, "content": "bản ghi sai"},
    } | changes
    record = {key: value for key, value in record.items() if value != "__missing__"}
    return Row("invalid", suffix, 0, 1, "", json.dumps(record, ensure_ascii=False))


def build_rows(burst: int = 2000) -> list[Row]:
    comments = ("Rất đồng tình với bài viết", "Quá thất vọng", "Chờ thông tin tiếp theo", "Tuyệt vời")
    rows = [Row("burst", str(n), 0, 1, f"{comments[n % len(comments)]} {n}") for n in range(burst)]
    rows += [Row("duplicate", str(n), 0, 5, f"Bình luận gửi lặp {n}") for n in range(20)]
    rows += [Row("late", f"{h}h-{n}", h * 3600, 1, f"Đến muộn {h} giờ") for h in LATE_HOURS for n in range(5)]
    rows += [Row("hard_text", str(n), 0, 1, text) for n, text in enumerate(HARD_TEXTS)]
    rows += [
        Row("invalid", "json", 0, 1, "", f'{{"record_id": "replay:{_RUN}:invalid:json", hỏng'),
        _invalid("missing-payload", payload="__missing__"),
        _invalid("payload-type", payload="không phải object"),
        _invalid("source", source="facebook"),
        _invalid("topic", source="voz_post"),
        _invalid("time-zone", event_time="2026-12-12T08:00:00+07:00"),
        _invalid("future", event_time="2099-01-01T00:00:00Z"),
        _invalid("version", schema_version="1"),
    ]
    return rows


def messages(rows: list[Row], run: str, now: datetime) -> list[tuple[str, str]]:
    """Cặp (key, value) gửi Kafka, đã nhân bản theo copies."""
    result = []
    for row in rows:
        record_id = f"replay:{run}:{row.scenario}:{row.suffix}"
        if row.raw is not None:
            value = row.raw.replace(_RUN, run).replace(_NOW, to_utc_iso(now))
            result.append((record_id, value))
            continue
        payload = {"site": SITE, "comment_id": row.suffix, "article_id": "replay", "content": row.content}
        event_time = now - timedelta(seconds=row.age_seconds)
        envelope = make_envelope("news_comment", record_id, event_time, payload, now)
        message = (kafka_key(envelope), json.dumps(envelope, ensure_ascii=False))
        result += [message] * row.copies
    return result


def expected(rows: list[Row]) -> dict[str, dict[str, int]]:
    """Số bản phải thấy sau khi speed layer xử lý xong."""
    documents = Counter(row.scenario for row in rows if row.raw is None)
    dlq = Counter(row.scenario for row in rows if row.raw is not None)
    return {"documents": dict(documents), "dlq": dict(dlq)}


def write_parquet(rows: list[Row], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist([asdict(row) for row in rows]), path)


def read_rows(path: Path | None) -> list[Row]:
    if path is None:
        return build_rows()
    import pyarrow.parquet as pq

    return [Row(**record) for record in pq.read_table(path).to_pylist()]


def send(pairs: list[tuple[str, str]], bootstrap: str, rate: int = 0) -> int:
    from confluent_kafka import Producer

    failed: list[str] = []
    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,
            "acks": "all",
            "broker.address.family": "v4",
        }
    )
    started = time.monotonic()
    for index, (key, value) in enumerate(pairs):
        producer.produce(
            TOPIC,
            key=key.encode(),
            value=value.encode(),
            on_delivery=lambda error, message: failed.append(str(error)) if error else None,
        )
        producer.poll(0)
        if rate:
            time.sleep(max(0.0, started + (index + 1) / rate - time.monotonic()))
    undelivered = producer.flush(60)
    if failed or undelivered:
        raise RuntimeError(f"Kafka không nhận {len(failed) + undelivered} bản ghi: {failed[:3]}")
    return len(pairs)


def verify(run: str, rows: list[Row], es_url: str) -> dict:
    """Đếm tài liệu và DLQ của lượt chạy trong Elasticsearch."""
    from jobs.es_http import request_json

    prefix = f"replay:{run}:"
    counts = {}
    for scenario in SCENARIOS:
        query = {"query": {"prefix": {"record_id": f"{prefix}{scenario}:"}}}
        counts[scenario] = request_json(es_url, "/vp-docs/_count", query, "POST")["count"]
    # raw_value của DLQ không được đánh chỉ mục nên lọc ở đây.
    recent = {"size": 1000, "sort": [{"detected_at": "desc"}], "_source": ["raw_value"]}
    hits = request_json(es_url, "/vp-dlq/_search", recent, "POST")["hits"]["hits"]
    dlq = sum(prefix in (hit["_source"].get("raw_value") or "") for hit in hits)
    target = expected(rows)
    actual = {
        "documents": {key: value for key, value in counts.items() if value},
        "dlq": {"invalid": dlq} if dlq else {},
    }
    return {"run": run, "ok": actual == target, "expected": target, "actual": actual}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("build", help="ghi kịch bản ra Parquet")
    build.add_argument("--output", type=Path, required=True)
    build.add_argument("--burst", type=int, default=2000)
    sender = commands.add_parser("send", help="gửi vào Kafka")
    sender.add_argument("--bootstrap", default="localhost:9094")
    sender.add_argument("--rate", type=int, default=0, help="số bản ghi mỗi giây; 0 là nhanh nhất có thể")
    checker = commands.add_parser("verify", help="đối chiếu kết quả trong Elasticsearch")
    checker.add_argument("--run", required=True)
    checker.add_argument("--es-url", default="http://localhost:9200")
    for command in (sender, checker):
        command.add_argument(
            "--file", type=Path, help="Parquet từ lệnh build; bỏ trống thì dùng kịch bản sẵn"
        )
        command.add_argument("--scenario", choices=("all", *SCENARIOS), default="all")
    args = parser.parse_args(argv)

    if args.command == "build":
        rows = build_rows(args.burst)
        write_parquet(rows, args.output)
        print(json.dumps({"file": str(args.output), "rows": len(rows)}))
        return
    rows = [row for row in read_rows(args.file) if args.scenario in ("all", row.scenario)]
    if args.command == "send":
        now = datetime.now(UTC)
        run = f"{now:%m%d%H%M%S}"
        started = time.monotonic()
        count = send(messages(rows, run, now), args.bootstrap, args.rate)
        seconds = round(time.monotonic() - started, 2)
        print(json.dumps({"run": run, "sent": count, "seconds": seconds, "expected": expected(rows)}))
    else:
        result = verify(args.run, rows, args.es_url)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if not result["ok"]:
            sys.exit(1)


if __name__ == "__main__":
    main()
