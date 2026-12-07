"""Truy vấn MongoDB/Elasticsearch cho API, theo contracts/batch-serving.md mục 7 và 8.

Mọi hàm nhận `db` là database pymongo mở với tz_aware=True.
"""

import csv
import os
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta, timezone
from functools import lru_cache
from pathlib import Path

# Việt Nam không đổi giờ mùa nên dùng độ lệch cố định, không cần tzdata.
VN = timezone(timedelta(hours=7))
COUNTS = ("total", "positive", "neutral", "negative", "score_sum")
GRAPH_DAYS = 7


def vn_midnight(day: date) -> datetime:
    return datetime(day.year, day.month, day.day, tzinfo=VN)


def _filter(**values) -> dict:
    return {key: value for key, value in values.items() if value is not None}


def _days(end: date, days: int) -> dict:
    return {"$gte": (end - timedelta(days=days - 1)).isoformat(), "$lte": end.isoformat()}


def _sum(documents, key) -> dict:
    """Cộng các trường đếm của document theo key(document)."""
    groups = defaultdict(lambda: dict.fromkeys(COUNTS, 0))
    for document in documents:
        group = groups[key(document)]
        for name in COUNTS:
            group[name] += document[name]
    return groups


def _metrics(counts: dict) -> dict:
    result = {name: counts[name] for name in COUNTS if name != "score_sum"}
    result["avg_score"] = counts["score_sum"] / counts["total"] if counts["total"] else None
    return result


def _mean(pairs) -> float | None:
    """Trung bình có trọng số của các cặp (điểm, số tài liệu); bỏ cặp thiếu điểm."""
    pairs = [(score, count) for score, count in pairs if score is not None and count]
    total = sum(count for _, count in pairs)
    return sum(score * count for score, count in pairs) / total if total else None


# ---------- mốc T và trạng thái ----------


def boundary(db) -> datetime | None:
    """Mốc T: trước T lấy batch, từ T trở đi lấy real-time. None khi batch chưa chạy lần nào."""
    meta = db.meta.find_one({"_id": "T"})
    return meta["T"].astimezone(UTC) if meta else None


def latest_date(db, collection: str, **query) -> date | None:
    document = db[collection].find_one(query, sort=[("date", -1)])
    return date.fromisoformat(document["date"]) if document else None


def meta(db) -> dict:
    record = db.meta.find_one({"_id": "T"}) or {}
    window = db.rt_window.find_one({}, sort=[("window_start", -1)])
    first = db.batch_daily.find_one({}, sort=[("date", 1)])
    return {
        "T": boundary(db),
        "run_id": record.get("run_id"),
        "batch_finished_at": record.get("finished_at"),
        "first_batch_date": first["date"] if first else None,
        "last_batch_date": latest_date(db, "batch_daily"),
        "last_topic_date": latest_date(db, "batch_topic_daily"),
        "last_window_end": window["window_end"] if window else None,
        "server_time": datetime.now(UTC),
    }


# ---------- timeline gộp tại T ----------


def timeline(db, start: date, end: date, source=None, site=None, bucket: str = "hour") -> dict:
    """Trước T: một điểm mỗi ngày từ batch_daily. Từ T: rt_window gộp theo bucket (5m, hour, day)."""
    t = boundary(db)
    dimensions = _filter(source=source, site=site)
    points = []
    if t:
        last = min(end, t.astimezone(VN).date() - timedelta(days=1))
        documents = db.batch_daily.find(
            {**dimensions, "date": {"$gte": start.isoformat(), "$lte": last.isoformat()}}
        )
        for day, counts in _sum(documents, lambda item: item["date"]).items():
            points.append(
                {"time": vn_midnight(date.fromisoformat(day)), "layer": "batch", **_metrics(counts)}
            )
    lower = max(vn_midnight(start), t) if t else vn_midnight(start)
    upper = vn_midnight(end + timedelta(days=1))

    def bucket_start(document) -> datetime:
        local = document["window_start"].astimezone(VN)
        if bucket == "day":
            return local.replace(hour=0, minute=0)
        return local.replace(minute=0) if bucket == "hour" else local

    # Ô 5 phút trước T có thể chưa bị xóa hoặc được ghi lại bởi dữ liệu muộn; lọc theo T để không đếm hai lần.
    windows = db.rt_window.find(
        {**dimensions, "window_start": {"$gte": lower.astimezone(UTC), "$lt": upper.astimezone(UTC)}}
    )
    for time, counts in _sum(windows, bucket_start).items():
        points.append({"time": time, "layer": "speed", **_metrics(counts)})
    points.sort(key=lambda point: point["time"])
    return {"T": t, "bucket": bucket, "points": points}


def sources(db, start: date, end: date) -> list[dict]:
    """Tổng theo nguồn và trang trong khoảng ngày, cũng gộp tại T."""
    t = boundary(db)
    documents = []
    if t:
        last = min(end, t.astimezone(VN).date() - timedelta(days=1))
        documents += db.batch_daily.find({"date": {"$gte": start.isoformat(), "$lte": last.isoformat()}})
    lower = max(vn_midnight(start), t) if t else vn_midnight(start)
    upper = vn_midnight(end + timedelta(days=1))
    documents += db.rt_window.find(
        {"window_start": {"$gte": lower.astimezone(UTC), "$lt": upper.astimezone(UTC)}}
    )
    groups = _sum(documents, lambda item: (item["source"], item["site"]))
    rows = [{"source": source, "site": site, **_metrics(c)} for (source, site), c in groups.items()]
    return sorted(rows, key=lambda row: -row["total"])


# ---------- tên hiển thị ----------


@lru_cache(maxsize=4)
def reference_names(kind: str) -> dict[str, str]:
    """Tên chủ đề/thực thể từ reference/*.csv; chưa có file thì trả rỗng và giao diện dùng key."""
    path = Path(os.environ.get("VP_REFERENCE_DIR", "reference")) / f"{kind}.csv"
    if not path.exists():
        return {}
    column = {"topics": "topic", "entities": "entity"}[kind]
    with path.open(encoding="utf-8-sig", newline="") as file:
        return {row[f"{column}_key"]: row[f"{column}_name"] for row in csv.DictReader(file)}


def names(db, dim: str) -> dict[str, str]:
    if dim == "lda":
        return {item["_id"]: ", ".join(item["top_terms"][:4]) for item in db.batch_lda_topics.find()}
    return reference_names({"topic": "topics", "entity": "entities"}[dim])


# ---------- chủ đề ----------


def topics(db, dim: str, end: date | None, days: int, source=None, limit: int = 20) -> dict:
    """Chủ đề nhiều tài liệu nhất trong `days` ngày tới `end`, so với `days` ngày liền trước."""
    end = end or latest_date(db, "batch_topic_daily", dim=dim)
    if end is None:
        return {"date": None, "days": days, "dim": dim, "items": []}
    query = _filter(dim=dim, source=source)
    current = _sum(db.batch_topic_daily.find({**query, "date": _days(end, days)}), lambda item: item["key"])
    before = _sum(
        db.batch_topic_daily.find({**query, "date": _days(end - timedelta(days=days), days)}),
        lambda item: item["key"],
    )
    labels = names(db, dim)
    items = []
    for key, counts in current.items():
        previous = before[key]["total"] if key in before else 0
        items.append(
            {
                "key": key,
                "name": labels.get(key, key),
                **_metrics(counts),
                "previous_total": previous,
                "change": (counts["total"] - previous) / previous if previous else None,
            }
        )
    items.sort(key=lambda item: (-item["total"], item["key"]))
    return {"date": end, "days": days, "dim": dim, "items": items[:limit]}


def topic_series(db, dim: str, key: str, start: date, end: date, source=None) -> dict:
    query = _filter(dim=dim, key=key, source=source)
    documents = db.batch_topic_daily.find(
        {**query, "date": {"$gte": start.isoformat(), "$lte": end.isoformat()}}
    )
    groups = _sum(documents, lambda item: item["date"])
    return {
        "dim": dim,
        "key": key,
        "name": names(db, dim).get(key, key),
        "points": [{"date": day, **_metrics(groups[day])} for day in sorted(groups)],
    }


def lda_topics(db) -> list[dict]:
    rows = [
        {"key": item["_id"], "lda_topic": item["lda_topic"], "top_terms": item["top_terms"]}
        for item in db.batch_lda_topics.find()
    ]
    return sorted(rows, key=lambda row: row["lda_topic"])


# ---------- khoảng cách báo chí và dư luận ----------


def _gap_row(documents: list[dict]) -> dict:
    press = _mean((item["press_score"], item["n_articles"]) for item in documents)
    comments = _mean((item["comment_score"], item["n_comments"]) for item in documents)
    voz = _mean((item["voz_score"], item["n_voz"]) for item in documents)
    public = _mean((item["public_score"], item["n_comments"] + item["n_voz"]) for item in documents)
    return {
        "press_score": press,
        "comment_score": comments,
        "voz_score": voz,
        "public_score": public,
        "gap": public - press if public is not None and press is not None else None,
        **{name: sum(item[name] for item in documents) for name in ("n_articles", "n_comments", "n_voz")},
    }


def gap(db, end: date | None, days: int, limit: int = 20) -> dict:
    """Khoảng cách theo chủ đề trong `days` ngày tới `end`; lệch nhiều nhất đứng đầu."""
    end = end or latest_date(db, "batch_gap_daily")
    if end is None:
        return {"date": None, "days": days, "items": []}
    groups = defaultdict(list)
    for document in db.batch_gap_daily.find({"date": _days(end, days)}):
        groups[document["topic_key"]].append(document)
    labels = names(db, "topic")
    items = [
        {"topic_key": key, "name": labels.get(key, key), **_gap_row(documents)}
        for key, documents in groups.items()
    ]
    items = [item for item in items if item["gap"] is not None]
    items.sort(key=lambda item: (-abs(item["gap"]), item["topic_key"]))
    return {"date": end, "days": days, "items": items[:limit]}


def gap_series(db, topic_key: str, start: date, end: date) -> dict:
    documents = db.batch_gap_daily.find(
        {"topic_key": topic_key, "date": {"$gte": start.isoformat(), "$lte": end.isoformat()}}
    )
    points = [{"date": item["date"], **_gap_row([item])} for item in documents]
    return {
        "topic_key": topic_key,
        "name": names(db, "topic").get(topic_key, topic_key),
        "points": sorted(points, key=lambda point: point["date"]),
    }


# ---------- đồ thị thực thể ----------


def entity_graph(db, day: date | None, limit: int = 30) -> dict:
    """Thực thể PageRank cao nhất và cạnh giữa chúng, cộng trên 7 ngày như cửa sổ tính PageRank."""
    day = day or latest_date(db, "batch_entity_rank")
    if day is None:
        return {"date": None, "nodes": [], "edges": []}
    labels = names(db, "entity")
    ranks = db.batch_entity_rank.find({"date": day.isoformat()}).sort("pagerank", -1).limit(limit)
    nodes = [
        {
            "key": item["entity_key"],
            "name": labels.get(item["entity_key"], item["entity_key"]),
            "pagerank": item["pagerank"],
            "degree": item["degree"],
            "mentions": item["mentions"],
        }
        for item in ranks
    ]
    keys = [node["key"] for node in nodes]
    weights = defaultdict(int)
    for edge in db.batch_entity_graph.find(
        {"date": _days(day, GRAPH_DAYS), "src": {"$in": keys}, "dst": {"$in": keys}}
    ):
        weights[edge["src"], edge["dst"]] += edge["weight"]
    edges = [{"src": src, "dst": dst, "weight": weight} for (src, dst), weight in weights.items()]
    edges.sort(key=lambda edge: (-edge["weight"], edge["src"], edge["dst"]))
    return {"date": day, "nodes": nodes, "edges": edges}


# ---------- tìm kiếm ----------


def search_body(
    q: str,
    source=None,
    site=None,
    sentiment=None,
    topic=None,
    start: date | None = None,
    end: date | None = None,
    sort: str = "relevance",
    page: int = 1,
    size: int = 20,
) -> dict:
    terms = {"source": source, "site": site, "sentiment.label": sentiment, "topics": topic}
    filters: list[dict] = [{"term": {field: value}} for field, value in terms.items() if value]
    period = {}
    if start:
        period["gte"] = vn_midnight(start).isoformat()
    if end:
        period["lt"] = vn_midnight(end + timedelta(days=1)).isoformat()
    if period:
        filters.append({"range": {"event_time": period}})
    text = {
        "multi_match": {
            "query": q,
            "fields": ["title^3", "thread_title^2", "summary^2", "content^2", "body", "normalized_text"],
            "type": "cross_fields",
            "operator": "and",
        }
    }
    newest = [{"event_time": "desc"}, {"document_id": "asc"}]
    return {
        "query": {"bool": {"must": [text] if q else [{"match_all": {}}], "filter": filters}},
        "sort": ["_score", *newest] if q and sort == "relevance" else newest,
        "from": (page - 1) * size,
        "size": size,
        "track_total_hits": True,
        "_source": [
            "document_id",
            "source",
            "site",
            "url",
            "category",
            "title",
            "summary",
            "content",
            "thread_title",
            "event_time",
            "ingest_time",
            "sentiment",
            "topics",
            "entities",
        ],
        "aggs": {
            "sentiment": {"terms": {"field": "sentiment.label"}},
            "source": {"terms": {"field": "source"}},
            "avg_score": {"avg": {"field": "sentiment.score"}},
        },
    }


def search_result(response: dict, page: int, size: int) -> dict:
    aggregations = response["aggregations"]
    return {
        "total": response["hits"]["total"]["value"],
        "page": page,
        "size": size,
        "avg_score": aggregations["avg_score"]["value"],
        "by_sentiment": {b["key"]: b["doc_count"] for b in aggregations["sentiment"]["buckets"]},
        "by_source": {b["key"]: b["doc_count"] for b in aggregations["source"]["buckets"]},
        "items": [hit["_source"] for hit in response["hits"]["hits"]],
    }
