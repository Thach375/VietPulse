"""API của VietPulse. Chạy: uvicorn api.main:app --port 8000, tài liệu ở /docs.

Biến môi trường: VP_MONGO_URI, VP_MONGO_DB, VP_MONGO_PASSWORD_FILE (rỗng nếu không xác thực),
VP_ES_URL, VP_DOCS_INDEX; VP_ES_PASSWORD_FILE và VP_ES_CA_FILE như jobs/es_http.py; VP_REFERENCE_DIR.
"""

import logging
import os
from datetime import date, datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Literal
from urllib.error import URLError

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pymongo import MongoClient
from pymongo.errors import PyMongoError

from api import views
from jobs.es_http import request_json

log = logging.getLogger("vietpulse.api")
MAX_DAYS = 366
Source = Literal["news_article", "news_comment", "voz_post", "youtube_comment"]
Dim = Literal["topic", "entity", "lda"]
Days = Annotated[int, Query(ge=1, le=90)]
Limit = Annotated[int, Query(ge=1, le=100)]

app = FastAPI(title="VietPulse API", version="1.0")


@lru_cache(maxsize=1)
def mongo_client() -> MongoClient:
    password_file = os.environ.get("VP_MONGO_PASSWORD_FILE")
    credentials = (
        {"username": "vietpulse", "password": Path(password_file).read_text(), "authSource": "admin"}
        if password_file
        else {}
    )
    return MongoClient(
        os.environ.get("VP_MONGO_URI", "mongodb://localhost:27017/?directConnection=true"),
        tz_aware=True,
        serverSelectionTimeoutMS=5000,
        **credentials,
    )


def get_db():
    return mongo_client()[os.environ.get("VP_MONGO_DB", "vietpulse")]


def elasticsearch(path: str, body=None, method: str = "GET"):
    return request_json(os.environ.get("VP_ES_URL", "http://localhost:9200"), path, body, method)


Db = Annotated[object, Depends(get_db)]


@app.exception_handler(PyMongoError)
@app.exception_handler(URLError)  # gồm cả HTTPError của Elasticsearch
@app.exception_handler(TimeoutError)
def backend_unavailable(request: Request, error: Exception):
    log.error("%s: %s", request.url.path, error)
    name = "MongoDB" if isinstance(error, PyMongoError) else "Elasticsearch"
    return JSONResponse({"detail": f"{name} chưa sẵn sàng"}, status_code=503)


def period(
    start: Annotated[date | None, Query(description="ngày đầu, giờ Việt Nam")] = None,
    end: Annotated[date | None, Query(description="ngày cuối, tính cả ngày này")] = None,
) -> tuple[date, date]:
    end = end or datetime.now(views.VN).date()
    start = start or end - timedelta(days=13)
    if start > end or (end - start).days >= MAX_DAYS:
        raise HTTPException(422, f"start phải trước end và khoảng không quá {MAX_DAYS} ngày")
    return start, end


Period = Annotated[tuple[date, date], Depends(period)]


@app.get("/live")
def live():
    return {"ok": True}


@app.get("/health")
def health(db: Db):
    """Sẵn sàng khi đọc được MongoDB; Elasticsearch hỏng chỉ làm mất trang tìm kiếm."""
    db.command("ping")
    try:
        elasticsearch("/_cluster/health")
        search = True
    except (OSError, ValueError):
        search = False
    return {"mongodb": True, "elasticsearch": search}


@app.get("/meta")
def meta(db: Db):
    return views.meta(db)


@app.get("/timeline")
def timeline(
    db: Db,
    days: Period,
    source: Source | None = None,
    site: str | None = None,
    bucket: Literal["5m", "hour", "day"] = "hour",
):
    return views.timeline(db, *days, source, site, bucket)


@app.get("/sources")
def sources(db: Db, days: Period):
    return views.sources(db, *days)


@app.get("/topics")
def topics(
    db: Db,
    dim: Dim = "topic",
    day: date | None = None,
    days: Days = 1,
    source: Source | None = None,
    limit: Limit = 20,
):
    return views.topics(db, dim, day, days, source, limit)


@app.get("/topics/series")
def topic_series(db: Db, days: Period, key: str, dim: Dim = "topic", source: Source | None = None):
    return views.topic_series(db, dim, key, *days, source)


@app.get("/lda")
def lda(db: Db):
    return views.lda_topics(db)


@app.get("/gap")
def gap(db: Db, day: date | None = None, days: Days = 7, limit: Limit = 20):
    return views.gap(db, day, days, limit)


@app.get("/gap/series")
def gap_series(db: Db, days: Period, topic_key: str):
    return views.gap_series(db, topic_key, *days)


@app.get("/entities/graph")
def entity_graph(db: Db, day: date | None = None, limit: Limit = 30):
    return views.entity_graph(db, day, limit)


@app.get("/search")
def search(
    q: Annotated[str, Query(max_length=200)] = "",
    source: Source | None = None,
    site: str | None = None,
    sentiment: Literal["positive", "neutral", "negative"] | None = None,
    topic: str | None = None,
    start: date | None = None,
    end: date | None = None,
    sort: Literal["relevance", "newest"] = "relevance",
    page: Annotated[int, Query(ge=1, le=100)] = 1,
    size: Annotated[int, Query(ge=1, le=100)] = 20,
):
    body = views.search_body(q.strip(), source, site, sentiment, topic, start, end, sort, page, size)
    index = os.environ.get("VP_DOCS_INDEX", "vp-docs")
    return views.search_result(elasticsearch(f"/{index}/_search", body, "POST"), page, size)
