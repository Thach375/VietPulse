"""Cả 4 trang chạy được trên API thật (dữ liệu giả đúng hợp đồng), kể cả khi batch chưa có gì."""

from datetime import UTC, datetime

import pytest

pytest.importorskip("streamlit")
pytest.importorskip("fastapi")
mongomock = pytest.importorskip("mongomock")
import requests  # noqa: E402
import streamlit as st  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

from api import main, seed_fake, views  # noqa: E402

SEARCH = {
    "hits": {
        "total": {"value": 1},
        "hits": [
            {
                "_source": {
                    "source": "voz_post",
                    "site": "voz",
                    "thread_title": "<script>alert(1)</script>",
                    "content": "nội dung",
                    "url": "javascript:alert(1)",
                    "event_time": "2026-12-09T01:00:00Z",
                    "sentiment": {"label": "negative", "score": -0.5, "model": "phobert-onnx-v1"},
                }
            }
        ],
    },
    "aggregations": {
        "sentiment": {"buckets": [{"key": "negative", "doc_count": 1}]},
        "source": {"buckets": []},
        "avg_score": {"value": -0.5},
    },
}


@pytest.fixture
def db(monkeypatch):
    database = mongomock.MongoClient(tz_aware=True)["vietpulse_fake"]
    main.app.dependency_overrides[main.get_db] = lambda: database
    monkeypatch.setattr(main, "elasticsearch", lambda path, body=None, method="GET": SEARCH)
    client = TestClient(main.app)

    def fake_get(url, params, timeout):
        response = client.get(url.removeprefix("http://localhost:8000"), params=params)
        result = requests.Response()
        result.status_code, result._content, result.url = response.status_code, response.content, url
        return result

    monkeypatch.setattr(requests, "get", fake_get)
    st.cache_data.clear()
    yield database
    main.app.dependency_overrides.clear()
    st.cache_data.clear()


def run(page: str) -> AppTest:
    script = f"from dashboards import app\napp.status()\napp.{page}()"
    result = AppTest.from_string(script, default_timeout=60).run()
    assert not result.exception, result.exception
    return result


@pytest.mark.parametrize("page", ["topics_page", "timeline_page", "gap_page", "search_page"])
def test_page_renders_with_data(db, page):
    now = datetime.now(UTC)
    seed_fake.seed(db, seed_fake.generate(now.astimezone(views.VN).date(), now))
    result = run(page)
    assert not result.error
    assert not result.info


@pytest.mark.parametrize("page", ["topics_page", "timeline_page", "gap_page"])
def test_page_explains_missing_data(db, page):
    result = run(page)
    assert not result.error
    assert result.info


def test_untrusted_links_are_not_rendered(db):
    assert "javascript:" not in str(run("search_page"))


def test_api_outage_shows_a_message(db, monkeypatch):
    def fail(url, params, timeout):
        raise requests.ConnectionError("refused")

    monkeypatch.setattr(requests, "get", fail)
    result = run("gap_page")
    assert result.error and "refused" not in result.error[0].value
