"""API gộp batch với real-time tại T, không đếm hai lần, và trả rỗng khi batch chưa chạy."""

from datetime import UTC, date, datetime, timedelta

import pytest

pytest.importorskip("fastapi")
mongomock = pytest.importorskip("mongomock")
from fastapi.testclient import TestClient  # noqa: E402

from api import main, seed_fake, views  # noqa: E402

TODAY = date(2026, 12, 10)
T = datetime(2026, 12, 9, 17, tzinfo=UTC)  # 00:00 ngày 10/12 giờ Việt Nam


@pytest.fixture
def db():
    return mongomock.MongoClient(tz_aware=True)["vietpulse_fake"]


@pytest.fixture
def client(db):
    main.app.dependency_overrides[main.get_db] = lambda: db
    yield TestClient(main.app)
    main.app.dependency_overrides.clear()


@pytest.fixture
def seeded(db, client):
    seed_fake.seed(db, seed_fake.generate(TODAY, T + timedelta(hours=10)))
    return client


def window(start, total=4, score_sum=2.0, source="voz_post", site="voz"):
    return {
        "_id": f"{start.isoformat()}|{source}|{site}",
        "window_start": start,
        "window_end": start + timedelta(minutes=5),
        "source": source,
        "site": site,
        "total": total,
        "positive": total,
        "neutral": 0,
        "negative": 0,
        "score_sum": score_sum,
        "batch_id": 1,
    }


def daily(day, total=10, score_sum=-5.0, source="voz_post", site="voz"):
    return {
        "_id": f"{day}|{source}|{site}",
        "date": day,
        "source": source,
        "site": site,
        "total": total,
        "positive": 0,
        "neutral": 0,
        "negative": total,
        "score_sum": score_sum,
        "model": "phobert-v1",
        "run_id": "r",
    }


def test_timeline_uses_batch_before_t_and_windows_after_without_double_counting(db, client):
    db.meta.insert_one({"_id": "T", "T": T, "run_id": "r", "finished_at": T})
    # Ngày 10/12 có trong batch_daily (chạy dở) và ô 23:55 ngày 09/12 còn sót trong rt_window: đều phải bỏ.
    db.batch_daily.insert_many([daily("2026-12-09"), daily("2026-12-10", total=999)])
    db.rt_window.insert_many(
        [
            window(T - timedelta(minutes=5), total=777),
            window(T),
            window(T + timedelta(minutes=5)),
            window(T + timedelta(hours=1)),
        ]
    )
    result = client.get("/timeline", params={"start": "2026-12-09", "end": "2026-12-10"}).json()
    assert [(p["layer"], p["total"]) for p in result["points"]] == [("batch", 10), ("speed", 8), ("speed", 4)]
    assert result["points"][0]["time"] == "2026-12-09T00:00:00+07:00"
    assert result["points"][1]["time"] == "2026-12-10T00:00:00+07:00"
    assert result["points"][0]["avg_score"] == -0.5
    assert result["points"][1]["avg_score"] == 0.5

    day = client.get("/timeline", params={"start": "2026-12-09", "end": "2026-12-10", "bucket": "day"}).json()
    assert [p["total"] for p in day["points"]] == [10, 12]
    assert [row["total"] for row in client.get("/sources?start=2026-12-09&end=2026-12-10").json()] == [22]


def test_timeline_before_first_batch_run_is_all_speed(db, client):
    db.rt_window.insert_one(window(T))
    result = client.get("/timeline", params={"start": "2026-12-10", "end": "2026-12-10"}).json()
    assert result["T"] is None
    assert [p["layer"] for p in result["points"]] == ["speed"]


def test_timeline_filters_by_source_and_site(db, client):
    db.rt_window.insert_many([window(T), window(T, total=9, source="news_article", site="vnexpress")])
    query = {"start": "2026-12-10", "end": "2026-12-10", "source": "news_article", "site": "vnexpress"}
    assert [p["total"] for p in client.get("/timeline", params=query).json()["points"]] == [9]


@pytest.mark.parametrize("path", ["/topics", "/gap", "/entities/graph"])
def test_batch_views_are_empty_not_errors_before_the_first_run(client, path):
    response = client.get(path)
    assert response.status_code == 200
    assert response.json()["date"] is None


def test_topics_rank_and_compare_with_previous_period(db, client):
    def topic(day, key, total):
        return {**daily(day, total=total), "_id": f"{day}|voz_post|topic|{key}", "dim": "topic", "key": key}

    db.batch_topic_daily.insert_many(
        [topic("2026-12-09", "a", 5), topic("2026-12-09", "b", 30), topic("2026-12-08", "b", 20)]
    )
    result = client.get("/topics").json()
    assert result["date"] == "2026-12-09"
    assert [(i["key"], i["previous_total"], i["change"]) for i in result["items"]] == [
        ("b", 20, 0.5),
        ("a", 0, None),
    ]


def test_gap_over_several_days_is_weighted_by_document_count(db, client):
    row = {
        "topic_key": "x",
        "comment_score": None,
        "voz_score": -0.5,
        "public_score": -0.5,
        "n_comments": 0,
        "n_voz": 5,
        "run_id": "r",
    }
    db.batch_gap_daily.insert_many(
        [
            {"_id": "1", "date": "2026-12-08", "press_score": 0.4, "n_articles": 1, "gap": -0.9, **row},
            {"_id": "2", "date": "2026-12-09", "press_score": 0.0, "n_articles": 3, "gap": -0.5, **row},
        ]
    )
    [item] = client.get("/gap?days=7").json()["items"]
    assert item["press_score"] == pytest.approx(0.1)
    assert item["comment_score"] is None
    assert item["gap"] == pytest.approx(-0.6)
    assert (item["n_articles"], item["n_voz"]) == (4, 10)


def test_every_view_works_on_contract_shaped_data(seeded):
    assert seeded.get("/meta").json()["last_batch_date"] == "2026-12-09"
    period = "start=2026-12-01&end=2026-12-10"
    layers = {p["layer"] for p in seeded.get(f"/timeline?{period}").json()["points"]}
    assert layers == {"batch", "speed"}
    for dim in ("topic", "entity", "lda"):
        assert seeded.get(f"/topics?dim={dim}&days=7").json()["items"]
    key = seeded.get("/topics").json()["items"][0]["key"]
    assert seeded.get(f"/topics/series?key={key}&{period}").json()["points"]
    topic = seeded.get("/gap").json()["items"][0]["topic_key"]
    assert seeded.get(f"/gap/series?topic_key={topic}&{period}").json()["points"]
    graph = seeded.get("/entities/graph?limit=5").json()
    keys = {node["key"] for node in graph["nodes"]}
    assert len(keys) == 5
    assert graph["edges"] and all({e["src"], e["dst"]} <= keys for e in graph["edges"])
    assert len(seeded.get("/lda").json()) == 20


@pytest.mark.parametrize(
    "path",
    [
        "/timeline?start=2026-12-10&end=2026-12-01",
        "/timeline?start=2020-01-01&end=2026-12-01",
        "/timeline?source=unknown",
        "/topics?days=0",
        "/search?size=1000",
        "/search?sentiment=happy",
    ],
)
def test_invalid_parameters_are_rejected(client, path):
    assert client.get(path).status_code == 422


def test_search_builds_filters_in_vietnam_time_and_shapes_the_result(client, monkeypatch):
    calls = []

    def request(path, body=None, method="GET"):
        calls.append((path, body))
        return {
            "hits": {"total": {"value": 1}, "hits": [{"_source": {"document_id": "voz_post:1"}}]},
            "aggregations": {
                "sentiment": {"buckets": [{"key": "negative", "doc_count": 1}]},
                "source": {"buckets": []},
                "avg_score": {"value": -0.5},
            },
        }

    monkeypatch.setattr(main, "elasticsearch", request)
    query = {"q": " giá xăng ", "sentiment": "negative", "start": "2026-12-09", "end": "2026-12-09"}
    result = client.get("/search", params=query).json()
    assert result["items"] == [{"document_id": "voz_post:1"}]
    assert result["by_sentiment"] == {"negative": 1}
    path, body = calls[0]
    assert path == "/vp-docs/_search"
    assert body["query"]["bool"]["must"][0]["multi_match"]["query"] == "giá xăng"
    assert body["query"]["bool"]["filter"] == [
        {"term": {"sentiment.label": "negative"}},
        {"range": {"event_time": {"gte": "2026-12-09T00:00:00+07:00", "lt": "2026-12-10T00:00:00+07:00"}}},
    ]


def test_backend_outage_is_503_not_500(client, monkeypatch):
    from urllib.error import URLError

    def fail(*args, **kwargs):
        raise URLError("connection refused")

    monkeypatch.setattr(main, "elasticsearch", fail)
    response = client.get("/search?q=a")
    assert response.status_code == 503
    assert "refused" not in response.text


def test_fake_data_never_reaches_the_real_database():
    with pytest.raises(ValueError):
        seed_fake.seed(mongomock.MongoClient()["vietpulse"], {})


def test_reference_names_come_from_csv(tmp_path, monkeypatch):
    (tmp_path / "topics.csv").write_text(
        "topic_key,topic_name,alias\ngia_vang,Giá vàng,vàng sjc\ngia_vang,Giá vàng,vàng miếng\n", "utf-8"
    )
    monkeypatch.setenv("VP_REFERENCE_DIR", str(tmp_path))
    views.reference_names.cache_clear()
    assert views.reference_names("topics") == {"gia_vang": "Giá vàng"}
    assert views.reference_names("entities") == {}
    views.reference_names.cache_clear()
