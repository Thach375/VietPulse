from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from common.envelope import make_envelope
from crawlers import news
from crawlers.publish import fetch_records, main, publish_records


class Message:
    def partition(self):
        return 1

    def offset(self):
        return 42


class Producer:
    def __init__(self, error=None):
        self.error = error
        self.sent = []

    def produce(self, topic, key, value, on_delivery):
        self.sent.append((topic, key, value))
        self.callback = on_delivery

    def flush(self, timeout):
        self.callback(self.error, Message())
        return 0


def test_restart_skips_only_acknowledged_envelopes(tmp_path):
    record = make_envelope("news_article", "42", datetime.now(UTC), {"title": "tin thật"})
    first = Producer(error="unavailable")
    with pytest.raises(RuntimeError, match="not acknowledge"):
        publish_records([record], first, tmp_path / "state.sqlite", 1)
    second = Producer()
    receipts = publish_records([record], second, tmp_path / "state.sqlite", 1)
    assert receipts[0]["topic"] == "raw.news.articles"
    assert receipts[0]["key"] == "news_article:42"
    assert receipts[0]["offset"] == 42
    third = Producer()
    assert publish_records([record], third, tmp_path / "state.sqlite", 1) == []
    assert third.sent == []


def test_invalid_envelope_never_reaches_kafka(tmp_path):
    producer = Producer()
    with pytest.raises(ValueError):
        publish_records([{"source": "wrong"}], producer, tmp_path / "state.sqlite", 1)
    assert producer.sent == []


def test_comment_fetch_polls_newest_articles_first(monkeypatch):
    now = datetime.now(UTC)
    refs = [
        SimpleNamespace(article_id=name, feed_item=SimpleNamespace(published=now - timedelta(hours=hours)))
        for name, hours in (("cu", 70), ("moi", 1), ("vua", 30), ("qua-han", 80))
    ]
    monkeypatch.setattr(news, "list_articles", lambda session, site: refs)
    monkeypatch.setitem(news.COMMENT_FETCHERS, "vnexpress", lambda session, article_id: [article_id])

    assert list(fetch_records("news-comments", ["vnexpress"], 2, 1)) == ["moi", "vua"]


def test_interval_below_three_seconds_is_refused(capsys):
    with pytest.raises(SystemExit):
        main(["--source", "news-comments", "--interval", "1"])
    assert "at least three seconds" in capsys.readouterr().err
