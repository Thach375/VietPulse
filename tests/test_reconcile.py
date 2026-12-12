from datetime import UTC, date, datetime, timedelta

import pytest

mongomock = pytest.importorskip("mongomock")

from api import reconcile  # noqa: E402


def window(start, total, positive, score_sum, site="vnexpress"):
    return {
        "window_start": start,
        "window_end": start + timedelta(minutes=5),
        "source": "news_comment",
        "site": site,
        "total": total,
        "positive": positive,
        "neutral": 0,
        "negative": total - positive,
        "score_sum": score_sum,
    }


def test_snapshot_covers_one_vietnam_day_and_compare_reports_late_records():
    db = mongomock.MongoClient(tz_aware=True)["vietpulse"]
    day_start = datetime(2026, 12, 15, 17, tzinfo=UTC)  # 00:00 ngày 16/12 giờ Việt Nam
    db.rt_window.insert_many(
        [
            window(day_start, 3, 2, 1.0),
            window(day_start + timedelta(hours=23, minutes=55), 2, 1, 0.0),
            window(day_start - timedelta(minutes=5), 50, 50, 50.0),  # ngày 15/12
        ]
    )
    shot = reconcile.snapshot(db, date(2026, 12, 16))
    assert shot["windows"] == 2
    assert shot["cells"]["news_comment|vnexpress"]["total"] == 5
    db.batch_daily.insert_one(
        {
            "_id": "2026-12-16|news_comment|vnexpress",
            "date": "2026-12-16",
            "source": "news_comment",
            "site": "vnexpress",
            "total": 6,
            "positive": 3,
            "neutral": 1,
            "negative": 2,
            "score_sum": 1.2,
        }
    )
    result = reconcile.compare(db, date(2026, 12, 16), shot)
    row = result["rows"][0]
    assert row["rt_total"] == 5 and row["batch_total"] == 6 and row["missing_in_rt"] == 1
    assert result["late_or_missed_ratio"] == pytest.approx(1 / 6)
    with pytest.raises(ValueError):
        reconcile.compare(db, date(2026, 12, 17), shot)
