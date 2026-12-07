"""Kịch bản replay phải đánh dấu được mọi bản ghi và chỉ kịch bản invalid mới sai hợp đồng."""

import json
from datetime import UTC, datetime, timedelta

import pytest

from common.envelope import EnvelopeError, validate_envelope
from crawlers import replay

NOW = datetime(2026, 12, 12, 2, tzinfo=UTC)
ROWS = replay.build_rows(burst=10)


def values(scenario):
    rows = [row for row in ROWS if row.scenario == scenario]
    return [value for _, value in replay.messages(rows, "run1", NOW)]


def test_every_record_is_marked_as_replay():
    pairs = replay.messages(ROWS, "run1", NOW)
    assert all("replay:run1:" in key and '"replay:run1:' in value for key, value in pairs)


@pytest.mark.parametrize("scenario", ["burst", "duplicate", "late", "hard_text"])
def test_valid_scenarios_follow_the_envelope_contract(scenario):
    for value in values(scenario):
        record = validate_envelope(json.loads(value))
        assert record["payload"]["site"] == "replay"


def test_duplicates_repeat_the_same_message():
    sent = values("duplicate")
    assert len(sent) == 5 * len(set(sent))


def test_late_records_fall_on_both_sides_of_the_six_hour_watermark():
    ages = {NOW - datetime.fromisoformat(json.loads(value)["event_time"]) for value in values("late")}
    assert min(ages) < timedelta(hours=6) < max(ages)


def test_invalid_records_break_the_contract_but_stay_traceable():
    # validate_envelope không kiểm topic, thời gian tương lai và kiểu schema_version; Spark mới kiểm.
    spark_only = {"topic", "future", "version"}
    rows = [row for row in ROWS if row.scenario == "invalid"]
    for row, (_, value) in zip(rows, replay.messages(rows, "run1", NOW), strict=True):
        if row.suffix in spark_only:
            continue
        with pytest.raises((EnvelopeError, json.JSONDecodeError)):
            validate_envelope(json.loads(value))


def test_parquet_round_trip(tmp_path):
    pytest.importorskip("pyarrow")
    path = tmp_path / "edge.parquet"
    replay.write_parquet(ROWS, path)
    assert replay.read_rows(path) == ROWS


def test_verify_compares_documents_and_dlq(monkeypatch):
    from jobs import es_http

    target = replay.expected(ROWS)

    def request(url, path, body, method):
        if path == "/vp-docs/_count":
            scenario = body["query"]["prefix"]["record_id"].split(":")[2]
            return {"count": target["documents"].get(scenario, 0)}
        hits = [{"_source": {"raw_value": "replay:run1:invalid:x"}}] * target["dlq"]["invalid"]
        return {"hits": {"hits": hits + [{"_source": {"raw_value": "replay:other:invalid:x"}}]}}

    monkeypatch.setattr(es_http, "request_json", request)
    assert replay.verify("run1", ROWS, "http://es:9200")["ok"]
    assert not replay.verify("run2", ROWS, "http://es:9200")["ok"]
