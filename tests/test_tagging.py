import csv
import re
from pathlib import Path

import pytest

from common.sentiment import chunk_words, score_document
from common.tagging import AliasMatcher, load_aliases

REFERENCE = Path(__file__).resolve().parents[1] / "reference"


def test_reference_files_load_without_conflicts():
    for name in ("topics", "entities"):
        aliases = load_aliases(REFERENCE / f"{name}.csv")
        assert len(set(aliases.values())) >= 25
        assert all(re.fullmatch(r"[a-z0-9_]+", key) for key in aliases.values())
    with (REFERENCE / "entities.csv").open(encoding="utf-8") as file:
        assert {row["entity_type"] for row in csv.DictReader(file)} == {"person", "org", "place"}


def test_matcher_prefers_longest_alias_and_whole_words():
    matcher = AliasMatcher({"việt nam": "vn", "đội tuyển việt nam": "team", "hà nội": "hn"})
    assert matcher.match("ĐỘI TUYỂN  Việt Nam đá ở Hà Nội") == ["hn", "team"]
    assert matcher.match("thà nội") == []
    assert matcher.match(None) == []


def test_conflicting_alias_is_rejected(tmp_path):
    path = tmp_path / "topics.csv"
    path.write_text("topic_key,topic_name,alias\na,A,giá\nb,B,Giá\n", encoding="utf-8")
    with pytest.raises(ValueError, match="hai key"):
        load_aliases(path)


def test_long_articles_are_chunked_and_bounded():
    chunks = chunk_words(" ".join(str(n) for n in range(1000)), words=180, max_chunks=3)
    assert len(chunks) == 3 and chunks[1].split()[0] == "180"


def test_rules_document_score_has_probability_columns():
    result = score_document("Dịch vụ rất tốt, tuyệt vời")
    assert result["label"] == "positive" and result["model"] == "rules-v1"
    assert result["p_pos"] + result["p_neu"] + result["p_neg"] == pytest.approx(1.0)
    empty = score_document("   ")
    assert empty["label"] == "neutral" and empty["p_neu"] == 1.0


def test_model_scores_average_chunk_probabilities(monkeypatch):
    from common import sentiment

    class Fake:
        def probabilities(self, text):
            return (
                {"negative": 0.7, "neutral": 0.2, "positive": 0.1}
                if text.startswith("tệ")
                else {"negative": 0.1, "neutral": 0.2, "positive": 0.7}
            )

    monkeypatch.setattr(sentiment, "load_model", lambda model_dir: Fake())
    text = " ".join(["tệ"] * 180 + ["tốt"] * 180 + ["tốt"] * 180)
    result = score_document(text, "/model", long_text=True)
    assert result["model"] == "phobert-v1" and result["label"] == "positive"
    assert result["p_neg"] == pytest.approx(0.3) and result["p_pos"] == pytest.approx(0.5)
    assert result["score"] == pytest.approx(0.2)
    short = score_document(text, "/model")  # bình luận: một lần chấm, bị cắt ở 256 token
    assert short["label"] == "negative"
