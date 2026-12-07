"""Điểm sentiment theo hợp đồng: label xác suất cao nhất, score = p_pos - p_neg, rỗng là neutral."""

import pytest

from common import sentiment


class FakeModel:
    def __init__(self, positive, neutral, negative):
        self.values = {"positive": positive, "neutral": neutral, "negative": negative}

    def probabilities(self, text):
        return self.values


@pytest.fixture(autouse=True)
def clear_cache():
    sentiment.score_text.cache_clear()
    yield
    sentiment.score_text.cache_clear()


def test_model_score_is_positive_minus_negative(monkeypatch):
    monkeypatch.setattr(sentiment, "load_model", lambda path: FakeModel(0.2, 0.1, 0.7))
    result = sentiment.score_text("quá tệ", "/model")
    assert result == {"label": "negative", "score": pytest.approx(-0.5), "model": "phobert-onnx-v1"}


def test_label_is_the_most_likely_class_even_when_score_is_not_zero(monkeypatch):
    monkeypatch.setattr(sentiment, "load_model", lambda path: FakeModel(0.3, 0.6, 0.1))
    result = sentiment.score_text("bình thường", "/model")
    assert (result["label"], result["score"]) == ("neutral", pytest.approx(0.2))


@pytest.mark.parametrize("text", [None, "", "   ", "<br>"])
@pytest.mark.parametrize("model_dir", ["", "/model"])
def test_empty_text_is_neutral_without_loading_the_model(monkeypatch, text, model_dir):
    def fail(path):
        raise AssertionError("không được nạp model cho văn bản rỗng")

    monkeypatch.setattr(sentiment, "load_model", fail)
    result = sentiment.score_text(text, model_dir)
    assert (result["label"], result["score"]) == ("neutral", 0.0)


def test_rules_fallback_stays_within_the_model_scale():
    result = sentiment.score_text("rất tốt, rất hay, rất đỉnh 😍😍")
    assert result == {"label": "positive", "score": 1.0, "model": "rules-v1"}
