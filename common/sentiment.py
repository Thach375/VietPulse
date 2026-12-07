"""Chấm sentiment bằng PhoBERT ONNX, hoặc bằng luật khi chưa có model.

Thư mục model do scripts/export_sentiment_onnx.py tạo, gồm model.onnx, file tokenizer và sentiment.json.
Điểm theo contracts/batch-serving.md mục 2: label là nhãn xác suất cao nhất, score = p_pos - p_neg.
"""

import json
from functools import lru_cache
from pathlib import Path

from common.text_processing import analyze_sentiment, normalize_text

SPEED_MODEL = "phobert-onnx-v1"
BATCH_MODEL = "phobert-v1"
RULES_MODEL = "rules-v1"
LABELS = ("negative", "neutral", "positive")


class OnnxSentiment:
    def __init__(self, model_dir: str) -> None:
        # Import muộn: chỉ worker chấm bằng model mới cần các thư viện này.
        import onnxruntime
        from transformers import AutoTokenizer

        root = Path(model_dir)
        config = json.loads((root / "sentiment.json").read_text(encoding="utf-8"))
        if sorted(config["labels"]) != sorted(LABELS):
            raise ValueError(f"sentiment.json phải có đúng 3 nhãn {LABELS}")
        self.labels: list[str] = config["labels"]
        self.max_tokens: int = config["max_tokens"]
        self._segment = None
        if config["segment"]:
            from pyvi import ViTokenizer

            self._segment = ViTokenizer.tokenize
        self._tokenizer = AutoTokenizer.from_pretrained(str(root), use_fast=False)
        options = onnxruntime.SessionOptions()
        # Spark đã chạy song song theo task; mỗi worker chỉ dùng một luồng để không giành CPU của nhau.
        options.intra_op_num_threads = 1
        options.inter_op_num_threads = 1
        self._session = onnxruntime.InferenceSession(
            str(root / "model.onnx"), options, providers=["CPUExecutionProvider"]
        )
        self._inputs = {item.name for item in self._session.get_inputs()}

    def probabilities(self, text: str) -> dict[str, float]:
        import numpy as np

        encoded = self._tokenizer(
            self._segment(text) if self._segment else text,
            truncation=True,
            max_length=self.max_tokens,
            return_tensors="np",
        )
        feeds = {name: value.astype("int64") for name, value in encoded.items() if name in self._inputs}
        logits = self._session.run(None, feeds)[0][0]
        exponent = np.exp(logits - logits.max())
        values = exponent / exponent.sum()
        return {label: float(value) for label, value in zip(self.labels, values, strict=True)}


@lru_cache(maxsize=2)
def load_model(model_dir: str) -> OnnxSentiment:
    """Mỗi tiến trình Python của Spark chỉ nạp model một lần."""
    return OnnxSentiment(model_dir)


def from_probabilities(probabilities: dict[str, float]) -> dict:
    return {
        "label": max(LABELS, key=probabilities.__getitem__),
        "score": probabilities["positive"] - probabilities["negative"],
    }


@lru_cache(maxsize=4096)
def score_text(text: str | None, model_dir: str = "") -> dict:
    """Trả về label, score, model. Văn bản rỗng luôn là neutral, 0. Không sửa dict trả về (có cache)."""
    if not model_dir:
        result = analyze_sentiment(text)
        # Luật cộng dồn số từ khớp; ép về [-1, 1] để cùng thang với PhoBERT.
        return {
            "label": result["label"],
            "score": max(-1.0, min(1.0, float(result["score"]))),
            "model": RULES_MODEL,
        }
    normalized = normalize_text(text)
    if not normalized:
        return {"label": "neutral", "score": 0.0, "model": SPEED_MODEL}
    return {**from_probabilities(load_model(model_dir).probabilities(normalized)), "model": SPEED_MODEL}
