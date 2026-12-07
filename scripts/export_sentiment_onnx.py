"""Xuất model sentiment 3 nhãn từ Hugging Face sang ONNX int8 cho speed layer.

    pip install torch -e ".[sentiment]" onnx onnxscript
    python scripts/export_sentiment_onnx.py --output data/models/sentiment

Đổi model bằng --model. Model PhoBERT cần văn bản đã tách từ nên mặc định bật --segment.
"""

import argparse
import json
import sys
import tempfile
from pathlib import Path

import numpy as np
import torch
from onnxruntime.quantization import QuantType, quantize_dynamic
from transformers import AutoModelForSequenceClassification, AutoTokenizer

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.sentiment import LABELS, OnnxSentiment  # noqa: E402

SAMPLES = [
    "Sản phẩm rất tốt, tôi rất hài lòng",
    "Dịch vụ quá tệ, thất vọng hoàn toàn",
    "Chiều nay Hà Nội có mưa vài nơi",
    "Giá xăng lại tăng, người dân kêu trời",
    "Tuyển Việt Nam thắng đậm, cổ động viên ăn mừng khắp phố",
    "Cơ quan chức năng đang điều tra vụ tai nạn khiến ba người tử vong",
]


def label_order(id2label: dict[int, str]) -> list[str]:
    labels = []
    for index in range(len(id2label)):
        matches = [label for label in LABELS if id2label[index].lower().startswith(label[:3])]
        if len(matches) != 1:
            raise ValueError(f"Không nhận ra nhãn {id2label[index]!r} của model")
        labels.append(matches[0])
    if sorted(labels) != sorted(LABELS):
        raise ValueError(f"Model phải có đúng 3 nhãn {LABELS}, đang có {id2label}")
    return labels


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--model", default="wonrax/phobert-base-vietnamese-sentiment")
    parser.add_argument("--revision", default="main")
    parser.add_argument("--output", type=Path, default=Path("data/models/sentiment"))
    parser.add_argument("--segment", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--quantize", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--max-tokens", type=int, default=256)
    args = parser.parse_args()

    tokenizer = AutoTokenizer.from_pretrained(args.model, revision=args.revision, use_fast=False)
    model = AutoModelForSequenceClassification.from_pretrained(
        args.model, revision=args.revision, attn_implementation="eager"
    ).eval()
    labels = label_order(model.config.id2label)
    args.output.mkdir(parents=True, exist_ok=True)
    tokenizer.save_pretrained(args.output)
    model.config.save_pretrained(args.output)
    (args.output / "sentiment.json").write_text(
        json.dumps(
            {
                "source_model": args.model,
                "revision": args.revision,
                "labels": labels,
                "segment": args.segment,
                "max_tokens": args.max_tokens,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    encoded = tokenizer("xin chào", return_tensors="pt")
    inputs = (encoded["input_ids"], encoded["attention_mask"])
    axes = {0: "batch", 1: "sequence"}
    target = args.output / "model.onnx"
    with tempfile.TemporaryDirectory() as scratch:
        full = Path(scratch) / "full.onnx" if args.quantize else target
        torch.onnx.export(
            model,
            inputs,
            str(full),
            input_names=["input_ids", "attention_mask"],
            output_names=["logits"],
            dynamic_axes={"input_ids": axes, "attention_mask": axes, "logits": {0: "batch"}},
            opset_version=17,
            dynamo=False,
        )
        if args.quantize:
            # reduce_range tránh tràn số trên CPU chỉ có AVX2, vì máy của nhóm không đồng nhất.
            quantize_dynamic(str(full), str(target), weight_type=QuantType.QInt8, reduce_range=True)

    exported = OnnxSentiment(str(args.output))
    differences = []
    for text in SAMPLES:
        prepared = exported._segment(text) if exported._segment else text
        with torch.no_grad():
            encoded = tokenizer(prepared, return_tensors="pt", truncation=True, max_length=args.max_tokens)
            logits = model(encoded["input_ids"], encoded["attention_mask"]).logits[0]
        expected = dict(zip(labels, torch.softmax(logits, -1).tolist(), strict=True))
        actual = exported.probabilities(text)
        differences.append(max(abs(expected[label] - actual[label]) for label in LABELS))
        print(max(LABELS, key=actual.__getitem__), {k: round(v, 3) for k, v in actual.items()}, text)
    size = target.stat().st_size / 1e6
    print(f"{args.output}: {size:.0f} MB, lệch xác suất so với PyTorch tối đa {np.max(differences):.3f}")


if __name__ == "__main__":
    main()
