"""Gắn chủ đề và thực thể bằng bảng alias trong reference/ (contracts/batch-serving.md mục 5).

Khớp nguyên từ, không phân biệt hoa thường, trên normalized_text. Bảng alias nhỏ nên mỗi worker Spark
giữ một regex biên dịch sẵn; alias dài được thử trước để "đội tuyển việt nam" không bị cắt thành "việt nam".
"""

from __future__ import annotations

import csv
import re
import unicodedata
from pathlib import Path

KINDS = {"topics": "topic", "entities": "entity"}


def load_aliases(path: str | Path) -> dict[str, str]:
    """Đọc topics.csv hoặc entities.csv thành {alias viết thường: key}."""
    path = Path(path)
    column = KINDS[path.stem]
    aliases: dict[str, str] = {}
    with path.open(encoding="utf-8-sig", newline="") as file:
        for row in csv.DictReader(file):
            alias = _clean(row["alias"])
            key = row[f"{column}_key"].strip()
            if not alias or not key:
                continue
            if aliases.get(alias, key) != key:
                raise ValueError(f"alias {alias!r} trỏ tới hai key: {aliases[alias]} và {key}")
            aliases[alias] = key
    return aliases


def _clean(text: str) -> str:
    return re.sub(r"\s+", " ", unicodedata.normalize("NFC", text or "")).strip().lower()


class AliasMatcher:
    def __init__(self, aliases: dict[str, str]) -> None:
        self._keys = dict(aliases)
        ordered = sorted(self._keys, key=len, reverse=True)
        body = "|".join(re.escape(alias).replace(r"\ ", r"\s+") for alias in ordered)
        self._pattern = re.compile(rf"(?<!\w)(?:{body})(?!\w)") if ordered else None

    def match(self, text: str | None) -> list[str]:
        """Các key xuất hiện trong văn bản, đã bỏ trùng và sắp xếp để kết quả ổn định giữa các lần chạy."""
        if not text or self._pattern is None:
            return []
        lowered = _clean(text)
        return sorted({self._keys[re.sub(r"\s+", " ", hit)] for hit in self._pattern.findall(lowered)})
