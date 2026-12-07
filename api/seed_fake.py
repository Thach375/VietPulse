"""Sinh dữ liệu giả đúng hợp đồng để làm và trình bày API, dashboard trước khi batch chạy thật.

    python -m api.seed_fake                # ghi database vietpulse_fake trên localhost:27017
    VP_MONGO_DB=vietpulse_fake uvicorn api.main:app --port 8000

Chỉ ghi vào database có tên kết thúc bằng _fake, không bao giờ chạm dữ liệu thật.
"""

import argparse
import random
from datetime import UTC, date, datetime, timedelta

from pymongo import MongoClient

from api.views import VN, vn_midnight

SITES = {
    "news_article": ["vnexpress", "tuoitre", "thanhnien"],
    "news_comment": ["vnexpress", "tuoitre"],
    "voz_post": ["voz"],
}
# key: (số tài liệu trung bình mỗi ngày, điểm báo chí, điểm dư luận)
TOPICS = {
    "giao_thong": (90, -0.25, -0.55),
    "bong_da": (80, 0.35, 0.20),
    "gia_vang": (60, 0.05, -0.30),
    "giao_duc": (55, 0.15, -0.20),
    "bat_dong_san": (45, 0.10, -0.60),
    "y_te": (40, 0.20, 0.05),
    "cong_nghe": (38, 0.40, 0.30),
    "thoi_tiet": (30, -0.35, -0.30),
}
ENTITIES = ["ha_noi", "tp_hcm", "bo_cong_an", "bo_y_te", "tuyen_viet_nam", "evn", "vinfast", "da_nang"]


def counts(rng: random.Random, total: int, score: float) -> dict:
    """Chia nhãn sao cho score_sum khớp gần đúng với điểm trung bình."""
    score = max(-0.9, min(0.9, score + rng.uniform(-0.08, 0.08)))
    neutral = round(total * rng.uniform(0.25, 0.4))
    positive = round((total - neutral) * (1 + score) / 2)
    return {
        "total": total,
        "positive": positive,
        "neutral": neutral,
        "negative": total - neutral - positive,
        "score_sum": total * score,
    }


def generate(today: date, now: datetime, days: int = 21, seed: int = 7) -> dict[str, list[dict]]:
    rng = random.Random(seed)
    run_id = f"{vn_midnight(today).astimezone(UTC):%Y%m%dT%H%M%SZ}"
    t = vn_midnight(today).astimezone(UTC)
    data: dict[str, list[dict]] = {
        name: []
        for name in (
            "rt_window batch_daily batch_topic_daily batch_gap_daily batch_lda_topics"
            " batch_entity_graph batch_entity_rank batch_runs meta"
        ).split()
    }
    for offset in range(days, 0, -1):
        day = (today - timedelta(days=offset)).isoformat()
        for source, sites in SITES.items():
            for site in sites:
                volume = {"news_article": 60, "news_comment": 260, "voz_post": 180}[source]
                row = counts(rng, rng.randint(volume * 3 // 4, volume * 5 // 4), rng.uniform(-0.3, 0.2))
                data["batch_daily"].append(
                    {
                        "_id": f"{day}|{source}|{site}",
                        "date": day,
                        "source": source,
                        "site": site,
                        **row,
                        "model": "phobert-v1",
                        "run_id": run_id,
                    }
                )
        dims = [("topic", key, *value) for key, value in TOPICS.items()]
        dims += [("entity", key, rng.randint(10, 50), 0.0, -0.1) for key in ENTITIES]
        dims += [("lda", f"lda_{n}", rng.randint(10, 60), 0.0, -0.1) for n in range(20)]
        for dim, key, volume, press, public in dims:
            for source, share in (("news_article", 0.15), ("news_comment", 0.5), ("voz_post", 0.35)):
                total = max(1, round(volume * share * rng.uniform(0.5, 1.6)))
                data["batch_topic_daily"].append(
                    {
                        "_id": f"{day}|{source}|{dim}|{key}",
                        "date": day,
                        "source": source,
                        "dim": dim,
                        "key": key,
                        **counts(rng, total, press if source == "news_article" else public),
                        "run_id": run_id,
                    }
                )
        for key, (volume, press, public) in TOPICS.items():
            press_score = press + rng.uniform(-0.1, 0.1)
            comment_score, voz_score = (public + rng.uniform(-0.15, 0.1) for _ in range(2))
            n_comments, n_voz = round(volume * 0.5), round(volume * 0.35)
            public_score = (comment_score * n_comments + voz_score * n_voz) / (n_comments + n_voz)
            data["batch_gap_daily"].append(
                {
                    "_id": f"{day}|{key}",
                    "date": day,
                    "topic_key": key,
                    "press_score": press_score,
                    "comment_score": comment_score,
                    "voz_score": voz_score,
                    "public_score": public_score,
                    "gap": public_score - press_score,
                    "n_articles": round(volume * 0.15),
                    "n_comments": n_comments,
                    "n_voz": n_voz,
                    "run_id": run_id,
                }
            )
        for index, src in enumerate(ENTITIES):
            data["batch_entity_rank"].append(
                {
                    "_id": f"{day}|{src}",
                    "date": day,
                    "entity_key": src,
                    "pagerank": rng.uniform(0.3, 2.5) / (1 + index * 0.2),
                    "degree": rng.randint(2, 7),
                    "mentions": rng.randint(10, 90),
                    "run_id": run_id,
                }
            )
            for dst in ENTITIES[index + 1 :]:
                if rng.random() < 0.4:
                    first, second = sorted((src, dst))
                    data["batch_entity_graph"].append(
                        {
                            "_id": f"{day}|{first}|{second}",
                            "date": day,
                            "src": first,
                            "dst": second,
                            "weight": rng.randint(1, 12),
                            "run_id": run_id,
                        }
                    )
    for number in range(20):
        data["batch_lda_topics"].append(
            {
                "_id": f"lda_{number}",
                "lda_topic": number,
                "top_terms": [f"từ_{number}_{n}" for n in range(10)],
                "model_run": run_id,
            }
        )
    window = t
    while window + timedelta(minutes=5) <= now:
        for source, sites in SITES.items():
            for site in sites:
                total = rng.choice((0, 0, 0, 1, 1, 2))
                if total:
                    data["rt_window"].append(
                        {
                            "_id": f"{window.isoformat()}|{source}|{site}",
                            "window_start": window,
                            "window_end": window + timedelta(minutes=5),
                            "source": source,
                            "site": site,
                            **counts(rng, total, rng.uniform(-0.4, 0.3)),
                            "batch_id": 1,
                        }
                    )
        window += timedelta(minutes=5)
    data["batch_runs"].append(
        {
            "_id": f"{run_id}|publish",
            "run_id": run_id,
            "job": "publish",
            "started_at": t,
            "finished_at": t + timedelta(minutes=20),
            "status": "ok",
            "counts": {},
        }
    )
    data["meta"].append({"_id": "T", "T": t, "run_id": run_id, "finished_at": t + timedelta(minutes=20)})
    return data


def seed(database, data: dict[str, list[dict]]) -> None:
    if not database.name.endswith("_fake"):
        raise ValueError("Chỉ được ghi dữ liệu giả vào database có tên kết thúc bằng _fake")
    for name, documents in data.items():
        database[name].delete_many({})
        if documents:
            database[name].insert_many(documents)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017/?directConnection=true")
    parser.add_argument("--database", default="vietpulse_fake")
    args = parser.parse_args()
    now = datetime.now(VN)
    data = generate(now.date(), now)
    with MongoClient(args.mongo_uri, serverSelectionTimeoutMS=5000) as client:
        seed(client[args.database], data)
    print(args.database, {name: len(documents) for name, documents in data.items()})


if __name__ == "__main__":
    main()
