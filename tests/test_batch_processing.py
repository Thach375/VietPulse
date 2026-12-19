import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402

from common.envelope import make_envelope  # noqa: E402
from jobs import batch  # noqa: E402

REFERENCE = str(Path(__file__).resolve().parents[1] / "reference")
DAY = datetime(2026, 12, 1, 3, 0, tzinfo=UTC)  # 10:00 giờ Việt Nam ngày 01/12


def session():
    return (
        SparkSession.builder.master("local[2]")
        .appName("test-batch")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def article(number, title, body, event=DAY):
    return make_envelope(
        "news_article",
        f"vnexpress:{number}",
        event,
        {"site": "vnexpress", "article_id": str(number), "title": title, "summary": "", "body": body},
    )


def comment(number, article_id, content, event=DAY):
    return make_envelope(
        "news_comment",
        f"vnexpress:c{number}",
        event,
        {"site": "vnexpress", "comment_id": f"c{number}", "article_id": str(article_id), "content": content},
    )


def raw_rows():
    rows = []
    topics = {"raw.news.articles": 0, "raw.news.comments": 0, "raw.forum.posts": 0, "raw.backfill": 0}

    def add(record, topic=None):
        topic = topic or {"news_article": "raw.news.articles", "news_comment": "raw.news.comments"}.get(
            record["source"], "raw.forum.posts"
        )
        topics[topic] += 1
        value = record if isinstance(record, str) else json.dumps(record, ensure_ascii=False)
        rows.append((value, topic, 0, topics[topic], DAY + timedelta(hours=1)))

    add(
        article(1, "Giá vàng SJC tăng mạnh tại Hà Nội", "Giá vàng miếng SJC tăng, người dân Hà Nội xếp hàng.")
    )
    add(article(2, "Đội tuyển Việt Nam thắng", "HLV Kim Sang-sik khen cầu thủ, bóng đá Việt Nam vui."))
    add(article(3, "Kẹt xe ở TP.HCM", "Ùn tắc giao thông kéo dài tại TP.HCM vì mưa lớn."), "raw.backfill")
    for number in range(6):
        add(comment(number, 1, "Giá này tệ quá, thất vọng thật sự"))
    add(comment(10, 2, "Tuyệt vời, rất hài lòng với đội tuyển"))
    add(comment(11, 3, "Đường này kẹt xe hoài, chán"))
    # Bản sửa của bình luận 0 đến sau: chỉ giữ bản có ingest_time mới nhất.
    later = comment(0, 1, "Giá vàng tăng thì tốt cho người có vàng")
    later["ingest_time"] = "2099-01-01T00:00:00Z"
    add(later)
    add(
        make_envelope(
            "voz_post",
            "voz:900",
            DAY,
            {
                "site": "voz",
                "post_id": "900",
                "thread_id": "77",
                "thread_title": "Giá vàng",
                "content": "Mua vàng SJC đi, tốt lắm",
            },
        )
    )
    # 18:30 UTC là 01:30 sáng hôm sau theo giờ Việt Nam.
    add(
        article(
            4,
            "Bộ Y tế cảnh báo dịch bệnh",
            "Bệnh viện Hà Nội quá tải.",
            datetime(2026, 12, 1, 18, 30, tzinfo=UTC),
        )
    )
    add("{broken", "raw.news.comments")
    add({**article(5, "Bài replay", "không được vào clean"), "record_id": "replay:1"})
    add(article(6, "Sau mốc T", "không được vào clean", datetime(2026, 12, 9, tzinfo=UTC)))
    return rows


@pytest.fixture(scope="module")
def pipeline(tmp_path_factory):
    root = tmp_path_factory.mktemp("vp") / "data"
    spark = session()
    spark.createDataFrame(
        raw_rows(), "raw_value string, topic string, partition int, offset long, kafka_timestamp timestamp"
    ).write.parquet(str(root / "raw"))
    common = [
        "--root", str(root), "--run-id", "test-run", "--through-date", "2026-12-05",
        "--reference-dir", REFERENCE, "--skip-run-log", "--lda-k", "2", "--lda-min-df", "1",
    ]  # fmt: skip
    session()
    batch.main(["clean", *common])
    first_scores = session().read.parquet(str(root / "scores")).count()
    batch.main(["clean", *common])
    spark = session()
    second_scores = spark.read.parquet(str(root / "scores")).count()
    batch.main(["analytics", *common])
    spark = session()
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    yield spark, root, first_scores, second_scores
    spark.stop()


def table(spark, root, name):
    return spark.read.parquet(str(root / name))


def test_clean_applies_contract_rules(pipeline):
    spark, root, _, _ = pipeline
    clean = {row.document_id: row for row in table(spark, root, "clean/documents").collect()}
    assert "news_article:replay:1" not in clean
    assert "news_article:vnexpress:6" not in clean  # sau T
    assert "news_article:vnexpress:3" in clean  # đến từ raw.backfill
    assert len(clean) == 13
    assert clean["news_comment:vnexpress:c0"].content.startswith("Giá vàng tăng thì tốt")
    assert clean["news_article:vnexpress:4"].event_date == "2026-12-02"
    assert clean["news_article:vnexpress:1"].article_key == "vnexpress:1"
    assert {row.model for row in clean.values()} == {"rules-v1"}


def test_scores_are_reused_on_rerun(pipeline):
    _, _, first, second = pipeline
    assert first == second == 13


def test_topics_entities_and_comment_inheritance(pipeline):
    spark, root, _, _ = pipeline
    scores = {row.document_id: row for row in table(spark, root, "curated/doc_scores").collect()}
    assert "gia_vang" in scores["news_article:vnexpress:1"].topics
    assert {"ha_noi", "sjc"} <= set(scores["news_article:vnexpress:1"].entities)
    assert {"kim_sang_sik", "tuyen_viet_nam"} <= set(scores["news_article:vnexpress:2"].entities)
    # Bình luận không nhắc giá vàng vẫn mang chủ đề của bài báo cha; thực thể thì không kế thừa.
    child = scores["news_comment:vnexpress:c3"]
    assert "gia_vang" in child.topics and child.entities == []
    assert "giao_thong" in scores["news_comment:vnexpress:c11"].topics
    assert all(row.lda_key and row.lda_key.startswith("lda_") for row in scores.values())


def test_daily_views_follow_contract(pipeline):
    spark, root, _, _ = pipeline
    daily = {(r.date, r.source, r.site): r for r in table(spark, root, "curated/daily_source").collect()}
    assert daily["2026-12-01", "news_comment", "vnexpress"].total == 8
    assert daily["2026-12-02", "news_article", "vnexpress"].total == 1
    assert isinstance(daily["2026-12-01", "news_comment", "vnexpress"].date, str)
    gap = {r.topic_key: r for r in table(spark, root, "curated/daily_gap").collect()}
    assert set(gap) == {"gia_vang"}  # chỉ chủ đề có >= 1 bài báo và >= 5 tài liệu dư luận
    row = gap["gia_vang"]
    assert row.n_articles == 1 and row.n_comments == 6 and row.n_voz == 1
    assert row.gap == pytest.approx(row.public_score - row.press_score)
    dims = {r.dim for r in table(spark, root, "curated/daily_topic").collect()}
    assert dims == {"topic", "entity", "lda"}
    assert table(spark, root, "curated/lda_topics").count() == 2


def test_entity_graph_and_pagerank(pipeline):
    spark, root, _, _ = pipeline
    edges = {(r.date, r.src, r.dst): r.weight for r in table(spark, root, "curated/entity_graph").collect()}
    assert edges["2026-12-01", "ha_noi", "sjc"] == 1
    assert all(src < dst for _, src, dst in edges)
    ranks = {(r.date, r.entity_key): r for r in table(spark, root, "curated/entity_rank").collect()}
    rank = ranks["2026-12-01", "sjc"]
    assert rank.pagerank > 0 and rank.degree >= 1 and rank.mentions >= 2
    assert rank.entity_type == "org" and ranks["2026-12-01", "ha_noi"].entity_type == "place"
    assert sorted(r.rank_in_day for (day, _), r in ranks.items() if day == "2026-12-01") == [1, 2, 3, 4]
    one_day = [r.pagerank for (day, _), r in ranks.items() if day == "2026-12-01"]
    assert sum(one_day) == pytest.approx(len(one_day), rel=1e-3)


def test_publish_boundary_is_vietnam_midnight():
    assert batch.publish_boundary(date(2026, 12, 10)) == datetime(2026, 12, 10, 17, tzinfo=UTC)


def test_serving_documents_use_contract_ids():
    document = batch.serving_document(
        {"date": "2026-12-01", "source": "news_comment", "dim": "topic", "key": "gia_vang", "total": 3},
        ("date", "source", "dim", "key"),
        "run-1",
    )
    assert document["_id"] == "2026-12-01|news_comment|topic|gia_vang"
    assert document["run_id"] == "run-1"


def test_reference_approval_digest_covers_exact_candidate_contents():
    first = [{"term": "báo", "count": 3}, {"term": "tin", "count": 2}]
    assert batch.reference_digest(first) == batch.reference_digest(list(reversed(first)))
    assert batch.reference_digest(first) != batch.reference_digest([{"term": "báo", "count": 4}])


def test_cleanup_error_never_advances_publish_boundary():
    client = MagicMock()
    database = client.__getitem__.return_value
    database.meta.find_one.return_value = None
    database.rt_window.delete_many.side_effect = OSError("cleanup failed")
    with pytest.raises(OSError, match="cleanup failed"):
        batch.commit_daily(client, [], datetime.now(UTC), "failed-run")
    database.meta.replace_one.assert_not_called()


def test_publish_never_moves_boundary_backwards():
    client = MagicMock()
    database = client.__getitem__.return_value
    database.meta.find_one.return_value = {"T": datetime(2026, 12, 10, 17)}
    with pytest.raises(ValueError, match="backwards"):
        batch.commit_daily(client, [], datetime(2026, 12, 9, 17, tzinfo=UTC), "late-run")
    database.meta.replace_one.assert_not_called()


def test_bucketed_article_comment_join_needs_no_shuffle(pipeline, tmp_path):
    spark, root, _, _ = pipeline
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    try:
        clean = table(spark, root, "clean/documents")
        batch.write_source_tables(spark, clean, str(tmp_path / "bucketed"))
        assert spark.catalog.tableExists("vietpulse.clean_articles")
        joined = spark.table("vietpulse.clean_comments").join(
            spark.table("vietpulse.clean_articles"), "article_key"
        )
        plan = joined._jdf.queryExecution().executedPlan().toString()
        assert "SortMergeJoin" in plan
        assert "Exchange hashpartitioning(article_key" not in plan
        assert joined.count() == 8
    finally:
        spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")


@pytest.mark.parametrize("partitioned", [True, False])
def test_register_table_repairs_only_partitioned_tables(partitioned):
    spark = MagicMock()
    batch.register_table(spark, "curated_x", "/data/x", "/data", partitioned=partitioned)
    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert any(statement.startswith("MSCK REPAIR") for statement in statements) is partitioned


def test_publish_keeps_lda_topics_when_analytics_ran_separately():
    frames = {table: MagicMock() for table, _ in batch.SERVING.values()}
    for frame in frames.values():
        frame.toLocalIterator.return_value = []
    row = MagicMock()
    row.asDict.return_value = {"model_run": "analytics-run", "lda_topic": 0, "top_terms": ["a"]}
    row.__getitem__.side_effect = lambda key: row.asDict.return_value[key]
    frames["lda_topics"] = MagicMock()
    frames["lda_topics"].collect.return_value = [row]
    database = MagicMock()
    batch.publish_views(database, frames, ["2026-12-05"], "publish-run")
    database.batch_lda_topics.delete_many.assert_called_once_with({"model_run": {"$ne": "analytics-run"}})


def test_lda_terms_keep_vietnamese_words_whole():
    texts = ["đường phố ùn tắc"] * 4 + ["giá vàng tăng mạnh"] * 4
    documents = session().createDataFrame(
        [(str(index), text) for index, text in enumerate(texts)], "document_id string, normalized_text string"
    )
    _, topics = batch.lda_topics(documents, k=2, max_docs=100, min_df=1)
    words = {word for topic in topics for term in topic["top_terms"] for word in term.split()}
    assert words and words <= set(" ".join(texts).split())
