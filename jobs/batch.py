"""Batch layer: clean → analytics → publish, theo contracts/batch-serving.md.

- clean: đọc toàn bộ /raw (kể cả raw.backfill), kiểm envelope bằng luật chung, bỏ replay và bản trùng,
  chấm PhoBERT (bản chuẩn `phobert-v1`), ghi /clean. Điểm được lưu đệm theo nội dung trong /scores nên
  lần chạy sau chỉ chấm tài liệu mới hoặc đã đổi nội dung.
- analytics: gắn chủ đề/thực thể theo reference/, bình luận kế thừa chủ đề bài báo qua join trên bảng
  bucket theo article_key, LDA (MLlib), tổng hợp theo ngày, khoảng cách báo chí và dư luận, đồ thị thực
  thể và PageRank (viết bằng DataFrame, thay cho GraphFrames), ghi /curated.
- publish: ghi đè vp-docs bằng bản chuẩn, ghi các view batch vào MongoDB, rồi trong một transaction ghi
  batch_daily, dời mốc T và xóa rt_window đã được batch phủ.

Ngày (`event_date`, `date`) là ngày theo giờ Việt Nam; mốc T là 00:00 giờ Việt Nam ngay sau ngày cuối.
https://www.mongodb.com/docs/languages/python/pymongo-driver/current/crud/transactions/
"""

import argparse
import csv
import hashlib
import json
import re
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

from pymongo import MongoClient, ReplaceOne, WriteConcern
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.sentiment import BATCH_MODEL, RULES_MODEL, score_document
from common.spark_processing import parse_kafka_records
from common.tagging import AliasMatcher, load_aliases
from common.text_processing import normalize_text
from jobs.es_http import bulk_index_partition, request_json

VN = timezone(timedelta(hours=7))
VN_ZONE = "Asia/Ho_Chi_Minh"
COUNTS = ("total", "positive", "neutral", "negative", "score_sum")
GRAPH_DAYS = 7
PAGERANK_ITERATIONS = 15
MONGO_CHUNK = 1000
SCORES_REPLICATION = 2
SCORE_TYPE = T.StructType(
    [
        T.StructField("label", T.StringType()),
        T.StructField("score", T.DoubleType()),
        T.StructField("p_pos", T.DoubleType()),
        T.StructField("p_neu", T.DoubleType()),
        T.StructField("p_neg", T.DoubleType()),
        T.StructField("model", T.StringType()),
    ]
)
# Từ rất phổ biến (theo âm tiết) không mang chủ đề; bỏ trước khi đưa vào LDA.
VI_STOPWORDS = sorted(
    set(
        """và của là có được cho các những với trong không một này đã người khi đến từ để theo về cũng như
        thì ra lại nhiều đó sẽ còn bị trên tại vào năm ngày sau hơn nhưng nên đang rất mà phải cùng đi làm
        nói biết việc nếu hay vì hoặc nhất rồi chỉ mới gì ai nào tôi bạn anh chị em họ chúng ta mình ông bà
        thể số so qua trước đây điều giờ lên xuống thêm vẫn luôn đều quá tháng lúc chưa bởi do vậy thế cả
        mỗi khác hết bao vừa đầu muốn cần thấy nhau tới ở kia ấy đấy nhé nhỉ à ạ ơi thôi chứ sao
        cái con chiếc tuy dù mặc nữa cách khoảng gần xa phía nhằm đối the and
        ảnh video clip nguồn tin bài báo trang https www com vn html""".split()
    )
)


def vn_date(column) -> F.Column:
    return F.date_format(F.from_utc_timestamp(column, VN_ZONE), "yyyy-MM-dd")


def publish_boundary(through_date: date) -> datetime:
    """Mốc T: 00:00 giờ Việt Nam của ngày sau ngày cuối được xử lý, đổi sang UTC."""
    following = through_date + timedelta(days=1)
    return datetime(following.year, following.month, following.day, tzinfo=VN).astimezone(UTC)


# ---------- clean ----------


def parse_raw(raw: DataFrame) -> DataFrame:
    kafka = raw.selectExpr(
        "raw_value AS value", "topic", "partition", "offset", "kafka_timestamp AS timestamp"
    )
    return parse_kafka_records(kafka, allow_backfill=True)


def clean_records(raw: DataFrame, boundary: datetime) -> DataFrame:
    """Bản ghi hợp lệ trước T, đã bỏ replay và giữ bản mới nhất của mỗi document_id (contracts mục 4)."""
    parsed = parse_raw(raw)
    valid = parsed.filter(
        F.col("error").isNull()
        & (F.col("event_time") < F.lit(boundary))
        & ~F.col("envelope.record_id").startswith("replay:")
    )
    latest = Window.partitionBy("envelope.source", "envelope.record_id").orderBy(
        F.col("ingest_time").desc(),
        F.col("kafka_timestamp").desc(),
        F.col("partition").desc(),
        F.col("offset").desc(),
    )
    valid = valid.withColumn("_rank", F.row_number().over(latest)).filter(F.col("_rank") == 1)
    payload = F.col("envelope.payload")
    source = F.col("envelope.source")
    is_article = source == "news_article"
    text = (
        F.when(is_article, F.concat_ws("\n", payload["title"], payload["summary"], payload["body"]))
        .when(source == "voz_post", F.concat_ws("\n", payload["thread_title"], payload["content"]))
        .otherwise(F.coalesce(payload["content"], F.lit("")))
    )
    fields = (
        "site",
        "url",
        "category",
        "title",
        "summary",
        "body",
        "content",
        "article_id",
        "comment_id",
        "parent_id",
        "thread_id",
        "thread_title",
        "post_id",
        "author_hash",
    )
    normalize = F.udf(normalize_text, T.StringType())
    return valid.select(
        F.concat_ws(":", source, "envelope.record_id").alias("document_id"),
        source.alias("source"),
        F.col("envelope.record_id").alias("record_id"),
        "event_time",
        "ingest_time",
        F.col("envelope.schema_version").alias("schema_version"),
        F.get_json_object("raw_value", "$.payload").alias("payload_json"),
        *[payload[name].alias(name) for name in fields],
        F.coalesce(F.expr("try_cast(envelope.payload['likes'] AS INT)"), F.lit(0)).alias("likes"),
        F.when(
            source.isin("news_article", "news_comment"),
            F.concat_ws(":", payload["site"], payload["article_id"]),
        ).alias("article_key"),
        normalize(text).alias("normalized_text"),
        # Văn bản đem chấm: bài báo cả title + summary + body (cắt đoạn), còn lại chỉ content.
        F.when(is_article, text).otherwise(F.coalesce(payload["content"], F.lit(""))).alias("score_text"),
        vn_date("event_time").alias("event_date"),
    )


def clean_counts(raw: DataFrame, documents: DataFrame, boundary: datetime) -> dict:
    parsed = parse_raw(raw).cache()
    before = parsed.filter(F.col("event_time").isNull() | (F.col("event_time") < F.lit(boundary)))
    valid = before.filter(F.col("error").isNull())
    replay = valid.filter(F.col("envelope.record_id").startswith("replay:")).count()
    kept = valid.count() - replay
    by_source = {row["source"]: row["count"] for row in documents.groupBy("source").count().collect()}
    counts = {
        "raw": before.count(),
        "invalid": before.filter(F.col("error").isNotNull()).count(),
        "replay": replay,
        "duplicates": kept - sum(by_source.values()),
        **by_source,
    }
    parsed.unpersist()
    return counts


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark.sparkContext._jvm
    hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
    return hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration()).exists(hadoop_path)


def raise_replication(spark: SparkSession, path: str, replication: int) -> int:
    """Nâng số bản sao của các file còn thiếu. NameNode chép bản thứ hai ở nền, job không phải chờ mạng."""
    hadoop_path = spark.sparkContext._jvm.org.apache.hadoop.fs.Path(path)
    filesystem = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    files = filesystem.listFiles(hadoop_path, True)
    raised = 0
    while files.hasNext():
        status = files.next()
        if status.getReplication() < replication:
            filesystem.setReplication(status.getPath(), replication)
            raised += 1
    return raised


def score_documents(spark: SparkSession, documents: DataFrame, scores_path: str, model_dir: str) -> DataFrame:
    """Chấm sentiment, dùng lại điểm đã lưu cho tài liệu có cùng id, nội dung và model."""
    model = BATCH_MODEL if model_dir else RULES_MODEL
    keyed = documents.withColumn(
        "score_key",
        F.sha2(F.concat_ws("\u0001", "document_id", F.coalesce("score_text", F.lit("")), F.lit(model)), 256),
    )
    pending = keyed.select("score_key", "source", "score_text")
    # _SUCCESS chỉ có sau một lần ghi trọn; thư mục rỗng hoặc dở dang thì đọc Parquet sẽ lỗi.
    if path_exists(spark, f"{scores_path}/_SUCCESS"):
        pending = pending.join(spark.read.parquet(scores_path).select("score_key"), "score_key", "left_anti")
    scorer = F.udf(
        lambda text, source: score_document(text, model_dir, long_text=source == "news_article"), SCORE_TYPE
    )
    # Append không đọc lại chính các file đang ghi; điểm cũ được giữ cho lần chạy sau.
    pending.dropDuplicates(["score_key"]).select(
        "score_key", scorer("score_text", "source").alias("s")
    ).select("score_key", "s.*").write.mode("append").parquet(scores_path)
    raise_replication(spark, scores_path, SCORES_REPLICATION)
    scores = spark.read.parquet(scores_path).dropDuplicates(["score_key"])
    return keyed.join(scores, "score_key").drop("score_key", "score_text")


def ensure_database(spark: SparkSession, root: str) -> None:
    spark.sql(f"CREATE DATABASE IF NOT EXISTS vietpulse LOCATION '{root}/curated/.catalog'")


def register_table(spark: SparkSession, name: str, path: str, root: str, partitioned: bool = True) -> None:
    ensure_database(spark, root)
    spark.sql(f"CREATE TABLE IF NOT EXISTS vietpulse.{name} USING PARQUET LOCATION '{path}'")
    # MSCK chỉ chạy được trên bảng có partition (lda_topics thì không).
    if partitioned:
        spark.sql(f"MSCK REPAIR TABLE vietpulse.{name} SYNC PARTITIONS")


ARTICLE_COLUMNS = ("document_id", "site", "article_id", "article_key", "url", "category", "title", "summary")
COMMENT_COLUMNS = ("document_id", "site", "comment_id", "article_id", "article_key", "parent_id", "content")
FORUM_COLUMNS = ("document_id", "site", "post_id", "thread_id", "thread_title", "url", "content")
SHARED_COLUMNS = (
    "normalized_text",
    "author_hash",
    "event_time",
    "ingest_time",
    "label",
    "score",
    "event_date",
)


def write_source_tables(spark: SparkSession, clean: DataFrame, root: str) -> None:
    """Bảng theo nguồn của contracts mục 4. Bài báo và bình luận bucket theo article_key (cần saveAsTable)
    để analytics join bình luận với bài báo mà không phải shuffle."""
    ensure_database(spark, root)
    tables = (
        ("clean_articles", "news_article", (*ARTICLE_COLUMNS, "body"), True),
        ("clean_comments", "news_comment", (*COMMENT_COLUMNS, "likes"), True),
        ("clean_forum_posts", "voz_post", FORUM_COLUMNS, False),
    )
    for table, source, columns, bucketed in tables:
        rows = clean.filter(F.col("source") == source).select(*dict.fromkeys((*columns, *SHARED_COLUMNS)))
        if bucketed:
            # Cùng hàm băm với bucket: mỗi task giữ đúng một bucket, mỗi (ngày, bucket) chỉ một file.
            rows = rows.repartition(16, "article_key")
        writer = (
            rows.write.mode("overwrite")
            .partitionBy("event_date")
            .option("path", f"{root}/clean/{table.removeprefix('clean_')}")
        )
        if bucketed:
            writer = writer.bucketBy(16, "article_key").sortBy("article_key")
        writer.format("parquet").saveAsTable(f"vietpulse.{table}")


# ---------- analytics ----------


def tag_documents(spark: SparkSession, clean: DataFrame, reference_dir: str) -> DataFrame:
    """Thêm topics và entities. Bình luận lấy thêm chủ đề của bài báo cha (contracts mục 6)."""
    topics = AliasMatcher(load_aliases(Path(reference_dir) / "topics.csv"))
    entities = AliasMatcher(load_aliases(Path(reference_dir) / "entities.csv"))
    strings = T.ArrayType(T.StringType())
    topic_udf = F.udf(topics.match, strings)
    entity_udf = F.udf(entities.match, strings)
    tagged = clean.withColumns(
        {"own_topics": topic_udf("normalized_text"), "entities": entity_udf("normalized_text")}
    )
    if spark.catalog.tableExists("vietpulse.clean_articles"):
        articles = spark.table("vietpulse.clean_articles")
        comments = spark.table("vietpulse.clean_comments")
    else:
        articles = clean.filter(F.col("source") == "news_article")
        comments = clean.filter(F.col("source") == "news_comment")
    # Hai bảng bucket cùng 16 bucket theo article_key: sort-merge join không cần Exchange.
    parents = (
        comments.select("document_id", "article_key")
        .join(articles.select("article_key", F.col("normalized_text").alias("article_text")), "article_key")
        .select("document_id", topic_udf("article_text").alias("parent_topics"))
        .groupBy("document_id")
        .agg(F.array_distinct(F.flatten(F.collect_list("parent_topics"))).alias("parent_topics"))
    )
    return (
        tagged.join(parents, "document_id", "left")
        .withColumn(
            "topics",
            F.array_sort(
                F.array_distinct(F.concat("own_topics", F.coalesce("parent_topics", F.array().cast(strings))))
            ),
        )
        .drop("own_topics", "parent_topics")
    )


def lda_topics(documents: DataFrame, k: int, max_docs: int, min_df: int, seed: int = 7):
    """LDA của MLlib trên âm tiết và cặp âm tiết. Trả về (bảng document_id → lda_key, danh sách chủ đề).

    Dữ liệu quá ít để có k chủ đề thì bỏ qua LDA, các view khác vẫn chạy.
    """
    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import LDA
    from pyspark.ml.feature import CountVectorizer, NGram, RegexTokenizer, StopWordsRemover
    from pyspark.ml.functions import vector_to_array

    texts = documents.select("document_id", "normalized_text").filter(F.length("normalized_text") > 0)
    total = texts.count()
    if total < 2 * k:
        return None, []
    features = Pipeline(
        stages=[
            # (?U): \w của Java mặc định chỉ là chữ ASCII, sẽ xé "không" thành "kh" và "ng".
            RegexTokenizer(
                inputCol="normalized_text", outputCol="raw_tokens", pattern=r"(?U)[^\w]+", minTokenLength=2
            ),
            StopWordsRemover(inputCol="raw_tokens", outputCol="tokens", stopWords=VI_STOPWORDS),
            NGram(n=2, inputCol="tokens", outputCol="bigrams"),
        ]
    ).fit(texts)
    tokens = features.transform(texts).select("document_id", F.concat("tokens", "bigrams").alias("terms"))
    tokens = (
        tokens.withColumn("terms", F.filter("terms", lambda term: ~term.rlike(r"^[\d\s]+$")))
        .filter(F.size("terms") > 0)
        .cache()
    )
    vectorizer = CountVectorizer(
        inputCol="terms", outputCol="features", vocabSize=5000, minDF=float(min_df), maxDF=0.5
    ).fit(tokens.sample(fraction=min(1.0, max_docs / total), seed=seed) if total > max_docs else tokens)
    if len(vectorizer.vocabulary) < k:
        tokens.unpersist()
        return None, []
    vectors = vectorizer.transform(tokens)
    training = vectors.sample(fraction=min(1.0, max_docs / total), seed=seed) if total > max_docs else vectors
    model = LDA(k=k, maxIter=20, optimizer="online", seed=seed).fit(training)
    vocabulary = vectorizer.vocabulary
    topics = [
        {"lda_topic": int(row["topic"]), "top_terms": [vocabulary[index] for index in row["termIndices"]]}
        for row in model.describeTopics(10).collect()
    ]
    distribution = vector_to_array("topicDistribution")
    assigned = model.transform(vectors).select(
        "document_id",
        F.concat(
            F.lit("lda_"),
            (F.array_position(distribution, F.array_max(distribution)) - 1).cast("string"),
        ).alias("lda_key"),
    )
    return assigned, topics


def count_columns(score: str = "score") -> list:
    return [
        F.count("*").alias("total"),
        *[
            F.sum(F.when(F.col("label") == label, 1).otherwise(0)).cast("long").alias(label)
            for label in ("positive", "neutral", "negative")
        ],
        F.sum(score).cast("double").alias("score_sum"),
    ]


def daily_source(scores: DataFrame) -> DataFrame:
    return scores.groupBy(F.col("event_date").alias("date"), "source", "site").agg(
        *count_columns(), F.max("model").alias("model")
    )


def daily_topic(scores: DataFrame) -> DataFrame:
    base = scores.select("event_date", "source", "label", "score", "topics", "entities", "lda_key")
    dims = (
        base.select("*", F.lit("topic").alias("dim"), F.explode("topics").alias("key")),
        base.select("*", F.lit("entity").alias("dim"), F.explode("entities").alias("key")),
        base.filter(F.col("lda_key").isNotNull()).select(
            "*", F.lit("lda").alias("dim"), F.col("lda_key").alias("key")
        ),
    )
    unioned = dims[0].unionByName(dims[1]).unionByName(dims[2])
    return unioned.groupBy(F.col("event_date").alias("date"), "source", "dim", "key").agg(*count_columns())


def daily_gap(scores: DataFrame) -> DataFrame:
    """Khoảng cách báo chí và dư luận theo chủ đề và ngày (contracts mục 6).

    Pivot theo nhóm nguồn cho ra một dòng mỗi (ngày, chủ đề) với điểm và số tài liệu của từng nhóm.
    """
    source = F.col("source")
    group = (
        F.when(source == "news_article", "press")
        .when(source == "news_comment", "comment")
        .when(source == "voz_post", "voz")
    )
    pivoted = (
        scores.select(
            F.col("event_date").alias("date"),
            F.explode("topics").alias("topic_key"),
            "score",
            group.alias("group"),
        )
        .groupBy("date", "topic_key")
        .pivot("group", ["press", "comment", "voz"])
        .agg(F.avg("score").alias("score"), F.count("score").alias("n"))
    )
    counts = {name: F.coalesce(f"{name}_n", F.lit(0)).cast("long") for name in ("press", "comment", "voz")}
    public_n = counts["comment"] + counts["voz"]
    public_sum = F.coalesce(F.col("comment_score") * counts["comment"], F.lit(0.0)) + F.coalesce(
        F.col("voz_score") * counts["voz"], F.lit(0.0)
    )
    return (
        pivoted.select(
            "date",
            "topic_key",
            F.col("press_score"),
            F.col("comment_score"),
            F.col("voz_score"),
            F.when(public_n > 0, public_sum / public_n).alias("public_score"),
            counts["press"].alias("n_articles"),
            counts["comment"].alias("n_comments"),
            counts["voz"].alias("n_voz"),
        )
        .filter((F.col("n_articles") >= 1) & (F.col("n_comments") + F.col("n_voz") >= 5))
        .withColumn("gap", F.col("public_score") - F.col("press_score"))
    )


def entity_edges(scores: DataFrame) -> DataFrame:
    """Cặp thực thể cùng xuất hiện trong một tài liệu; mảng entities đã sắp xếp nên src < dst."""
    pairs = F.expr(
        "flatten(transform(entities, (a, i) -> "
        "transform(slice(entities, i + 2, greatest(size(entities) - i - 1, 0)), "
        "b -> named_struct('src', a, 'dst', b))))"
    )
    return (
        scores.filter(F.size("entities") >= 2)
        .select(F.col("event_date").alias("date"), F.explode(pairs).alias("pair"))
        .groupBy("date", "pair.src", "pair.dst")
        .agg(F.count("*").alias("weight"))
    )


def entity_rank(
    scores: DataFrame, edges: DataFrame, entity_types: DataFrame, iterations: int = PAGERANK_ITERATIONS
) -> DataFrame:
    """PageRank có trọng số trên đồ thị 7 ngày tính tới mỗi ngày; mọi ngày được lặp cùng lúc.

    Cùng công thức với GraphFrames (reset 0.15, tổng hạng bằng số đỉnh), viết bằng join DataFrame để
    không phụ thuộc thư viện ngoài chưa chắc chạy với Spark 4.0.4.
    """
    days = edges.select(F.to_date("date").alias("day")).distinct()
    window = (
        days.join(
            edges.withColumn("edge_day", F.to_date("date")),
            F.col("edge_day").between(F.date_sub("day", GRAPH_DAYS - 1), F.col("day")),
        )
        .groupBy("day", "src", "dst")
        .agg(F.sum("weight").alias("weight"))
    )
    directed = window.unionByName(
        window.select("day", F.col("dst").alias("src"), F.col("src").alias("dst"), "weight")
    )
    shares = (
        directed.join(directed.groupBy("day", "src").agg(F.sum("weight").alias("out")), ["day", "src"])
        .select("day", "src", "dst", (F.col("weight") / F.col("out")).alias("share"))
        .cache()
    )
    nodes = directed.select("day", F.col("src").alias("node")).distinct().cache()
    ranks = nodes.withColumn("rank", F.lit(1.0))
    for step in range(iterations):
        contributions = (
            shares.join(ranks.withColumnRenamed("node", "src"), ["day", "src"])
            .groupBy("day", F.col("dst").alias("node"))
            .agg(F.sum(F.col("rank") * F.col("share")).alias("incoming"))
        )
        ranks = nodes.join(contributions, ["day", "node"], "left").select(
            "day", "node", (F.lit(0.15) + F.lit(0.85) * F.coalesce("incoming", F.lit(0.0))).alias("rank")
        )
        if step % 5 == 4:
            ranks = ranks.localCheckpoint()
    degree = directed.groupBy("day", F.col("src").alias("node")).agg(F.countDistinct("dst").alias("degree"))
    mentions = (
        scores.select(F.to_date("event_date").alias("day"), F.explode("entities").alias("node"))
        .groupBy("day", "node")
        .agg(F.count("*").alias("mentions"))
    )
    # Bảng loại thực thể chỉ vài chục dòng: broadcast để join không phải shuffle bảng hạng.
    typed = (
        ranks.join(degree, ["day", "node"])
        .join(mentions, ["day", "node"], "left")
        .join(F.broadcast(entity_types.withColumnRenamed("entity_key", "node")), "node", "left")
    )
    by_day = Window.partitionBy("day").orderBy(F.col("rank").desc(), F.col("node"))
    return typed.select(
        F.date_format("day", "yyyy-MM-dd").alias("date"),
        F.col("node").alias("entity_key"),
        "entity_type",
        F.col("rank").alias("pagerank"),
        F.row_number().over(by_day).alias("rank_in_day"),
        F.col("degree").cast("long"),
        F.coalesce("mentions", F.lit(0)).cast("long").alias("mentions"),
    )


def entity_types(spark: SparkSession, reference_dir: str) -> DataFrame:
    with (Path(reference_dir) / "entities.csv").open(encoding="utf-8-sig", newline="") as file:
        rows = sorted({(row["entity_key"], row["entity_type"]) for row in csv.DictReader(file)})
    return spark.createDataFrame(rows, "entity_key string, entity_type string")


def run_analytics(spark: SparkSession, clean: DataFrame, args, run_id: str) -> dict[str, DataFrame]:
    tagged = tag_documents(spark, clean, args.reference_dir).cache()
    assigned, lda = lda_topics(tagged, args.lda_k, args.lda_max_docs, args.lda_min_df)
    if assigned is None:
        tagged = tagged.withColumn("lda_key", F.lit(None).cast("string"))
    else:
        tagged = tagged.join(assigned, "document_id", "left")
    scores = tagged.select(
        "document_id",
        "source",
        "site",
        "article_key",
        "thread_id",
        "event_time",
        "event_date",
        "label",
        "score",
        "p_pos",
        "p_neu",
        "p_neg",
        "model",
        "topics",
        "entities",
        "lda_key",
    ).cache()
    edges = entity_edges(scores).cache()
    lda_rows = [(run_id, item["lda_topic"], item["top_terms"]) for item in lda]
    return {
        "doc_scores": scores,
        "daily_source": daily_source(scores),
        "daily_topic": daily_topic(scores),
        "daily_gap": daily_gap(scores),
        "lda_topics": spark.createDataFrame(
            lda_rows, "model_run string, lda_topic int, top_terms array<string>"
        ),
        "entity_graph": edges,
        "entity_rank": entity_rank(scores, edges, entity_types(spark, args.reference_dir)),
    }


# ---------- publish ----------


def mongo_client(uri, password_file):
    return MongoClient(
        uri,
        username="vietpulse",
        password=Path(password_file).read_text(),
        authSource="admin",
        serverSelectionTimeoutMS=10000,
    )


SERVING = {
    # collection: (bảng curated, các cột tạo _id)
    "batch_topic_daily": ("daily_topic", ("date", "source", "dim", "key")),
    "batch_gap_daily": ("daily_gap", ("date", "topic_key")),
    "batch_entity_graph": ("entity_graph", ("date", "src", "dst")),
    "batch_entity_rank": ("entity_rank", ("date", "entity_key")),
}


def serving_document(row: dict, key_columns, run_id: str) -> dict:
    document = {name: str(value) if isinstance(value, date) else value for name, value in row.items()}
    document["_id"] = "|".join(str(document[name]) for name in key_columns)
    document["run_id"] = run_id
    return document


def replace_all(collection, documents, session=None) -> int:
    written = 0
    chunk = []
    for document in documents:
        chunk.append(ReplaceOne({"_id": document["_id"]}, document, upsert=True))
        if len(chunk) >= MONGO_CHUNK:
            collection.bulk_write(chunk, ordered=False, session=session)
            written += len(chunk)
            chunk = []
    if chunk:
        collection.bulk_write(chunk, ordered=False, session=session)
        written += len(chunk)
    return written


def publish_views(database, frames: dict, dates: list[str], run_id: str) -> dict:
    """View chỉ có ở batch (chủ đề, khoảng cách, LDA, đồ thị) không gộp theo T nên ghi ngoài transaction.

    Ghi theo _id rồi xóa document của các ngày được tính lại mà run_id khác run hiện tại (contracts mục 7).
    """
    counts = {}
    for collection, (table, key_columns) in SERVING.items():
        rows = (row.asDict(recursive=True) for row in frames[table].toLocalIterator())
        counts[collection] = replace_all(
            database[collection], (serving_document(row, key_columns, run_id) for row in rows)
        )
        database[collection].delete_many({"date": {"$in": dates}, "run_id": {"$ne": run_id}})
    topics = [
        {**row.asDict(recursive=True), "_id": f"lda_{row['lda_topic']}"}
        for row in frames["lda_topics"].collect()
    ]
    if topics:
        counts["batch_lda_topics"] = replace_all(database.batch_lda_topics, topics)
        # model_run là run của analytics, khác run_id của publish khi hai bước chạy riêng.
        database.batch_lda_topics.delete_many({"model_run": {"$ne": topics[0]["model_run"]}})
    return counts


def commit_daily(client, documents, boundary, run_id):
    """batch_daily, dọn rt_window và mốc T trong cùng một transaction: lỗi ở bước nào cũng không dời T."""
    database = client["vietpulse"]
    dates = sorted({document["date"] for document in documents})
    with client.start_session() as session:
        with session.start_transaction(write_concern=WriteConcern(w="majority", j=True)):
            previous = database.meta.find_one({"_id": "T"}, session=session)
            if previous and previous["T"].replace(tzinfo=UTC) > boundary:
                raise ValueError("A publish cannot move meta.T backwards")
            replace_all(database.batch_daily, documents, session=session)
            database.batch_daily.delete_many(
                {"date": {"$in": dates}, "run_id": {"$ne": run_id}}, session=session
            )
            database.rt_window.delete_many({"window_end": {"$lte": boundary}}, session=session)
            database.meta.replace_one(
                {"_id": "T"},
                {"_id": "T", "T": boundary, "run_id": run_id, "finished_at": datetime.now(UTC)},
                upsert=True,
                session=session,
            )


def es_documents(clean: DataFrame, scores: DataFrame) -> DataFrame:
    """Bản chuẩn cho vp-docs: các trường như speed layer, thêm topics/entities và điểm phobert-v1."""
    return clean.select(
        "document_id",
        "source",
        "record_id",
        "event_time",
        "ingest_time",
        "schema_version",
        "payload_json",
        "site",
        "url",
        "category",
        "title",
        "summary",
        "body",
        "content",
        "article_id",
        "thread_id",
        "thread_title",
        "normalized_text",
    ).join(
        scores.select(
            "document_id",
            F.struct("label", "score", "model").alias("sentiment"),
            "topics",
            "entities",
        ),
        "document_id",
    )


def record_run(args, stage: str, started: datetime, status: str, counts: dict) -> None:
    if args.skip_run_log:
        return
    with mongo_client(args.mongo_uri, args.mongo_password_file) as client:
        client["vietpulse"].batch_runs.replace_one(
            {"_id": f"{args.run_id}|{stage}"},
            {
                "_id": f"{args.run_id}|{stage}",
                "run_id": args.run_id,
                "job": stage,
                "started_at": started,
                "finished_at": datetime.now(UTC),
                "status": status,
                "counts": counts,
            },
            upsert=True,
        )


# ---------- reference-refresh (giữ nguyên quy trình duyệt) ----------


def reference_candidates(clean):
    return (
        clean.select(F.explode(F.split(F.lower("normalized_text"), r"\W+")).alias("term"))
        .filter(F.length("term").between(2, 64))
        .groupBy("term")
        .count()
        .filter(F.col("count") >= 2)
    )


def reference_digest(rows):
    encoded = "\n".join(
        json.dumps(row, ensure_ascii=False, sort_keys=True) for row in sorted(rows, key=lambda x: x["term"])
    )
    return hashlib.sha256(encoded.encode()).hexdigest()


def reference_refresh(spark, args, root):
    path = f"{root}/reference/candidates/{args.run_id}"
    if args.reference_action == "prepare":
        candidates = reference_candidates(spark.read.parquet(f"{root}/clean/documents"))
        candidates.write.mode("errorifexists").parquet(path)
    candidates = spark.read.parquet(path)
    rows = [row.asDict() for row in candidates.limit(100001).collect()]
    if len(rows) > 100000:
        raise ValueError("Reference candidates exceed the demo review budget")
    digest = reference_digest(rows)
    if args.reference_action == "apply":
        if args.approved_digest != digest or not args.approved_by:
            raise ValueError("Reference apply requires an approver and the exact reviewed candidate digest")
        candidates.write.mode("overwrite").parquet(f"{root}/reference/approved-terms")
    print(
        json.dumps(
            {
                "reference_run": args.run_id,
                "sha256": digest,
                "terms": len(rows),
                "action": args.reference_action,
            }
        )
    )
    return {"terms": len(rows)}


# ---------- entrypoint ----------

CURATED_PARTITIONS = {
    "doc_scores": "event_date",
    "daily_source": "date",
    "daily_topic": "date",
    "daily_gap": "date",
    "entity_graph": "date",
    "entity_rank": "date",
    "lda_topics": None,
}


def read_clean(spark: SparkSession, root: str, boundary: datetime) -> DataFrame:
    """Tài liệu trước T. Lọc thêm theo cột phân vùng để Spark bỏ qua thư mục của các ngày từ T trở đi."""
    last = (boundary.astimezone(VN) - timedelta(days=1)).date().isoformat()
    return spark.read.parquet(f"{root}/clean/documents").filter(
        (F.col("event_date") <= F.lit(last)) & (F.col("event_time") < F.lit(boundary))
    )


def run_stage(spark: SparkSession, args, boundary: datetime) -> dict:
    root = args.root.rstrip("/")
    if args.stage == "clean":
        raw = spark.read.parquet(f"{root}/raw")
        documents = clean_records(raw, boundary).cache()
        if documents.isEmpty():
            raise ValueError("No valid raw records for the requested complete dates")
        clean = score_documents(spark, documents, f"{root}/scores", args.sentiment_model_dir).cache()
        clean.write.mode("overwrite").partitionBy("event_date").parquet(f"{root}/clean/documents")
        write_source_tables(spark, clean, root)
        if args.register_catalog:
            register_table(spark, "clean_documents", f"{root}/clean/documents", root)
        return clean_counts(raw, documents, boundary)
    if args.stage == "analytics":
        clean = read_clean(spark, root, boundary)
        frames = run_analytics(spark, clean, args, args.run_id)
        counts = {}
        for name, frame in frames.items():
            path = f"{root}/curated/{name}"
            writer = frame.write.mode("overwrite")
            partition = CURATED_PARTITIONS[name]
            (writer.partitionBy(partition) if partition else writer).parquet(path)
            if args.register_catalog:
                register_table(spark, f"curated_{name}", path, root, partitioned=partition is not None)
            counts[name] = spark.read.parquet(path).count()
        return counts
    if args.stage == "publish":
        last = (boundary.astimezone(VN) - timedelta(days=1)).date().isoformat()
        frames = {
            name: spark.read.parquet(f"{root}/curated/{name}")
            for name in CURATED_PARTITIONS
            if name != "doc_scores"
        }
        for name in ("daily_source", "daily_topic", "daily_gap", "entity_graph", "entity_rank"):
            frames[name] = frames[name].filter(F.col("date") <= F.lit(last))
        daily = [
            serving_document(row.asDict(recursive=True), ("date", "source", "site"), args.run_id)
            for row in frames["daily_source"].collect()
        ]
        if not daily:
            raise ValueError("Publish requires at least one daily cell before T")
        dates = sorted({document["date"] for document in daily})
        clean = read_clean(spark, root, boundary)
        scores = spark.read.parquet(f"{root}/curated/doc_scores")
        request_json(
            args.es_url,
            "/vp-docs/_mapping",
            {"properties": {"topics": {"type": "keyword"}, "entities": {"type": "keyword"}}},
            "PUT",
        )
        es_url = args.es_url
        es_documents(clean, scores).foreachPartition(
            lambda records: bulk_index_partition(records, es_url, "vp-docs")
        )
        with mongo_client(args.mongo_uri, args.mongo_password_file) as client:
            counts = publish_views(client["vietpulse"], frames, dates, args.run_id)
            commit_daily(client, daily, boundary, args.run_id)
        return {**counts, "batch_daily": len(daily), "dates": len(dates)}
    return reference_refresh(spark, args, root)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=("clean", "analytics", "publish", "reference-refresh"))
    parser.add_argument("--root", default="hdfs://hdfs-namenode.storage.svc.cluster.local:8020/vietpulse")
    parser.add_argument(
        "--through-date", type=date.fromisoformat, default=datetime.now(VN).date() - timedelta(days=1)
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--register-catalog", action="store_true")
    parser.add_argument("--sentiment-model-dir", default="", help="rỗng thì chấm bằng luật (chỉ để thử)")
    parser.add_argument("--reference-dir", default="/opt/vietpulse/reference")
    parser.add_argument("--lda-k", type=int, default=20)
    parser.add_argument("--lda-max-docs", type=int, default=50000)
    parser.add_argument("--lda-min-df", type=int, default=5)
    parser.add_argument("--es-url", default="https://vietpulse-es-es-http.serving.svc:9200")
    parser.add_argument(
        "--mongo-uri", default="mongodb://vietpulse-mongodb-svc.serving.svc:27017/?directConnection=true"
    )
    parser.add_argument("--mongo-password-file", default="/var/run/vietpulse/mongo/password")
    parser.add_argument("--skip-run-log", action="store_true", help="không ghi batch_runs (chạy thử local)")
    parser.add_argument("--reference-action", choices=("prepare", "apply"), default="prepare")
    parser.add_argument("--approved-digest")
    parser.add_argument("--approved-by")
    args = parser.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9._:/-]+", args.root) or not re.fullmatch(r"[a-z0-9-]{1,50}", args.run_id):
        parser.error("root must be a simple filesystem URI and run-id a short lowercase identifier")
    if args.lda_k < 2 or args.lda_max_docs < 1 or args.lda_min_df < 1:
        parser.error("LDA needs k >= 2 and positive document limits")
    boundary = publish_boundary(args.through_date)
    if boundary > datetime.now(UTC):
        parser.error("Only complete Vietnam-time dates can be published")
    builder = SparkSession.builder.appName(f"vietpulse-batch-{args.stage}")
    spark = builder.enableHiveSupport().getOrCreate() if args.register_catalog else builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Ngày trong hợp đồng là string YYYY-MM-DD; không để Spark tự đoán partition thành kiểu date.
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    started = datetime.now(UTC)
    try:
        try:
            counts = run_stage(spark, args, boundary)
        except Exception as error:
            try:
                record_run(args, args.stage, started, "failed", {"error": str(error)[:500]})
            except Exception as logging_error:  # lỗi ghi nhật ký không được che lỗi gốc của stage
                print(json.dumps({"batch_runs_error": str(logging_error)[:200]}))
            raise
        record_run(args, args.stage, started, "ok", counts)
        print(
            json.dumps(
                {
                    "stage": args.stage,
                    "run_id": args.run_id,
                    "through_date": str(args.through_date),
                    "counts": counts,
                    "ok": True,
                },
                default=str,
            )
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
