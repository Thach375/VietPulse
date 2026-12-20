# VietPulse: Tracking Sentiment and Topics in Vietnamese News and Public Opinion

Milestone project report · IT4043E Big Data Storage and Processing · Class 175883 · Group 27 · Hanoi University of Science and Technology · Lecturer: Trần Việt Trung

**Final version, 20 December 2026** · Source code: <https://github.com/Thach375/VietPulse>

| Member | Student ID | Assigned role |
| --- | --- | --- |
| Nguyễn Hoàng Thái (team lead) | 20235557 | NLP/ML, speed layer, API, cluster operations, code review, coordination |
| Phạm Ngọc Thạch | 20235556 | k3s infrastructure, CI/CD, monitoring |
| Phạm Lê Minh Quang | 20235554 | Streaming and serving |
| Đặng Xuân Đạt | 20235485 | Batch processing and storage, Tuoi Tre historical backfill |
| Nguyễn Văn Thắng | 20235559 | Data ingestion; report and slides |

## List of Abbreviations

| Abbreviation | Meaning |
| --- | --- |
| ACL | Access Control List |
| API | Application Programming Interface |
| CI/CD | Continuous Integration / Continuous Delivery |
| DLQ | Dead-Letter Queue |
| DNS | Domain Name System |
| ECK | Elastic Cloud on Kubernetes |
| HDFS | Hadoop Distributed File System |
| JSON | JavaScript Object Notation |
| JVM | Java Virtual Machine |
| KRaft | Kafka Raft, Kafka's built-in consensus mode without ZooKeeper |
| LDA | Latent Dirichlet Allocation |
| ML | Machine Learning |
| MSS | Maximum Segment Size (TCP) |
| NLP | Natural Language Processing |
| NoSQL | Non-relational database |
| ONNX | Open Neural Network Exchange |
| RSS | Really Simple Syndication |
| RT | Real-time |
| SHA-256 | Secure Hash Algorithm, 256-bit digest |
| TCP | Transmission Control Protocol |
| TLS | Transport Layer Security |
| UDAF | User-Defined Aggregate Function |
| UDF | User-Defined Function |
| UTC | Coordinated Universal Time |
| UUID | Universally Unique Identifier |
| VM | Virtual Machine |
| VOZ | A large Vietnamese online forum (voz.vn) |

## Abstract

VietPulse collects news articles and reader comments from VnExpress and Tuoi Tre, scores their sentiment with PhoBERT, tags topics and named entities, and shows how the press and its readers talk differently about the same topic. The system follows the Lambda architecture on Kafka, Spark, HDFS, MongoDB and Elasticsearch, and runs on a k3s cluster of four personal machines connected over the Internet.

Key results:

- **Data:** 250,530 documents after cleaning (47,673 articles and 202,857 comments), covering 232 days from 1 May to 18 December 2026.
- **Latency:** from the moment a record enters Kafka to the moment the API returns it, median 90 seconds and maximum 135 seconds, against a target of under 5 minutes.
- **Consistency between branches:** on 18 December the real-time branch counted 1,588 of the 1,594 documents counted by the batch branch (0.38% missing), and each of the 6 missing documents is explained.
- **Operations:** both streaming jobs ran for 24 hours without a restart, although one node lost its connection 4 times in that period, the longest outage lasting 40 minutes.
- **Analysis:** over the 7 days from 12 to 18 December, comments were more negative than articles on all 20 topics shown on the dashboard.

Two original goals were not met: a volume of several million records and the VOZ forum as a source. A third, the automatic nightly batch, was met only in part: the chain finishes in 26 minutes but is still started by hand (Section 6.2).

# 1. Problem Definition

## 1.1 Background and Problem Statement

A news article tells us what the press writes; the comments below it tell us how readers react. Both streams are spread over many sites, grow every day, and are almost impossible to compare over time by reading them manually.

VietPulse aims to answer three questions:

1. Which topics and people are being discussed most in the last few hours, and with what sentiment?
2. On which topics does the tone of the articles differ from the reaction of the readers?
3. How does sentiment per topic and per source change over several months?

Question 1 needs near-real-time results. Questions 2 and 3 need recomputation over the full history with the full article text. These two needs lead to the two-branch architecture described in Chapters 2 and 3.

## 1.2 Big Data Characteristics

Table 1 shows how the four classic Big Data characteristics appear in this project.

**Table 1.** Big Data characteristics of the project

| Characteristic | How it appears in the project |
| --- | --- |
| Velocity | New articles and comments arrive continuously, about 1,100 documents per day on average; users need results within minutes, not the next morning |
| Variety | Articles are long and structured (title, summary, body); comments are short and informal; each site has its own data structure and identifier format |
| Volume | 304,906 raw records covering almost 8 months; the first sentiment scoring pass over all data takes about 105 minutes on 4 cores |
| Veracity | 15.7% of raw records are duplicates; comments arrive minutes to days late; some records are malformed or have character-encoding errors |

By raw size alone, 250 thousand documents could be processed on a single machine. The hard part of the problem is that data **arrives continuously and arrives late**, must be recomputed when the model changes, and the distributed system must keep producing correct results when individual machines fail.

## 1.3 Technical Requirements

**Functional requirements.** The system must provide the five functions in Table 2.

**Table 2.** Functional requirements

| ID | Function | Answers question |
| --- | --- | --- |
| F1 | Sentiment timeline per source and per site, refreshed every few minutes | 1 |
| F2 | Full-text search over articles and comments, with sentiment labels | 1 |
| F3 | Most-mentioned topics and entities per day | 1, 3 |
| F4 | Sentiment gap between press and readers for each topic | 2 |
| F5 | Unsupervised topic discovery and an entity co-occurrence graph | 3 |

**Technology requirements of the course [1].** Lambda or Kappa architecture; processing with Apache Spark; distributed storage on HDFS; Kafka as the message queue; a NoSQL database; deployment on Kubernetes; coverage of all 6 groups of Spark techniques (complex aggregations, advanced transformations, joins, performance optimization, streaming, advanced analytics).

**Non-functional requirements and metrics.** Table 3 lists eight requirements. The targets for R1, R2, R5 and R6 come from the success criteria in the project plan; the other four were derived from the design and the scope. All eight are used again for evaluation in Chapter 5 and Section 6.2.

**Table 3.** Non-functional requirements and metrics

| ID | Requirement | Metric | Target |
| --- | --- | --- | --- |
| R1 | Freshness | Time from a record entering Kafka to the API returning it | under 5 minutes |
| R2 | No data loss on failure | Records lost when a Spark pod or a Kafka broker is deleted while data is flowing | 0 |
| R3 | No double counting | Documents counted twice because of duplicates, re-run micro-batches or the hand-over between branches | 0 |
| R4 | Consistency between branches | Difference in document counts between real-time and batch for the same day | only records later than the watermark, each one explained |
| R5 | Nightly batch | Batch chain runs automatically and finishes before 7 a.m. | automatic, before 07:00 |
| R6 | Volume | Records in the master dataset | several million |
| R7 | Source coverage | Number of source types | 3: articles, comments, forum |
| R8 | Respect for data sources | Follow robots.txt, space out requests, never bypass anti-bot protection | mandatory |

## 1.4 Scope and Limitations

**In scope:** news articles and comments, including historical data; speed, batch and serving layers; dashboards; deployment and monitoring on k3s.

**Out of scope:** training a language model from scratch (the team uses an already fine-tuned PhoBERT); measuring the accuracy of that model on this data, because the project focuses on processing and storing large data; an end-user application with login and permissions; deployment on a paid cloud.

The scope changed four times during the project (Table 4).

**Table 4.** Scope changes during the project

| Change | Reason |
| --- | --- |
| VOZ forum paused from Dec 12 | VOZ enabled Cloudflare bot protection (HTTP 403). The team decided not to bypass it |
| YouTube comments (optional part) not included | YouTube's API policy [14] does not allow storing comments for more than 30 days without refreshing them, or deriving new metrics such as sentiment scores from them. This conflicts with a design that keeps raw data permanently and recomputes from it |
| Articles and comments only from VnExpress and Tuoi Tre | Of the 14 sites surveyed, only these two expose a comment API the crawler can read |
| PageRank written in-house instead of using GraphFrames | GraphFrames could not be verified on Spark 4.0.4, and the team did not want a new dependency close to the deadline |

Because VOZ is missing, "public opinion" in this report means **comments under news articles** only. People who leave comments are also not representative of all readers.

# 2. Data and Pipeline Solution

## 2.1 Data Sources and Record Samples

**Source survey.** In October 2026 the team test-crawled 14 news sites and the VOZ forum. 12 sites returned articles through RSS or sitemaps; 2 were excluded because they block bots or return no articles. Only VnExpress and Tuoi Tre have a readable comment API, so these two were chosen as the main sources (Table 5).

**Table 5.** Data sources and access methods

| Source | Access method | Content | Frequency |
| --- | --- | --- | --- |
| VnExpress and Tuoi Tre articles | RSS per category, then the article page | Title, summary, body, category, publication time | Every 15 minutes |
| VnExpress and Tuoi Tre comments | Each site's JSON comment API | Text, time written, likes, parent comment, author (hashed) | Every 15 minutes, re-scanning articles published in the last 72 hours |
| Historical data | Daily listing pages (VnExpress), sitemaps (Tuoi Tre) | Same as the two rows above, since 1 May 2026 | One-off backfill |
| VOZ forum | Page of trending threads | Thread title, post text | Survey phase only, stopped on Dec 12 |

Every record, whatever its source, is wrapped in the same common envelope (Section 3.2): source type, record ID, event time, ingestion time, schema version, and a source-specific payload. The three samples in Tables 6–8 are real records; long text is shortened and times are in Vietnam time. The raw form of a record is shown in Appendix C.

**Table 6.** Sample record 1: article (VnExpress)

| Attribute | Value |
| --- | --- |
| Source type | Article |
| Record ID | vnexpress:5133904 |
| Published | 18/10/2026 20:15 |
| Collected | 18/10/2026 21:57 |
| Category | Thời sự (current affairs) |
| Title | Cục CSGT xây dựng quy trình xử phạt giao thông không tiếp xúc *(Traffic Police Department builds a contactless traffic-fine procedure)* |
| Summary | Cục Cảnh sát giao thông dự kiến người vi phạm có thể nhận thông báo, xác nhận lỗi và nộp phạt qua ứng dụng VNeTraffic… |
| Body | Cục Cảnh sát giao thông (Bộ Công an) vừa xây dựng mô hình xử lý vi phạm giao thông hoàn toàn trên môi trường điện tử… |

**Table 7.** Sample record 2: comment (Tuoi Tre)

| Attribute | Value |
| --- | --- |
| Source type | Comment |
| Record ID | tuoitre:478b2913-313d-422e-b2c8-bad316e9e5b6 |
| Parent article | tuoitre:100261020104753847 |
| Written | 21/10/2026 15:41 |
| Shown after moderation | 21/10/2026 16:26 (45 minutes later) |
| Text | Phòng trọ mình tối như hũ nút, đọc bài xong thấy lo quá, khéo ít nữa lại quên luôn đường về nhà trọ mất thôi! *(My rented room is pitch dark; after reading this I'm worried I'll soon forget the way home.)* |
| Author | 5b7ff6f935f5f449 (hash; no name is stored) |
| Likes | 0 |

**Table 8.** Sample record 3: forum post (VOZ, survey phase only)

| Attribute | Value |
| --- | --- |
| Source type | Forum post |
| Record ID | voz:44050822 |
| Posted | 18/10/2026 10:21 |
| Thread title | (Pháp) Toà thị chính chìm trong biển lửa, bạo lực lan khắp nước Pháp *((France) Town hall engulfed in flames, violence spreads across France)* |
| Text | Toà thị chính chìm trong biển lửa, bạo lực lan khắp nước Pháp. Đụng độ bạo lực, hỏa hoạn và cướp phá… |
| Author | 8f2c9cf08fa70e4e (hash) |

**Statistics per source.** Table 9 gives the statistics. Counts are over the cleaned data up to 18 December 2026. Rows marked (*) were measured on the October test crawl of 209 articles and 3,874 comments.

**Table 9.** Statistics per source

| Metric | VnExpress | Tuoi Tre | Total |
| --- | ---: | ---: | ---: |
| Articles | 12,193 | 35,480 | 47,673 |
| Comments | 97,274 | 105,583 | 202,857 |
| Comments per article | 8.0 | 3.0 | 4.3 |
| Article body length, median (*) | 598 words | 755 words | |
| Comment length, median (*) | 116 characters | 110 characters | |
| Comments replying to another comment (*) | 0% (API returns top-level comments only) | 13.3% | |
| Comment moderation delay, median (*) | not published | 31–39 minutes | |
| Comments written more than 24 h after the article (*) | 4.0–5.2% | 7.1–7.5% | |
| Latest comment relative to article publication (*) | 5.9 days | 2.9 days | |

The master dataset holds 304,906 raw records over 232 days, taking 216 MB as compressed Parquet.

## 2.2 Data Characteristics and Technical Challenges

Each characteristic below comes from the measurements in Section 2.1 or from incidents the team ran into, together with its consequence for the design.

**C1. Data arrives continuously and users need results within minutes.** The crawler runs every 15 minutes and brings back tens to hundreds of records each time. A nightly-only computation cannot answer question 1 (what is trending in the last few hours). *Consequence:* a stream-processing branch with latency measured in minutes is needed.

**C2. Comments arrive late, sometimes very late.** There are two kinds of lateness:

- Late relative to the article: comments keep appearing up to 3–6 days after publication (Table 9). The crawler therefore has to re-scan each article's comments for 72 hours.
- Late relative to when they were written: Tuoi Tre moderates comments before showing them. Counting both moderation and the wait for the next crawl, among 490 Tuoi Tre comments on 24 October, 16.7% reached the system more than 2 hours late and 2.2% more than 6 hours late.

*Consequence:* the real-time branch must choose a waiting threshold (watermark) based on measurements, and a full recomputation branch is still needed to cover what arrives after the threshold.

**C3. Many duplicates.** Delivery is at least once: a failure between the Kafka acknowledgement and the crawler's own log sends a record again, and reloading historical data sends whole ranges again. Of 304,906 raw records, 47,911 (15.7%) are duplicates, most of them from reloading 40,000 historical records after a partial load (Lesson 9). *Consequence:* every write path must be idempotent (writing again gives the same result), and each document needs a stable identifier.

**C4. Identifiers differ between sites.** VnExpress uses integers, while Tuoi Tre uses long numeric strings for articles and UUIDs for comments; the two sites can share numbers. *Consequence:* the document key must include the source type, the site name and the original ID.

**C5. Vietnamese text and uneven lengths.** The median article body is 600–750 words, much longer than PhoBERT's 256-token limit, while a comment is about 110 characters. In the first test crawl, some Tuoi Tre titles had broken characters, most likely because the RSS feed was decoded with the wrong encoding. Vietnamese is also not word-segmented, so word-based algorithms such as LDA must work on syllables. *Consequence:* articles must be split into chunks for scoring; text normalization must be shared by both branches; tests must use Vietnamese sentences with diacritics.

**C6. Sentiment scoring is expensive.** The light PhoBERT model scores about 24 documents per second on one CPU thread. Re-scoring all 226 thousand documents takes about 105 minutes. *Consequence:* the real-time branch scores only the short part of each article (the summary); the batch branch must store the scores it has computed so they are not recomputed.

**C7. Broken or malformed records.** The real data contains 21 malformed records; broken JSON, missing fields and wrong time zones are also possible. *Consequence:* broken records must be set aside with a reason and must never stop a job.

**C8. Collection speed is limited by politeness.** VnExpress once blocked the crawler when it was crawled with a 1-second interval. At 5 seconds per request, one million comments need about 67 thousand requests, close to 4 days of non-stop crawling. *Consequence:* data volume is limited; historical data must be loaded separately and early.

**C9. Personal data.** Comments come with the author's name and e-mail. *Consequence:* only a hash of the user ID is stored.

**C10. Results must be recomputable.** The sentiment model, the topic dictionary and the cleaning rules can all change. *Consequence:* the original data must be kept unchanged, and every analytical result must be recomputable from scratch.

## 2.3 Pipeline Solution

Table 10 maps each challenge to the corresponding design choice. Chapter 3 describes each layer in detail.

**Table 10.** Challenges and the corresponding design choices

| Challenge | Design choice | Layer |
| --- | --- | --- |
| C1 results within minutes | Spark Structured Streaming, 30-second micro-batches, fixed 5-minute windows | Speed |
| C2 late data | 6-hour watermark chosen from measurements; the batch re-reads all data on every run to cover records beyond the threshold | Speed, Batch |
| C3 duplicates | Stable document key; stateful deduplication in the speed layer; global deduplication in the batch layer; upsert by key at every sink | All |
| C4 differing identifiers | Document key = source type + site + original ID, used throughout the system | Ingestion |
| C5 Vietnamese text | One normalization and scoring library shared by both branches; articles split into at most 3 chunks | Speed, Batch |
| C6 expensive scoring | Speed layer scores summaries only; batch stores scores by content hash and scores only new documents | Speed, Batch |
| C7 broken records | Structure validation before processing; broken records go to a dead-letter queue (DLQ) | Speed, Batch |
| C8 collection speed limit | 3–5 seconds between requests; historical data goes through a separate Kafka topic | Ingestion |
| C9 personal data | User IDs hashed inside the crawler | Ingestion |
| C10 recomputability | Every record stored unchanged on HDFS as the master dataset | Batch |

**Why Lambda rather than Kappa.** Kappa [3] handles everything in one streaming branch and replays the log when recomputation is needed. Lambda [2] fits this problem better for three reasons:

1. Comments arrive up to several days late. For a streaming branch to count them correctly it would have to hold state for days, which costs a lot of memory. A batch that re-reads all data counts them naturally.
2. LDA and PageRank need many days of data at once, which does not suit stream processing.
3. When the sentiment model changes, only the batch has to be re-run over the master dataset; there is no need to replay the Kafka log, which is kept for only 7 days.

The price of Lambda is keeping two branches consistent. The team handles this by sharing the processing library between the branches and merging their results at a single, well-defined point in time (the T boundary, Section 3.6). The effectiveness of the pipeline is measured with metrics R1–R8 from Section 1.3.

# 3. Pipeline Methodology

## 3.1 Architecture Overview

Figure 1 shows the whole system, from the news sites on the left to the dashboards on the right.

![](figures/fig-architecture.png)

**Figure 1.** VietPulse Lambda architecture

*Dashed arrows belong to the speed branch; solid arrows belong to the batch branch and the other flows.*

Kafka is the single entry point. From Kafka, data follows two branches:

- The **speed layer** produces numbers within 1–2 minutes, but it scores only article summaries and ignores records more than 6 hours late. Its numbers are provisional.
- The **batch layer** re-reads the whole master dataset on HDFS, scores full article bodies, tags topics, and computes the entity graph and LDA. Its numbers are official.

A second streaming job, separate from the speed layer, writes every record from Kafka to HDFS unchanged. The batch therefore always has the full original data to recompute from scratch, including the records the speed layer skips.

The **T boundary** joins the two branches: before T the system uses batch numbers, after T it uses speed-layer numbers (Section 3.6). Table 11 lists the components and their versions.

**Table 11.** Components, technologies and roles

| Component | Technology and version | Role |
| --- | --- | --- |
| Ingestion | Python crawlers, scheduled on Kubernetes | Fetch articles and comments, send them to Kafka |
| Message queue | Kafka 4.2.1, KRaft mode | Single entry point; several consumers read the same log; replayable |
| Processing | Spark 4.0.4 (PySpark) | 2 continuous streaming jobs, 3 batch steps run in sequence |
| Distributed storage | HDFS 3.3.6 | Master dataset, cleaned data, analytical results, checkpoints |
| Catalog | Hive Metastore 4.0.1 | Table definitions, partition and bucket metadata |
| NoSQL, views | MongoDB 7.0 | Views read by the API by key |
| NoSQL, search | Elasticsearch 8.19 | Full-text search over articles and comments |
| Presentation | FastAPI, Streamlit, Kibana | API that merges both branches; user dashboard; data exploration |
| Sentiment model | PhoBERT fine-tuned for Vietnamese sentiment, run with ONNX Runtime | Three labels: positive, neutral, negative |
| Deployment, monitoring | k3s 1.35.9, Prometheus, Grafana | Run every component on 4 machines; collect metrics |

## 3.2 Data Contracts

The components were written in parallel by different people. To make them fit together, the team agreed on **data contracts** before writing code: every interface between two components has a fixed structure, key and owner. Changing a contract requires agreement from both sides.

**Common envelope for every Kafka record.** Each record has 6 parts (Table 12).

**Table 12.** Parts of the common record envelope

| Part | Meaning |
| --- | --- |
| Source type | Article, comment or forum post |
| Record ID | Original ID on the source site, prefixed with the site name |
| Event time | When the article or comment was written, in UTC |
| Ingestion time | When the crawler fetched it, in UTC |
| Schema version | Incremented when the payload structure changes |
| Payload | Fields specific to each source type |

The **document key** combines the source type and the record ID, for example "article · vnexpress:5133904". The same key is used everywhere: as the Kafka message key, as the deduplication key in Spark, and as the document ID in Elasticsearch. Sending a record any number of times therefore yields exactly one document.

**Time convention.** All timestamps are stored in UTC. The "day" of a document is its day in Vietnam time, because users read the dashboard in Vietnam time.

**Storage zones.** Data moves through four zones, each with a defined writer (Table 13).

**Table 13.** Storage zones

| Zone | Content | Writer | Properties |
| --- | --- | --- | --- |
| Raw data (HDFS) | Records exactly as they came from Kafka | Raw archive job | Append-only; the source of truth for the whole system |
| Clean data (HDFS) | Validated, deduplicated, normalized documents with sentiment scores | Batch cleaning step | Recomputable from the raw zone |
| Analytical results (HDFS) | Daily metrics, press–public gap, LDA, entity graph | Batch analytics step | Recomputable from the clean zone |
| Serving layer (MongoDB, Elasticsearch) | Views for the API, documents for search | Speed layer and batch publishing step | Written by upsert on key |

Concrete table names, column names and paths are listed in Appendix C.

## 3.3 Ingestion Layer

The ingestion layer fetches data from the source sites and writes it to Kafka. Table 14 summarizes it.

**Table 14.** Ingestion layer: input, output and purpose

| | |
| --- | --- |
| **Input** | RSS feeds, article pages and comment APIs of VnExpress and Tuoi Tre; daily listing pages and sitemaps for historical data |
| **Output** | Records in the common envelope, in 3 Kafka topics for new data (articles, comments, forum) and 1 topic for historical data |
| **Purpose** | Bring data into the system through exactly one door, without loss, while respecting the source sites |

**Schedule and scan order.** The crawler runs every 15 minutes. Each round reads the RSS feeds for new articles, then re-scans the comments of at most the 80 newest articles per site among those published within the last 72 hours. The "newest first" order was chosen after an incident: scanning the oldest articles first made new comments always arrive late (Lesson 1).

**No data loss.** The crawler marks a record as "sent" only after Kafka confirms that all replicas have it. If Kafka fails mid-way, the next round resends; the resulting duplicates are removed in later layers.

**Respect for sources.** The crawler reads robots.txt, waits 3–5 seconds between requests, never changes its browser identity to get around blocks, and each site is crawled from a single machine only. When VOZ enabled bot protection, the team dropped the source instead of trying to get around it.

**Historical data.** Articles and comments since 1 May 2026 were crawled separately, from daily listing pages (VnExpress) and sitemaps (Tuoi Tre), and loaded into a separate Kafka topic. Only the raw archive job reads that topic, so the large volume of old data does not congest the speed layer.

**Kafka [5].** The cluster has 3 brokers. Each partition has 3 replicas and requires at least 2 in-sync replicas to accept writes, so losing one broker does not stop writes. New data is retained for 7 days, historical data for 2 days and broken records for 14 days.

## 3.4 Speed Layer

The speed layer consists of two continuously running Spark Structured Streaming [4] jobs that read the same Kafka topics.

**Raw archive job** (Table 15)

**Table 15.** Raw archive job: input, output and purpose

| | |
| --- | --- |
| **Input** | All new-data topics and the historical-data topic |
| **Output** | Parquet files on HDFS, partitioned by topic and arrival date |
| **Purpose** | Keep every record unchanged, including duplicates and broken records, as the master dataset for the batch |

The job writes every 10 minutes in append mode. Thanks to HDFS checkpoints and Spark's logged file sink, every record is written exactly once even when the job restarts.

**Real-time sentiment job** (Table 16)

**Table 16.** Real-time sentiment job: input, output and purpose

| | |
| --- | --- |
| **Input** | New-data topics, 30-second micro-batches |
| **Output** | Provisionally scored documents in Elasticsearch; counts per 5-minute window in MongoDB; broken records in the dead-letter topic |
| **Purpose** | Make new numbers and documents available within minutes |

The job runs three queries in parallel, each with its own checkpoint:

1. **Document query** (stateless). Validates the structure of each record. Broken records go to the dead-letter queue with a reason (broken JSON, missing field, invalid source type, event time more than 1 hour in the future, and so on). Valid records are normalized, scored and upserted into Elasticsearch by document key.
2. **Deduplication query** (stateful). Applies a 6-hour watermark on event time and drops records whose key has already been seen within that interval.
3. **Window query** (stateful). Counts documents and sums scores per fixed 5-minute window, per source type and site, in update mode.

Figure 2 shows the three queries running on the cluster.

![](figures/shot-spark-streaming.png)

**Figure 2.** The three queries of the real-time sentiment job in the Spark UI

*Captured on 20 December 2026, about 11 minutes after the job was restarted. Batch numbers continue from earlier runs because each query resumes from its own checkpoint. Times are in UTC.*

Four key decisions in the speed layer:

- **6-hour watermark.** Chosen from the measurements in Section 2.2: 2 hours would drop 16.7% of Tuoi Tre comments, 6 hours only 2.2%. Later records still reach Elasticsearch and HDFS; they are only missing from the real-time counts, and the batch fills them in.
- **Fixed rather than sliding windows.** Each document belongs to exactly one 5-minute cell, so cells can be summed and merged correctly with the batch's daily counts at T. Figures such as "last 15 minutes" are computed at read time.
- **Absolute values.** On each update, the window query overwrites the current value of the cell instead of adding to it. If a micro-batch is re-run after a failure, nothing is counted twice.
- **Deduplication and windowing as separate queries.** Spark 4.0.4 does not allow chaining these two stateful operators in one query in update mode.

Figure 3 shows the watermark at work: once it moves forward, the state of expired windows is removed, so the state stays small.

![](figures/shot-spark-watermark.png)

**Figure 3.** Watermark and state of the window query after a restart

*Spark UI, 20 December 2026, times in UTC. The first micro-batch still works on records from before the restart, so the watermark gap starts high; it then settles near 22,000 seconds, just above the 6-hour watermark (21,600 seconds). State of expired windows is removed, and no late rows are dropped in these five micro-batches.*

**Model.** The speed layer uses an int8-quantized version of a PhoBERT [7] model fine-tuned for Vietnamese sentiment [8], run with ONNX Runtime inside a Spark UDF. The model is 136 MB and scores about 24 documents per second on one CPU thread, with a median of 30 ms per document. For articles, the speed layer scores only the summary to keep latency low.

## 3.5 Batch Layer

The batch consists of three steps run in sequence; each step runs only if the previous one succeeded. Every run re-reads **all** raw data, so late records are counted no matter how late they are, and the system does not need to remember how far the previous run got.

**Step 1: cleaning** (Table 17)

**Table 17.** Batch step 1, cleaning: input, output and purpose

| | |
| --- | --- |
| **Input** | All raw data on HDFS |
| **Output** | Clean zone: one shared document table with sentiment scores, plus bucketed article and comment tables |
| **Purpose** | Turn raw data into trustworthy documents, one row per document |

Rules, in order: validate the structure with exactly the same rules as the speed layer; drop replayed test records; deduplicate by document key, keeping the most recently collected version; normalize text with the shared library; score sentiment.

In the batch, articles are scored on the title, summary and body together. The text is split into at most 3 chunks of about 180 words, each chunk is scored, and the probabilities are averaged. The sentiment score is the positive probability minus the negative probability, ranging from −1 to +1, on the same scale as the speed layer.

Computed scores are stored in a separate table keyed by the SHA-256 hash of the document key, the scored text and the model name. On each run an anti join finds the documents without a score, and only those are scored. When the model changes, the key changes too, so every document is re-scored automatically (Lesson 2).

**Step 2: analytics** (Table 18)

**Table 18.** Batch step 2, analytics: input, output and purpose

| | |
| --- | --- |
| **Input** | Clean zone; a topic dictionary (27 topics) and an entity dictionary (69 people, organizations and places) compiled by the team |
| **Output** | Analytical zone: daily metrics, press–public gap, LDA topics, entity graph and entity ranks |
| **Purpose** | Build the views that answer questions 1–3 |

- **Topic and entity tagging** matches dictionary aliases against normalized text. A comment inherits the topics of its parent article, plus any topics matched in its own text. The comment–article join runs on two tables bucketed by article ID.
- **Press–public gap** for each topic and day: mean comment score minus mean article score, computed with a pivot over source groups. Only rows with at least 1 article and 5 comments are kept.
- **LDA** [9] (Spark MLlib) discovers 20 topics without labels, over syllables and syllable pairs, with stop words removed and a 5,000-term vocabulary.
- **Entity graph:** two entities are linked when they appear in the same document; the edge weight is the number of documents. PageRank [10] runs on a 7-day graph for 15 iterations, using the same formula as GraphFrames.

**Step 3: publishing** (Table 19)

**Table 19.** Batch step 3, publishing: input, output and purpose

| | |
| --- | --- |
| **Input** | Analytical zone and clean zone |
| **Output** | Batch views in MongoDB; official documents in Elasticsearch; a new T boundary |
| **Purpose** | Publish official numbers to the serving layer without the dashboard ever double counting or missing documents |

The official version of each document (full-text score, topics and entities) overwrites the speed layer's provisional version in Elasticsearch. The speed layer may not overwrite a document that already has an official version.

**Storage layout.** All tables use Snappy-compressed Parquet and are partitioned by day. The article and comment tables are bucketed into 16 buckets by article ID and registered in the Hive Metastore, so joining them needs no shuffle. The HDFS [6] replication factor depends on the value of the data: raw data and the score table (impossible or very expensive to recompute) keep 2 replicas; clean data and analytical results (recomputable) keep 1 replica (Lesson 4).

Figure 4 shows the zones on the cluster.

![](figures/shot-hdfs-dirs.png)

**Figure 4.** Storage zones on HDFS in the NameNode web interface

*Captured on 20 December 2026. The raw, scores, clean and curated folders are the four data zones; checkpoints holds the progress of the streaming queries. Replication shows 0 because it applies to files, not to folders.*

The detailed mapping to the 6 groups of Spark techniques required by the course is in Appendix A.

## 3.6 Serving Layer and the T Boundary

The serving layer stores the results of both branches and presents them as one. Table 20 summarizes it.

**Table 20.** Serving layer: input, output and purpose

| | |
| --- | --- |
| **Input** | Real-time and batch views in MongoDB; documents in Elasticsearch |
| **Output** | API returning timelines, topics, entities, gaps and search results; Streamlit dashboard; Kibana |
| **Purpose** | Give users a single number for each time period, whichever branch it comes from |

**MongoDB** stores the views that the API reads by key: the speed layer's 5-minute window counts; the batch's daily counts, topic views, gap, LDA and entity graph; a log of batch runs; and the T boundary. MongoDB was chosen because upsert by key suits the idempotent-write requirement.

**Elasticsearch** stores all articles and comments for full-text search and serves as the data source for Kibana. If it is lost, it can be rebuilt from the clean zone on HDFS.

**The T boundary.** When the batch has finished processing a day, T moves to 00:00 (Vietnam time) of the next day. To build a timeline, the API takes batch numbers before T and sums the real-time windows after T (Figure 5).

![](figures/fig-t-boundary.png)

**Figure 5.** Merging the two branches at the T boundary

Three writes, namely storing the batch's daily counts, deleting the real-time windows before T and moving T, are wrapped in **a single MongoDB transaction** [11]. If any of them fails, none of them takes effect; T stays where it was and the dashboard keeps using real-time numbers. As a result, a document is never counted on both sides of T, nor on neither side.

Only the timeline per source and site is merged at T. The topic, entity, gap, LDA and graph views come from the batch only, because they need full-text scores and several days of data.

The Streamlit dashboard has four pages: timeline (Figure 6), trending topics, press versus public, and search. Kibana is used for data exploration (Figure 8) and for inspecting broken records.

![](figures/shot-timeline.png)

**Figure 6.** Timeline page of the dashboard on the morning of 19 December 2026

*Red, grey and blue are negative, neutral and positive documents; the line is the mean score. Columns from 6 to 18 December come from the batch; the 19 December column (RT) comes from the real-time branch. The 13 December column is low most likely because the cluster was off for much of that day and collected little, not because public interest dropped. Labels were translated from Vietnamese for this report; the data is unchanged.*

Figure 7 shows the search page. A keyword query runs over articles and comments of both branches, can be filtered by source and sentiment, and returns the number of matches per sentiment label.

![](figures/shot-search.png)

**Figure 7.** Search page of the dashboard, results for "học sinh" (pupils)

*Each result shows its source, site, time, sentiment label and score. Labels were translated from Vietnamese for this report; the data is unchanged.*

Figure 8 shows Kibana listing the newest comments with a query on the search index.

![](figures/shot-kibana.png)

**Figure 8.** Newest comments in Kibana with their sentiment

*Captured on 20 December 2026. Each row is one document in Elasticsearch: event time, site, sentiment label, sentiment score and the original Vietnamese comment.*

# 4. Deployment

## 4.1 Physical Architecture

The cluster consists of 4 personal machines owned by team members, in different locations, connected by a ZeroTier virtual network. The latency between two machines is about 150 ms. This is the biggest difference from a data-centre cluster, and the root of many of the lessons in Section 6.1. Figure 9 and Table 21 show what runs on each machine.

![](figures/fig-physical.png)

**Figure 9.** Placement of components on the four nodes

**Table 21.** Cluster nodes and the components they run

| Node | CPU, RAM | Role | Main components |
| --- | --- | --- | --- |
| 1 | 16 threads, 16 GB | Control, user interface | k3s server, API, Streamlit, Prometheus, Grafana, operators |
| 2 | 16 threads, 32 GB | Storage | Kafka broker, HDFS DataNode |
| 3 (VM) | 8 threads, 8 GB | Streaming | Kafka broker, drivers of both streaming jobs, crawlers |
| 4 | 20 threads, 128 GB | Storage, compute | Kafka broker, HDFS NameNode and DataNode, MongoDB, Elasticsearch, Kibana, Hive Metastore, Spark executors |

Figure 10 shows the nodes and the pods of three layers on the running cluster, and Figure 11 shows the two HDFS DataNodes.

![](figures/shot-kubectl.png)

**Figure 10.** Cluster nodes and running pods of the storage, processing and serving layers

*Output of kubectl on 20 December 2026. Pods of the other namespaces, including Kafka, are not listed.*

![](figures/shot-hdfs-datanodes.png)

**Figure 11.** The two HDFS DataNodes in the NameNode web interface

*Captured on 20 December 2026. The DataNode on node 4 (hdfs-datanode-data-0) holds more blocks than the one on node 2 (hdfs-datanode-batch-0) because recomputable data keeps one replica, next to the batch on node 4.*

The placement follows two principles learned from repeated measurements (Lesson 8):

- **Distribute for fault tolerance:** Kafka spans 3 machines so that losing one still lets data in.
- **Co-locate for speed:** the batch and the large data stores live on node 4, next to the data, to avoid reading and writing over the 150 ms network.

## 4.2 Deployment Mechanism

**Platform.** k3s [13] is a lightweight Kubernetes distribution that can join personal machines into a cluster while keeping the full Kubernetes API. Components are grouped into namespaces by layer: ingestion, messaging, storage, processing, serving and monitoring.

**Stateful services** are managed by Kubernetes operators or StatefulSets (Table 22).

**Table 22.** Deployment method of each stateful service

| Component | Deployment method |
| --- | --- |
| Kafka | Strimzi operator [12], KRaft mode |
| Spark | Spark Operator; each job is a Kubernetes resource, with driver and executors as separate pods |
| Elasticsearch, Kibana | ECK operator |
| MongoDB | MongoDB Kubernetes Operator, run as a replica set so that transactions are available |
| HDFS, Hive Metastore | StatefulSets; Hive uses PostgreSQL as its metadata store |
| Prometheus, Grafana | kube-prometheus-stack |

**Pod placement** uses role labels on nodes (data, streaming, compute, …) rather than host names. Moving a role to another machine only requires relabelling.

**Images and CI/CD.** GitHub Actions builds 3 images: Spark (with libraries, the PhoBERT model and the dictionaries), the crawler and the application. The cluster pulls images by digest, so every node runs exactly the same build. Every pull request must pass formatting checks, linting and the full test suite.

**Environment-specific configuration.** The same source code runs in two environments (Table 23).

**Table 23.** Development machine and cluster compared

| | Development machine | Cluster |
| --- | --- | --- |
| How it runs | Docker Compose | Kubernetes, a shared base configuration plus an overlay for the multi-node cluster |
| Spark | Single process, local mode | Driver and executors as separate pods |
| Kafka | 1 broker | 3 brokers, 3 replicas, at least 2 in-sync |
| Storage | Local directory | HDFS |
| Passwords | Disabled, ports bound to localhost only | Kubernetes Secrets |

The code contains no hard-coded addresses: storage paths and Kafka and MongoDB addresses are all parameters. All component versions are recorded in a single place. Machine-specific settings are never committed to Git.

**Post-deployment checks.** Each layer has a script that sends test data through that layer and checks the output. The step-by-step cluster setup procedure is in Appendix B.

## 4.3 Monitoring and Operations

**Metrics.** Prometheus scrapes metrics every 30 seconds from the Spark drivers, the Kafka exporter, node exporter and kube-state-metrics, and keeps them for 5 days. The Grafana dashboard (Figure 12) has 10 panels: broker count, under-replicated partitions, ready nodes, pod restarts, record rate into Kafka, micro-batch duration and throughput, and CPU and RAM per node.

![](figures/shot-grafana-18dec.png)

**Figure 12.** Grafana dashboard of the cluster

*Captured for 10:00–15:50 on 18 December, during the 24-hour continuous run. Labels were translated from Vietnamese for this report; the data is unchanged.*

**Periodic health checks.** For the 24-hour continuous run, the team added a script that runs every 2 minutes and checks node state, brokers, HDFS, both streaming jobs, the API, and **micro-batches that have been open for too long without completing**. The last check was added after discovering that a job can hang while still reporting that it is running (Lesson 7).

**Daily reconciliation.** A tool compares real-time and batch document counts for the same day, per source and site, and lists each document that differs.

**Batch operations.** The batch chain has run end to end, but it is currently started by hand, because the DataNode on node 2 has to be paused while it runs (Lesson 8). An automatic 1 a.m. schedule exists but is disabled.

**Not done yet:** Alertmanager and Loki were planned but are not enabled, so alerts currently live only in the health-check script's log.

# 5. Evaluation

## 5.1 Consistency Between Layers

This section evaluates requirements R3 (no double counting) and R4 (consistency between branches).

**Real-time versus batch.** Table 24 compares the document counts of the two branches for 18 December.

**Table 24.** Real-time and batch document counts for 18 December 2026

| Source | Real-time | Batch | Missing |
| --- | ---: | ---: | ---: |
| Tuoi Tre articles | 90 | 90 | 0 |
| VnExpress articles | 48 | 48 | 0 |
| Tuoi Tre comments | 362 | 368 | 6 |
| VnExpress comments | 1,088 | 1,088 | 0 |
| **Total** | **1,588** | **1,594** | **6 (0.38%)** |

All 6 missing comments are explained: they were written between 00:30 and 01:26 but approved only at 08:03–08:05, so they arrived 6.8–7.7 hours late, beyond the 6-hour watermark. The batch counted all 6. The share of Tuoi Tre comments beyond the watermark that day was 6/368 = **1.6%**, close to the 2.2% predicted from the October measurements.

Article counts match exactly, but **article sentiment labels differ** between the branches. For example, Tuoi Tre has 17 negative articles in real time but only 1 in the batch. This difference is by design: the speed layer scores only the summary, the batch scores the whole article. For comments both branches score the same text, so VnExpress matches in both counts and labels.

**Edge cases.** A replay script pushed 2,145 records into Kafka in one run and then counted the outputs (Table 25).

**Table 25.** Edge-case replay results on the cluster

| Scenario | Sent | Result on the cluster | As expected |
| --- | ---: | --- | --- |
| Traffic spike | 2,000 | 2,000 documents | Yes |
| Duplicates (20 documents, each sent 5 times) | 100 | 20 documents | Yes |
| Late by 1–30 hours | 25 | 25 documents in search | Yes |
| Difficult text (emoji, teencode, empty, very long) | 12 | 12 documents | Yes |
| Malformed | 8 | 8 records in the dead-letter queue | Yes |

## 5.2 Performance and Reliability

**Latency (R1).** Measured from sending to Kafka until the API returns the record, 20 samples on the cluster on 12 December, none lost (Table 26).

**Table 26.** Latency from Kafka to the API

| Path | Median | p95 | Maximum |
| --- | ---: | ---: | ---: |
| Search (Elasticsearch) | 61 s | 97 s | 114 s |
| Timeline (MongoDB) | 90 s | 133 s | 135 s |

**Batch duration (R5).** Table 27 gives the duration of each step on all data up to 18 December.

**Table 27.** Duration of each batch step

| Step | Duration |
| --- | ---: |
| Cleaning (reads 304,906 raw records, outputs 250,530 documents) | 548 s |
| Analytics | 682 s |
| Publishing | 284 s |
| **Whole chain** | **about 26 minutes** |

The total includes the gaps between steps. The cleaning step removes 47,911 duplicates, 6,444 replayed test records and 21 malformed records.

**Optimizations.** Table 28 shows which changes actually helped.

**Table 28.** Measured effect of each optimization

| Change | Before | After | Note |
| --- | ---: | ---: | --- |
| Read and write HDFS on the compute node instead of over the network (cleaning) | 1,861 s | 515 s | 3.6× faster |
| Write 1 replica instead of 2 over the network for recomputable data (analytics) | 2,395 s | 506 s | 4.7× faster; recomputable data loses its redundancy |
| Store computed sentiment scores | about 105 min | new documents only | Helps on every run after the first |
| Bucketing and automatic broadcast join (analytics) | 662 s (off) | 682 s (on) | **No measurable difference**; one run per configuration |

Bucketing removes two shuffle stages from the execution plan (Appendix A) but does not make the job faster at this scale. Lesson 6 discusses why.

**Fault tolerance (R2).** Planned test on 12 December, 2 runs of 2,145 records each. No record was lost or duplicated in either run.

- **Run 1:** node 3 happened to lose its network just before the Spark driver and one Kafka broker were deleted. Only one of the three Kafka controllers was left, so Kafka accepted no writes for about 10 minutes. When node 3 came back, Kafka and both streaming jobs recovered without manual work.
- **Run 2:** with all nodes healthy, the Spark driver and one broker were deleted while data was being sent. Writes continued on the other two brokers, and both deleted components recovered in about 29 seconds.

Kafka therefore tolerates the loss of one machine, but not of two at the same time.

Real incident on 18 December: node 2 was completely offline for 40 minutes, from 19:46 to 20:26. Figure 13 shows the cluster metrics during the outage and Table 29 describes how each component behaved.

![](figures/shot-grafana-node2.png)

**Figure 13.** Cluster metrics during the node 2 outage, 18:45–21:30 on 18 December 2026

*Broker and ready-node counts drop and recover; Kafka keeps accepting records throughout. The slowest micro-batch took about 8 minutes, around 20:00. Six of the ten panels are shown, rearranged for legibility. Labels were translated from Vietnamese for this report; the data is unchanged.*

**Table 29.** Component behaviour while node 2 was offline

| Component | What happened |
| --- | --- |
| Kafka | 2 of 3 brokers kept running. 21 partitions were under-replicated but kept accepting writes thanks to the 2-in-sync-replica rule |
| Streaming | No restart. Checkpoint writes slowed down for the first 13 minutes or so, until HDFS declared the missing DataNode dead |
| Crawler | One round failed because Kafka did not acknowledge; the next round resent it with no record lost |
| HDFS | 3 old checkpoint blocks were temporarily unreadable, because their remaining replica had been corrupted by an earlier power cut |
| API | Responded normally at every check |

Kafka handled this failure as designed. HDFS did not fully, because it has only 2 DataNodes.

**24-hour continuous run.** From 07:16 on 18 December to 07:20 on 19 December, the health-check script ran 611 times; the API answered all 611 times; neither streaming job restarted. There were 52 alerts, 48 of which relate to the 4 times node 2 lost its connection. This window started after the team found and fixed the network problem in Lesson 7; earlier that night the sentiment job had hung twice.

**Automated testing.** The test suite has 305 tests covering Spark code, the API, crawlers and deployment configuration; all passed on 19 December. GitHub Actions runs the suite on every pull request.

## 5.3 Analytical Results

**Sentiment distribution.** Comments contain about five times as large a share of negative texts as articles (Table 30).

**Table 30.** Sentiment distribution of articles and comments

| | Positive | Neutral | Negative |
| --- | ---: | ---: | ---: |
| Articles (47,673) | 40.8% | 54.0% | 5.2% |
| Comments (202,857) | 34.2% | 38.4% | 27.4% |

**Gap between press and readers.** Table 31 lists the five topics with the largest gap over the 30 days up to 18 December, where gap = comment score − article score. Figure 14 shows the last seven days.

**Table 31.** Five topics with the largest press–reader gap, 30 days up to 18 December 2026

| Topic | Articles | Comments | Gap | No. of articles | No. of comments |
| --- | ---: | ---: | ---: | ---: | ---: |
| Food safety | +0.36 | −0.06 | −0.41 | 128 | 613 |
| Culture and entertainment | +0.53 | +0.12 | −0.41 | 216 | 1,204 |
| Tax | +0.30 | −0.11 | −0.41 | 218 | 1,500 |
| Banking, exchange and interest rates | +0.42 | +0.02 | −0.40 | 410 | 1,941 |
| Fuel and electricity | +0.47 | +0.12 | −0.35 | 156 | 1,058 |

Among the 10 most-mentioned topics over the last 30 days, public order and security is the only one with a negative average score (−0.22).

**This gap must be read with care.** Part of it may come from the measurement itself: articles are scored in several chunks and averaged, while comments are scored once; journalistic style also differs from spoken language. Comparisons **between topics** are therefore more reliable than the absolute value for any one topic. Measuring the accuracy of the model itself is outside the scope of the project (Section 1.4).

![](figures/shot-gap.png)

**Figure 14.** Press and reader sentiment per topic, 12–18 December 2026

*The reader score (orange) is below the press score (blue) for all 20 topics shown. Labels were translated from Vietnamese for this report; the data is unchanged.*

**Topics, LDA and the entity graph.** Figure 15 shows the topics mentioned most on 18 December.

![](figures/shot-topics.png)

**Figure 15.** Most-mentioned topics on 18 December 2026

*Batch numbers; one document can belong to several topics. Labels were translated from Vietnamese for this report; the data is unchanged.*

- **LDA** finds recognizable word groups without labels (Figure 16), for example "bệnh viện, bác sĩ, y tế" (hospital, doctor, health), "trump, tổng thống, đảng, bầu" (Trump, president, party, election) and "giá, bán, hàng, mua" (price, sell, goods, buy). Some groups are still mixed because text is split into syllables rather than Vietnamese words.
- **PageRank** on the 7-day co-occurrence graph (Figure 17) ranks the United States, Ho Chi Minh City, Donald Trump, Hanoi and China highest. The pair United States–Donald Trump co-occurs most often (90 documents in 7 days).
- **Limitation:** entities are matched by name. "Quốc hội" (National Assembly) may refer to Vietnam's legislature or another country's; the pair National Assembly–Donald Trump (24 documents) shows this ambiguity.

![](figures/shot-lda.png)

**Figure 16.** LDA topics with the most documents on 18 December 2026

*Each topic is labelled with its four highest-weighted terms, in Vietnamese. 15 of the 20 topics are shown; the topic about Trump and the election ranks below them on that day. The axis title was translated for this report; the data is unchanged.*

![](figures/shot-entity-graph.png)

**Figure 17.** Entity co-occurrence graph, 12–18 December 2026

*The 25 entities with the highest PageRank and the 60 strongest links between them; a thicker line means more documents mention both. Names are in Vietnamese: Mỹ is the United States, Trung Quốc is China, Nga is Russia, Nhật Bản is Japan, Hàn Quốc is South Korea, Ấn Độ is India and Quốc hội is the National Assembly.*

# 6. Lessons Learned and Conclusion

## 6.1 Operational Lessons

Each lesson follows the course template [1] and belongs to one of the 11 categories (Table 32). The approaches tried in each lesson are listed in Tables 33–43. The content is based on what actually happened or was measured in the project. Approaches that were only considered and never tried are marked *(considered)*.

**Table 32.** Overview of the 11 lessons

| Lesson | Category | Main point |
| --- | --- | --- |
| 1 | Data Ingestion | Scanning old articles first made comments always arrive late |
| 2 | Data Processing with Spark | Store expensive results instead of recomputing them |
| 3 | Stream Processing | Measure source latency before choosing the watermark |
| 4 | Data Storage | Small files and replication on a high-latency network |
| 5 | System Integration | Cluster service names resolved to the Internet |
| 6 | Performance Optimization | The shuffle disappeared, but the job was not faster |
| 7 | Monitoring & Debugging | A job hung for 37 minutes while reporting it was running |
| 8 | Scaling | Adding a remote machine made the batch slower |
| 9 | Data Quality & Testing | A script reported success but 3,400 records were missing |
| 10 | Security & Governance | How far to protect, and how to respect data sources |
| 11 | Fault Tolerance | Having replicas does not mean being safe |

### Lesson 1: Scan order decides whether data arrives in time

#### Problem Description

- **Context:** in each round the crawler re-scans the comments of articles published in the last 72 hours.
- **Challenge:** the number of VnExpress comments by publication date fell from 1,027 to 443 to 20 over three consecutive days (15–17 December). The crawler reported no error.
- **Impact:** most comments arrived more than 6 hours late, so the real-time chart was nearly empty even though the total number of records collected kept growing.

#### Approaches Tried

**Table 33.** Lesson 1: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| Scan oldest articles first, at most 100 (first version) | No article missed before its 72-hour window closes | With 302 articles queued, only articles 41–72 hours old were ever scanned |
| More articles per round *(considered)* | Covers more articles | More requests, while 3 seconds between requests is a limit the team set itself |
| Scan newest articles first | New comments reach the real-time window in time | Older articles are scanned less often |

#### Final Solution

The crawler sorts newest articles first and scans at most 80 articles per site, with a test for this order. On 18 December the system collected 1,088 VnExpress comments, and all 1,088 appear in the real-time numbers.

#### Key Takeaways

- When you cannot scan everything, the priority order is part of the business logic.
- Monitor data by **publication date**. The total number of records sent still looked healthy while this bug was happening.

### Lesson 2: Store expensive results instead of recomputing them

#### Problem Description

- **Context:** the batch re-reads all data on every run so that late records are counted correctly.
- **Challenge:** scoring 226,105 documents with PhoBERT takes about 105 minutes on 4 cores. Each batch step has a 2-hour limit, so the cleaning step was killed half-way through the first full run.
- **Impact:** re-scoring on every run would add almost two hours to each nightly batch, and every failure would waste that much compute.

#### Approaches Tried

**Table 34.** Lesson 2: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| Re-score everything each run *(original design)* | Simple, stateless | Run time grows with the whole history |
| Process only new days *(considered)* | Fast | Misses late records and edited articles |
| Store scores keyed by a content hash | Correct even for edited articles; only new documents are scored | One more table to manage |

#### Final Solution

Scores are written to a separate table on HDFS, keyed by the SHA-256 hash of the document key, the scored text and the model name. An anti join finds the documents that have no score yet. When the model changes, the key changes, so every document is re-scored automatically.

The model runs in a Python process outside the JVM heap. Each batch executor therefore gets 3 GB of heap plus 2 GB of memory overhead.

Result: the cleaning step over all data now takes 548 seconds. After several power cuts and hangs, no score had to be recomputed.

#### Key Takeaways

- Move expensive computation into its own table, with a key that captures everything that affects the result.
- For UDFs that run machine-learning models, it is the memory overhead that must grow, not the heap.

### Lesson 3: Measure source latency before choosing the watermark

#### Problem Description

- **Context:** Tuoi Tre moderates comments before showing them, so the time between writing and the crawler seeing a comment ranges from minutes to hours.
- **Challenge:** a short watermark drops data from the real-time view; a long one makes Spark hold more state.
- **Impact:** the original 2-hour value would have dropped about one sixth of Tuoi Tre comments.

#### Approaches Tried

**Table 35.** Lesson 3: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| 2-hour watermark *(computed from measurements)* | Little state | Drops 16.7% of Tuoi Tre comments (measured on 490 comments) |
| 6-hour watermark | Drops only 2.2% | State is kept three times longer |
| Chain deduplication and windowing in one query | Fewer components | Not allowed by Spark 4.0.4 in update mode |

#### Final Solution

A 6-hour watermark, with deduplication and windowing as two separate queries, each with its own checkpoint. Window results are overwritten by key with **absolute values**, so re-running a micro-batch never adds the same records twice.

In production on 18 December, 6 of 368 Tuoi Tre comments arrived too late, i.e. **1.6%** against the predicted 2.2%. All 6 were written after midnight and approved only at 8 a.m. The batch added all 6 back.

#### Key Takeaways

- The watermark is a decision based on measurements of the data source.
- Here the delay comes from the newsroom's working hours. Crawling more often cannot shorten it, so the batch layer is still needed.

### Lesson 4: Small files and replication on a high-latency network

#### Problem Description

- **Context:** the clean tables are partitioned by day (232 days) and into 16 buckets.
- **Challenge:** the number of files equals days × buckets × writing tasks. The clean zone holds 8,333 files for 839 MB, about 100 KB per file, while the default HDFS block is 128 MB.
- **Impact:** each file needs several round trips to the NameNode and DataNodes. With 150 ms latency, writing alone took hours on the first run.

#### Approaches Tried

**Table 36.** Lesson 4: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| 2 replicas for all data | Uniform safety | Every small file is written over the Internet; analytics took 2,395 s |
| Fewer shuffle partitions, commit algorithm v2 | Fewer files and fewer renames | Commit v2 can leave partial files if a job fails |
| Replication factor per data type | Fast, original data still protected | Losing a machine means recomputing derived tables |

#### Final Solution

- Data that **cannot be recomputed or is very expensive to recompute** (raw data, the sentiment score table) keeps 2 replicas.
- **Recomputable** data (clean data, analytical results) keeps 1 replica, written on the compute node itself.
- Data is grouped by bucket before writing, so each task does not open a file in every bucket.

With 1 replica written on node 4, the analytics step takes 506 seconds; with 2 replicas written over the network it took 2,395 seconds. All data uses Snappy-compressed Parquet; raw data takes only 216 MB.

#### Key Takeaways

- Estimate the number of files before choosing partitions and buckets. At this data size, monthly instead of daily partitions would make more sense; this is the team's next fix.
- The replication factor should follow the value of the data rather than one number for everything.

### Lesson 5: Cluster service names resolved to the Internet

#### Problem Description

- **Context:** components inside the cluster find each other through Kubernetes internal service names.
- **Challenge:** the streaming driver on node 3 got "Connection refused" when calling the NameNode, while the same image worked on other machines.
- **Impact:** neither streaming job could start.

#### Approaches Tried

**Table 37.** Lesson 5: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| Let the operator restart the driver | No manual work | The error repeats, because the cause is the machine, not the pod |
| Hard-code IP addresses in the configuration *(considered)* | Avoids DNS | Pod IPs change on every restart |
| Compare name resolution across nodes | Showed that only node 3 returned a public IP | Requires logging into each machine |

#### Final Solution

The network where node 3 sits added an extra search domain ending in ".host". Because this is a public top-level domain, internal service names were extended with it and resolved to an address on the Internet. Removing that search domain made both jobs run again immediately.

The first fix only lasted until the next reboot. In the early hours of 18 December node 3 rebooted and the error came back exactly as before.

#### Key Takeaways

- Pods inherit part of the host's DNS configuration. Personal machines on home networks can carry unexpected settings.
- A fix is not finished until it is captured in a script or permanent configuration.

### Lesson 6: A better plan does not always run faster

#### Problem Description

- **Context:** the team bucketed the article and comment tables by article ID so that joining them needs no shuffle.
- **Challenge:** it was unclear whether the technique was worth the cost of the extra files.
- **Impact:** without measurement, the report could easily claim an improvement that does not exist.

#### Approaches Tried

**Table 38.** Lesson 6: configurations measured

| Approach | Analytics step, data up to 18 Dec | Execution plan |
| --- | ---: | --- |
| Bucketing and automatic broadcast enabled | 682 s | No data exchange (Exchange) stage |
| Both disabled | 662 s | Two Exchange stages |

Both runs used the same data on the same cluster, one run per configuration.

#### Final Solution

The team kept bucketing because the tables remain correct and the join may grow, but does not count it as an improvement. The changes with a clear effect were storing sentiment scores (Lesson 2) and moving data next to the computation (Lesson 8).

The most plausible explanation: with 250 thousand documents and all executors on node 4, a shuffle is just a copy within one machine and is already cheap.

#### Key Takeaways

- The execution plan shows **what** Spark does; the clock shows **how much** it costs. You need both.
- Find the bottleneck before choosing a technique. Here the bottleneck was writing files over the network.

### Lesson 7: "Running" does not mean making progress

#### Problem Description

- **Context:** in the early hours of 18 December the system started its continuous run, checked by a script every 2 minutes.
- **Challenge:** the sentiment job hung for 37 minutes, then restarted on its own, and hung again that morning. While it hung, the pod stayed in the Running state and the log showed no error.
- **Impact:** real-time numbers were up to 37 minutes behind and monitoring did not point to the cause.

#### Approaches Tried

**Table 39.** Lesson 7: approaches tried

| Approach | Result |
| --- | --- |
| Check logs and pod state | No error visible |
| Ping between machines with the default packet size | Succeeded, so the team first wrongly concluded it was a transient network glitch |
| Take a thread dump and inspect TCP queues while the job was hung | The driver kept resending exactly 1,293 bytes that never arrived |
| Ping with each packet size in turn | **IP packets of exactly 1,395 bytes were dropped 100% of the time**; smaller and larger packets got through |

#### Final Solution

TCP retransmits a segment with the same size, so a segment that falls exactly on the dropped size hangs the connection forever. The team used iptables to cap the TCP maximum segment size (MSS) at 1,240 bytes, so that no TCP packet reaches the dropped size.

The monitoring script gained an extra check: micro-batches that have been open for a long time without completing. After the fix, both jobs ran for 24 hours without a restart.

The team still does not know why ZeroTier drops packets of exactly this size.

#### Key Takeaways

- Monitor **progress**, not just state.
- On overlay networks, test many packet sizes. The default size and the maximum size can both pass while a size in between is dropped.
- Collect evidence while the failure is happening. Restarting immediately destroys the clues.

### Lesson 8: Adding a remote machine made the batch slower

#### Problem Description

- **Context:** the cluster has 4 very different machines, from 8 GB to 128 GB of RAM, in several locations.
- **Challenge:** a batch that used both node 2 and node 4 was slow and sometimes failed because the network link to node 2 was unstable.
- **Impact:** cleaning took 1,861 seconds; analytics failed after timing out 4 times on a 60-second block read.

#### Approaches Tried

**Table 40.** Lesson 8: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| Scale out: HDFS and compute on 2 machines | More capacity, a second replica | Every read and write pays 150 ms; one machine dropping out fails the job |
| Scale up: move the batch to the 128 GB machine | Cleaning drops to 515 s, stable | That machine becomes a single point of failure |
| Pin the driver to one machine | Predictable | Node 2 going offline stalls the batch |

#### Final Solution

- The **batch** runs entirely on node 4, next to the data. The DataNode on node 2 is paused while the batch runs and restarted afterwards to keep the second replica.
- **Kafka** still spans 3 machines, because there the goal is fault tolerance, not speed.
- Each pod has resource limits per machine. There is no autoscaling, because the number of machines is fixed.

#### Key Takeaways

- Scaling out is only faster when the network between machines is fast enough for the amount of data exchanged.
- Distributing for **fault tolerance** and distributing for **speed** are different goals and must be decided separately for each component.

### Lesson 9: Finishing does not mean everything was sent

#### Problem Description

- **Context:** historical data was loaded into Kafka with the command-line producer that ships with Kafka.
- **Challenge:** the script exited normally but about 3,400 records were missing. Elsewhere, LDA returned fragments such as "kh ng" and "th ng" even though all tests passed.
- **Impact:** 813 Tuoi Tre articles and many comments were missing from the results; the LDA topics were unreadable.

#### Approaches Tried

**Table 41.** Lesson 9: approaches tried

| Approach | Result |
| --- | --- |
| Trust the script's exit code | Did not detect the problem |
| Compare record counts in the source files, Kafka and the clean zone | Immediately showed the missing range |
| Reload everything *(considered)* | Correct but slow |
| Reload only the 40,000-record range that contained the gap | Fast; the batch removed the resulting duplicates |

#### Final Solution

- The producer was configured to wait longer, and the script now counts the records in Kafka and fails if the numbers do not match.
- Java regular expressions do not treat accented letters as word characters by default, so LDA split "không" into "kh" and "ng". The team enabled Unicode mode for the expression and added tests with accented Vietnamese sentences.
- The two branches can be reconciled every day with the reconciliation tool (Section 4.3). On 18 December they differed by 0.38%, with every record explained.
- There are now 305 tests, covering Spark code, the API, crawlers and deployment configuration.

#### Key Takeaways

- Reconcile counts wherever data moves from one system to another.
- Test data must look like real data. Tests that only use unaccented text would never catch this bug.

### Lesson 10: Protecting the system and respecting data sources

#### Problem Description

- **Context:** the system stores comments written by real people, runs on personal machines, and its source code is public.
- **Challenge:** passwords and commenters' identities must not leak. From 12 December VOZ also enabled bot protection.
- **Impact:** a password pushed to Git is exposed forever. Bypassing bot protection goes against the site owner's wishes.

#### Approaches Tried

**Table 42.** Lesson 10: issues, choices and trade-offs

| Issue | Choice | Trade-off |
| --- | --- | --- |
| Passwords | Kubernetes Secrets; machine-specific configuration files kept out of Git | Secrets must be created by hand when building the cluster |
| Commenter identity | Store only a SHA-256 hash of the user ID | Users can still be counted, but anyone with the original ID can hash it to match |
| HDFS write permissions between Spark and Hive | ACLs per directory instead of opening permissions to everyone | A missing permission on the score directory once broke the batch |
| VOZ blocking bots | Drop the source; do not impersonate a browser | Lose the forum source |

#### Final Solution

- MongoDB and Elasticsearch require authentication; Elasticsearch uses TLS. Crawlers, the API and HDFS run as non-root users, and the batch orchestrator has its own Role with limited permissions.
- The crawler reads robots.txt, spaces out requests, and each site is crawled from a single machine.
- **Not done:** Kafka and HDFS have no authentication, the dashboard has no login, and there is no audit log. These services currently rely on the ZeroTier network admitting only team members. That is enough for a course project, not for production.

#### Key Takeaways

- Hashing user IDs is only partial anonymization. A secret key in the hash would make it stronger.
- Documenting the security work not done matters as much as documenting what was done.

### Lesson 11: Having replicas does not mean being safe

#### Problem Description

- **Context:** the cluster runs on personal machines with household power and networks.
- **Challenge:** on 17 December node 4 lost power twice and hung twice; on 18 December node 2 lost its connection 5 times.
- **Impact:** after one power cut, HDFS reported thousands of missing blocks.

#### Approaches Tried

**Table 43.** Lesson 11: approaches tried

| Approach | Gain | Cost |
| --- | --- | --- |
| Delete the reported missing blocks to make HDFS healthy again *(considered)* | Fast | May delete data that is actually fine |
| Check that all DataNodes have re-registered before acting | Data preserved | Takes time to diagnose |
| 3 replicas for Kafka | Losing 1 broker still allows writes | Three times the storage; losing 2 brokers stops writes |

#### Final Solution

During that power cut one DataNode had not re-registered with the NameNode. Restarting its pod brought every block back, with nothing lost. The first power cut of that day had done real damage: 127 files of a clean table that was being written at that moment were corrupted. That table was deleted and rebuilt; the raw data was intact.

Final configuration: Kafka keeps 3 replicas with at least 2 in sync, Spark recovers from checkpoints, and the batch is split into steps whose outputs are stored. As a result, when node 2 was offline for 40 minutes, data kept flowing and the API kept answering (Section 5.2).

That incident also exposed a gap: 3 checkpoint blocks that were thought to have 2 replicas actually had one corrupted replica since the previous power cut. When node 2 dropped out, they could not be read until it came back.

#### Key Takeaways

- A "missing" block is not necessarily lost. Check before deleting.
- The replication factor on paper differs from the number of readable replicas. Check for corrupted replicas regularly.
- Planned failure tests (deleting pods and brokers) show how the system recovers before a real incident does.

## 6.2 Conclusion

VietPulse runs a complete Lambda pipeline, from ingestion to dashboards, on a 4-machine Kubernetes cluster connected over the Internet. The system meets the technology requirements of the course and covers all 6 groups of Spark techniques (Appendix A). Table 44 compares the results with the metrics set in Section 1.3.

**Table 44.** Results against the requirements of Section 1.3

| ID | Requirement | Target | Result | Assessment |
| --- | --- | --- | --- | --- |
| R1 | Freshness | under 5 minutes | Median 90 s, maximum 135 s (20 samples) | Met |
| R2 | No data loss on failure | 0 records | 0 records across 2 runs of 2,145 records each; no record lost while node 2 was offline for 40 minutes | Met |
| R3 | No double counting | 0 | 100 duplicate sends produced exactly 20 documents; T moves inside a transaction | Met |
| R4 | Consistency between branches | Every difference explained | 6 of 1,594 missing (0.38%), all beyond the watermark | Met |
| R5 | Nightly batch | Automatic, before 07:00 | Whole chain runs in 26 minutes, but is started by hand | Partly met |
| R6 | Volume | Several million records | 304,906 raw records | Not met |
| R7 | Source coverage | 3 source types | 2 types (articles, comments) from 2 sites | Not met |
| R8 | Respect for sources | Mandatory | robots.txt followed, 3–5 s between requests, VOZ dropped when it blocked bots | Met |

R6 and R7 were missed for the same reason: the team chose polite crawling and did not bypass bot protection. At 5 seconds per request, one million comments need almost 4 days of non-stop crawling for one site.

On the analytical side, the system shows that comments are more negative than articles on every topic the dashboard displayed for the last 7 days, and that over 30 days the gap is largest for food safety, culture and entertainment, and tax. This should be read with care, because articles and comments are scored differently.

The team's biggest lesson came from running a distributed system over a high-latency network on unreliable machines: many textbook choices (scaling out, multiple replicas for all data, bucketing) only pay off when the network allows it, and only real measurements tell you whether it does.

## 6.3 Future Work

- **Operations:** put the batch chain on an automatic schedule; persist the MSS rule so it survives reboots; enable Alertmanager and Loki.
- **Availability:** add replicas for the NameNode, MongoDB and Elasticsearch; allow the streaming drivers to move to other nodes.
- **Analytical quality:** segment Vietnamese words before LDA; disambiguate entities with the same name.
- **Data:** spread the crawl quota evenly across categories; add sources whose API terms allow long-term storage; switch to monthly partitions to reduce small files.

## 6.4 Team Contributions

Table 45 lists the main work completed by each member. The cover page gives each member's assigned role.

**Table 45.** Main contributions of each member

| Member | Area | Main contributions |
| --- | --- | --- |
| Nguyễn Hoàng Thái | Team lead, NLP/ML, batch, serving | System design, data contracts, code review and integration. Crawler library and VnExpress historical data. PhoBERT export to ONNX and the shared scoring library. Final version of the three batch steps: scoring, topic and entity tagging, press–public gap, LDA, PageRank and the T boundary. API, Streamlit dashboard and Grafana dashboard. Cluster operation (node 4), latency, fault-tolerance and reconciliation tests. Report. |
| Phạm Ngọc Thạch | Platform, streaming | k3s foundation and the deployment of Kafka, HDFS, Hive Metastore, MongoDB, Elasticsearch and the Spark Operator. Container images and the release workflow. Raw archive job; deduplication and window queries of the speed layer. First version of the batch steps and the batch lock. Scheduled crawler publisher with durable state. Verification scripts, integration tests and runbooks. Hosting of node 1. |
| Phạm Lê Minh Quang | Streaming | Record validation rules shared by both branches. Document query of the speed layer: normalization, Elasticsearch index and writes, dead-letter queue. Tests and documentation of this query. Demo scenario. Hosting of node 2. |
| Đặng Xuân Đạt | Data processing, historical data | Comparison of HDFS and MinIO for long-term storage. Text normalization library used by both branches. Shortlist of sentiment models. Tuoi Tre historical data: crawler improvements, tests and the crawl itself. Hosting of node 3. |
| Nguyễn Văn Thắng | Data ingestion, presentation | Survey of the news sources. Crawling of news data together with Nguyễn Hoàng Thái and Đặng Xuân Đạt. Slide plan, charts for the presentation and slides. |

# References

1. Trần Việt Trung. IT4043E Big Data Storage and Processing, Guidelines for Milestone Project. https://datalab.vn/teaching/it4043e-big-data-storage-and-processing
2. N. Marz, J. Warren. Big Data: Principles and Best Practices of Scalable Realtime Data Systems. Manning, 2015.
3. J. Kreps. Questioning the Lambda Architecture. O'Reilly Radar, 2014. https://www.oreilly.com/radar/questioning-the-lambda-architecture/
4. Apache Spark. Structured Streaming Programming Guide. https://spark.apache.org/docs/latest/streaming/
5. Apache Kafka. Documentation. https://kafka.apache.org/documentation/
6. Apache Hadoop. HDFS Architecture Guide. https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html
7. D. Q. Nguyen, A. T. Nguyen. PhoBERT: Pre-trained language models for Vietnamese. Findings of EMNLP 2020.
8. wonrax/phobert-base-vietnamese-sentiment model. https://huggingface.co/wonrax/phobert-base-vietnamese-sentiment
9. D. M. Blei, A. Y. Ng, M. I. Jordan. Latent Dirichlet Allocation. Journal of Machine Learning Research, 3, 2003.
10. L. Page, S. Brin, R. Motwani, T. Winograd. The PageRank Citation Ranking: Bringing Order to the Web. Stanford InfoLab, 1999.
11. MongoDB. Transactions. https://www.mongodb.com/docs/manual/core/transactions/
12. Strimzi. Kafka on Kubernetes. https://strimzi.io/documentation/
13. K3s. Lightweight Kubernetes. https://docs.k3s.io/
14. YouTube API Services. Developer Policies, Section III.E. https://developers.google.com/youtube/terms/developer-policies

# Appendix A · Spark Requirements Mapping

Table 46 maps the 6 groups of Spark techniques in the course guideline to their implementation. The "Location" column gives files and functions; the "Evidence" column gives tests or measurements.

**Table 46.** Spark techniques and their implementation

| Group | Technique | Implementation | Location | Evidence |
| --- | --- | --- | --- | --- |
| 1. Complex Aggregations | Window function | Latest version per document with `row_number`; daily entity rank | `jobs/batch.py`: `clean_records`, `entity_rank` | `tests/test_batch_processing.py` |
| | Pivot | Press–public gap, pivoted by source group | `jobs/batch.py`: `daily_gap` | `test_daily_views_follow_contract` |
| | Multi-dimensional aggregation | By day, source, site, topic, entity, LDA; 5-minute windows | `daily_source`, `daily_topic`; `jobs/speed_window.py` | `tests/test_speed_window.py` |
| | Not used | Unpivot; user-defined aggregate functions (UDAF) | | |
| 2. Advanced Transformations | Multi-stage pipeline | Clean → analytics → publish, with a lock against concurrent runs | `infra/scripts/processing_control.py` | `tests/test_processing_control.py` |
| | UDF | Text normalization, PhoBERT ONNX scoring, dictionary tagging | `score_documents`, `tag_documents`; `common/` | `tests/test_tagging.py` |
| | Higher-order functions, complex types | Entity pairs with `transform`, `slice`, `flatten`; topic arrays, sentiment struct | `entity_edges` | `test_entity_graph_and_pagerank` |
| 3. Join Operations | Sort-merge join on bucketed tables | Comments joined to articles on `article_key` | `write_source_tables`, `tag_documents` | `test_bucketed_article_comment_join_needs_no_shuffle` |
| | Broadcast join | Entity type table | `entity_rank` | Plan shows `BroadcastHashJoin` |
| | Anti join | Find documents without a score | `score_documents` | `test_scores_are_reused_on_rerun` |
| 4. Performance Optimization | Partition pruning | Filter on `event_date`, the partition column | `jobs/batch.py`: `read_clean` | |
| | Bucketing | `bucketBy(16, "article_key")`, Hive Metastore | `write_source_tables` | as in group 3 |
| | Cache, checkpoint | `cache` for reused tables; `localCheckpoint` cuts the PageRank loop lineage | `jobs/batch.py` | |
| | Execution plan | Plans with bucketing on and off (below) | | `docs/evidence/batch-perf.jsonl` |
| 5. Streaming Processing | Output modes | append (raw data, documents), update (windows) | `jobs/raw_ingest.py`, `jobs/speed_sentiment.py` | `tests/test_raw_ingest.py`, `tests/test_speed_sentiment.py` |
| | Watermark, state | `withWatermark("event_time", "6 hours")`, `dropDuplicatesWithinWatermark` | `jobs/speed_window.py` | `tests/test_speed_window.py` |
| | Exactly-once | Separate HDFS checkpoint per query, file sink, `foreachBatch` writing absolute values | | `docs/evidence/fault-k3s.md` |
| | Not used | Complete mode | | |
| 6. Advanced Analytics | MLlib | LDA with 20 topics | `lda_topics` | `test_daily_views_follow_contract` |
| | Graph | 7-day PageRank written with DataFrames instead of GraphFrames | `entity_rank` | `test_entity_graph_and_pagerank` |
| | Time series, deep learning | Daily metrics; PhoBERT ONNX in both branches | | `docs/evidence/README.md` |

**Deduplication and 5-minute windows** (`jobs/speed_window.py`), two separate queries:

```python
# Query 1: deduplication
prepared.withWatermark("event_time", "6 hours").dropDuplicatesWithinWatermark(["document_id"])

# Query 2: windowed counts
scored.withWatermark("event_time", "6 hours")
      .groupBy(F.window("event_time", "5 minutes"), "source", "site")
      .agg(F.count("*").alias("total"), ...)
```

**Score only documents without a score** (`jobs/batch.py`):

```python
# score_key = sha256(document_id, scored text, model name)
pending = pending.join(spark.read.parquet(scores_path).select("score_key"), "score_key", "left_anti")
```

**Press–public gap pivot** (`jobs/batch.py`, `daily_gap`):

```python
scores.select("date", F.explode("topics").alias("topic_key"), "score", group.alias("group"))
      .groupBy("date", "topic_key")
      .pivot("group", ["press", "comment", "voz"])
      .agg(F.avg("score").alias("score"), F.count("score").alias("n"))
```

**Moving T inside one transaction** (`jobs/batch.py`, shortened):

```python
with session.start_transaction(write_concern=WriteConcern(w="majority", j=True)):
    replace_all(database.batch_daily, documents, session=session)
    database.rt_window.delete_many({"window_end": {"$lte": boundary}}, session=session)
    database.meta.replace_one({"_id": "T"}, {"_id": "T", "T": boundary, ...}, upsert=True, session=session)
```

**Execution plan of the comment–article join**, taken on the test-suite data and shortened. Both `Exchange` stages disappear when bucketing is on; a test checks this on every CI run.

```text
Bucketing on                                 Bucketing off
SortMergeJoin [article_key]                  SortMergeJoin [article_key]
:- Sort                                      :- Sort
:  +- FileScan clean_comments                :  +- Exchange hashpartitioning(article_key)
:     Bucketed: true                         :     +- FileScan clean_comments
+- Sort                                      +- Sort
   +- FileScan clean_articles                   +- Exchange hashpartitioning(article_key)
      Bucketed: true                               +- FileScan clean_articles
```

# Appendix B · Reproduction Procedure

**Development environment** (one machine, Docker Compose, at least 8 GB of RAM for Docker):

```bash
python -m venv .venv
.venv\Scripts\activate            # Linux, macOS: source .venv/bin/activate
pip install -e ".[crawler,dev]"
pytest                             # 305 tests
docker compose up -d --build       # Kafka, Spark, MongoDB, Elasticsearch, Kibana
docker compose exec spark spark-submit docker/spark-dev/smoke_test.py
python -m crawlers.sample --out data/samples --interval 3   # test crawl
```

**Building the k3s cluster**, following the runbooks in Table 47 in order:

**Table 47.** Runbooks for building the k3s cluster

| Step | Document |
| --- | --- |
| 1. Fill in per-machine configuration | `infra/docs/env-configuration.md` (file `infra/.env`, not committed) |
| 2. Set up k3s, Kafka, HDFS, Hive, MongoDB, Elasticsearch, monitoring | `infra/docs/cluster-runbook.md` |
| 3. Run the streaming jobs and the batch chain | `infra/docs/processing-runbook.md` |
| 4. Deploy the API and Streamlit | `infra/docs/app-runbook.md` |
| 5. Load historical data | `infra/docs/backfill.md` |

Kubernetes manifests are in `k8s/` (shared configuration in `k8s/base`, overlay in `k8s/overlays/multi-node`). All component versions are in `infra/versions.yaml`. Each layer has a check script `infra/scripts/verify-*.sh`.

**Raw evidence used in this report** is in the directory `docs/evidence/` (Table 48).

**Table 48.** Evidence files

| Content | File |
| --- | --- |
| Kafka → API latency on the cluster | `latency-k3s.json` |
| Edge-case replay | `replay-k3s.json` |
| Fault-tolerance tests | `fault-k3s.md` |
| Batch duration before and after optimization | `batch-perf.jsonl` |
| Real-time versus batch reconciliation, 18 Dec | `reconcile-2026-12-18.json`, `rt-2026-12-18.json` |
| 24-hour continuous run | `soak-24h.txt`, Grafana screenshots in `node2-mat-ket-noi/`, `24h-*` |
| Original screenshots with Vietnamese labels | `dashboard-k3s-*.png`, `24h-chieu/grafana-k3s.png`, `node2-mat-ket-noi/grafana-k3s.png` |
| Operational incident log (Vietnamese) | `su-co-van-hanh.md` |
| Source survey and comment latency (Vietnamese) | `docs/m1.5-nguon-du-lieu.md` |

# Appendix C · Data Contracts and Code Names

The body of the report uses descriptive names. Tables 48–52 map them to the names used in the source code. The full data contracts are in `contracts/batch-serving.md` and `contracts/envelope.schema.json`.

**Table 49.** Repository structure

| Directory | Content |
| --- | --- |
| `common/` | Logic shared by crawlers and both branches: envelope, text normalization, sentiment scoring, tagging |
| `crawlers/` | Article and comment crawlers, historical backfill, replay, latency measurement |
| `jobs/` | Spark jobs: `raw_ingest.py`, `speed_sentiment.py`, `speed_window.py`, `batch.py` |
| `api/`, `dashboards/` | FastAPI service merging at T, Streamlit dashboard |
| `contracts/` | Data contracts |
| `reference/` | Topic dictionary (`topics.csv`) and entity dictionary (`entities.csv`) |
| `k8s/`, `infra/` | Manifests, cluster setup and check scripts, runbooks |
| `tests/` | pytest test suite |

**Table 50.** Envelope fields in the code

| Name in the report | Field | Example |
| --- | --- | --- |
| Source type | `source` | `news_article`, `news_comment`, `voz_post` |
| Record ID | `record_id` | `vnexpress:5133904` |
| Event time | `event_time` | `2026-10-18T13:15:24Z` |
| Ingestion time | `ingest_time` | `2026-10-18T14:57:35Z` |
| Schema version | `schema_version` | `1` |
| Payload | `payload` | source-specific object |
| Document key | `document_id` = `source:record_id` | `news_article:vnexpress:5133904` |
| Article ID | `article_key` = `site:article_id` | `vnexpress:5133904` |

Raw form of Sample 2 (Section 2.1):

```json
{
  "source": "news_comment",
  "record_id": "tuoitre:478b2913-313d-422e-b2c8-bad316e9e5b6",
  "event_time": "2026-10-21T08:41:27.593343Z",
  "ingest_time": "2026-10-24T14:22:53.091609Z",
  "schema_version": 1,
  "payload": {
    "site": "tuoitre",
    "comment_id": "478b2913-313d-422e-b2c8-bad316e9e5b6",
    "article_id": "100261020104753847",
    "parent_id": null,
    "content": "Phòng trọ mình tối như hũ nút, đọc bài xong thấy lo quá, khéo ít nữa lại quên luôn đường về nhà trọ mất thôi!",
    "author_hash": "5b7ff6f935f5f449",
    "likes": 0,
    "published_time": "2026-10-21T09:26:02.395350Z"
  }
}
```

**Table 51.** Jobs and Kafka topics in the code

| Name in the report | Name in the code |
| --- | --- |
| Raw archive job | `raw-ingest` (`jobs/raw_ingest.py`) |
| Real-time sentiment job | `speed-sentiment` (`jobs/speed_sentiment.py`, `jobs/speed_window.py`) |
| Cleaning, analytics, publishing steps | `batch-clean`, `batch-analytics`, `batch-publish` (`jobs/batch.py`) |
| New-data topics | `raw.news.articles`, `raw.news.comments`, `raw.forum.posts` |
| Historical-data topic | `raw.backfill` |
| Dead-letter queue | `dlq.raw` (Kafka), `vp-dlq` (Elasticsearch) |

The storage zones in Table 52 are relative to the root `hdfs://…/vietpulse`, set by the parameter `VP_DATA_ROOT`.

**Table 52.** Storage zones on HDFS

| Name in the report | Path, tables | Replicas |
| --- | --- | --- |
| Raw data | `/raw`, partitioned by `topic`, `ingest_date` | 2 |
| Sentiment score table | `/scores` | 2 |
| Clean data | `/clean/documents`; Hive tables `clean_articles`, `clean_comments` (16 buckets by `article_key`), `clean_forum_posts` | 1 |
| Analytical results | `/curated`: `curated_doc_scores`, `curated_daily_source`, `curated_daily_topic`, `curated_daily_gap`, `curated_lda_topics`, `curated_entity_graph`, `curated_entity_rank` | 1 |

**Table 53.** Serving-layer names in the code

| Name in the report | Name in the code |
| --- | --- |
| Counts per 5-minute window | MongoDB `rt_window` |
| Batch daily counts | MongoDB `batch_daily` |
| Topic, gap, LDA, graph and entity-rank views | MongoDB `batch_topic_daily`, `batch_gap_daily`, `batch_lda_topics`, `batch_entity_graph`, `batch_entity_rank` |
| Batch run log | MongoDB `batch_runs` |
| T boundary | MongoDB `meta`, `_id = "T"` |
| Documents for search | Elasticsearch `vp-docs` |
| Model names in the speed layer and batch | `phobert-onnx-v1`, `phobert-v1` |

**Node labels used for pod placement** share the prefix `vietpulse.io/`, for example `vietpulse.io/data`, `vietpulse.io/streaming` and `vietpulse.io/control`; they are declared in the manifests under `k8s/base`.
