# Hợp đồng dữ liệu: batch layer và serving layer

Chốt ngày 06/12/2026 · Người chốt: Thái · Áp dụng cho tuần rush 07–13/12/2026

File này quy định dữ liệu đi từ `/raw` qua `/clean`, `/curated`, rồi tới MongoDB và Elasticsearch: tên bảng, tên cột, kiểu, khóa và ai ghi. Đạt viết batch-clean, batch-analytics, batch-publish theo file này. Thái viết speed layer, API và Streamlit cũng theo file này. Chỉ Thái được sửa file; ai cần đổi thì nhắn Thái.

Envelope trong Kafka vẫn theo `contracts/envelope.schema.json` và `common/envelope.py`, không đổi.

## 0. Điều chỉnh ngày 12/12/2026 (đội còn Thái và Đạt)

Code trong `jobs/batch.py` theo file này, trừ các điểm sau. Mục nào dưới đây khác phần sau thì mục này đúng.

| Mục | Bản 06/12 | Bản đang chạy | Lý do |
| --- | --- | --- | --- |
| 4 | Ba bảng clean | Thêm `VP_DATA_ROOT/clean/documents` (mọi nguồn, có cột điểm) là nguồn chính của analytics và publish. Ba bảng `clean_articles`, `clean_comments`, `clean_forum_posts` vẫn ghi bằng `saveAsTable`, hai bảng đầu bucket 16 theo `article_key` | Một bảng chung đơn giản cho các bước sau; bảng bucket dùng cho join bình luận với bài báo |
| 4 | Chấm lại mọi lần | Điểm lưu đệm ở `VP_DATA_ROOT/scores`, khóa là `sha256(document_id, văn bản chấm, model)` | PhoBERT chậm; lần chạy sau chỉ chấm tài liệu mới hoặc đã sửa |
| 2 | Bài báo chia đoạn 256 token | Đoạn khoảng 180 từ, tối đa 3 đoạn mỗi bài | Giới hạn thời gian chấm của bài rất dài |
| 4 | "Đọc partition ingest_date mới" | Đọc toàn bộ `/raw` mỗi lần, ghi đè mọi ngày trước T | Đúng với bản ghi đến muộn, không cần nhớ lần chạy trước |
| 5 | CSV chép lên `VP_DATA_ROOT/reference/` | CSV đóng vào image tại `/opt/vietpulse/reference` (tham số `--reference-dir`) | Bớt một bước thao tác trên cụm |
| 5 | Broadcast join alias | Regex biên dịch sẵn trong UDF | Văn bản bài báo dài; tách n-gram rồi join tốn hơn nhiều |
| 6 | `curated_entity_graph` bằng GraphFrames | Cạnh tính bằng Spark SQL; PageRank viết bằng join DataFrame, cùng công thức GraphFrames (reset 0,15, tổng hạng bằng số đỉnh), lặp 15 vòng | Chưa xác minh được GraphFrames chạy với Spark 4.0.4; không thêm phụ thuộc lúc gần hạn |
| 6 | `curated_entity_rank` | Thêm `entity_type` (broadcast join với `entities.csv`) và `rank_in_day` (hạng trong ngày, window function) | Hữu ích cho dashboard; trường thêm không làm hỏng API |
| 6 | LDA trên từ | LDA trên âm tiết và cặp âm tiết, bỏ từ dừng, vocab 5.000, huấn luyện trên tối đa 50.000 tài liệu | Không có bước tách từ tiếng Việt trong batch |
| 6 | `curated_doc_scores` | Thêm cột `lda_key` | Để đếm `dim = lda` |
| 7 | `batch_daily` trong transaction cùng mọi view | Chỉ `batch_daily`, dọn `rt_window` và `meta.T` nằm trong transaction; các view chỉ có ở batch ghi theo `_id` trước đó rồi xóa bản cũ của ngày được tính lại | Transaction MongoDB có giới hạn thời gian; các view này không gộp theo T |
| 7 | `meta`: T, run_id, finished_at | Như cũ, `_id = "T"` | |
| Nguồn | VOZ là nguồn bắt buộc | VOZ chặn bot bằng Cloudflare từ 12/12/2026; crawler `voz` để tạm dừng, backfill không có VOZ. `n_voz`, `voz_score` có thể bằng 0/null | Không vượt cơ chế chặn bot |

## 1. Quy ước chung

| Mục | Quy ước |
| --- | --- |
| Thời gian | Cột timestamp lưu theo UTC. Spark đặt `spark.sql.session.timeZone=UTC`. |
| Ngày | `event_date` và `date` là ngày theo giờ Việt Nam (`Asia/Ho_Chi_Minh`), kiểu string `YYYY-MM-DD`. Tính bằng `date_format(from_utc_timestamp(event_time, 'Asia/Ho_Chi_Minh'), 'yyyy-MM-dd')`. |
| Mốc T | 00:00 giờ Việt Nam của ngày ngay sau ngày cuối đã xử lý, lưu dạng UTC. Ví dụ xử lý xong ngày 2026-12-10 thì T = `2026-12-10T17:00:00Z`. |
| Khóa tài liệu | `document_id = source:record_id`, ví dụ `news_article:vnexpress:5133904`. Trùng với key Kafka và `_id` trong `vp-docs`. |
| Khóa bài báo | `article_key = site:article_id`, ví dụ `vnexpress:5133904`. Bằng `record_id` của bài; bình luận ghép từ `payload.site` và `payload.article_id`. |
| Thư mục gốc | Biến môi trường `VP_DATA_ROOT`. Dev: `/workspace/data`. Cụm: `hdfs://hdfs-namenode.storage.svc.cluster.local:8020/vietpulse`. Không hardcode. |
| Catalog | Spark 4.0.4, Hive Metastore 4.0.1, database `vietpulse`. Bảng ghi bằng `saveAsTable` với `path` nằm dưới `VP_DATA_ROOT`. |
| Ghi lại | `spark.sql.sources.partitionOverwriteMode=dynamic`. Chạy lại cùng đầu vào phải ra cùng kết quả. |
| Dữ liệu replay | `record_id` bắt đầu bằng `replay:`. Vẫn nằm trong `/raw`, batch-clean bỏ khỏi `/clean`. |

## 2. Sentiment

| Mục | Speed layer (Thái) | Batch layer (Đạt) |
| --- | --- | --- |
| Model | cùng một model PhoBERT đã fine-tune sẵn, Thái chọn từ 2 ứng viên Đạt gửi ngày 08/12 | như bên trái |
| Cách chạy | ONNX trong UDF của speed-sentiment | PyTorch hoặc ONNX qua `pandas_udf` |
| Giá trị `model` | `phobert-onnx-v1` | `phobert-v1` |
| Văn bản chấm, bài báo | chỉ `summary`; rỗng thì dùng `title` | `title` + `summary` + `body`, cắt thành đoạn tối đa 256 token, chấm từng đoạn rồi lấy trung bình xác suất |
| Văn bản chấm, bình luận và VOZ | `content`, cắt ở 256 token | như bên trái |

- `label` thuộc `positive`, `neutral`, `negative`, là nhãn có xác suất cao nhất (với bài báo batch: sau khi lấy trung bình).
- `score = p_pos - p_neg`, nằm trong [-1, 1]. Speed và batch cùng thang nên cộng dồn và so sánh được.
- Văn bản rỗng: `label = neutral`, `score = 0`, không làm job lỗi.
- Điểm bài báo ở speed và batch khác nhau là có chủ đích (tóm tắt so với toàn bài); báo cáo đối soát ghi rõ điều này.

## 3. `/raw` (đã có, raw-ingest ghi, không đổi)

Đường dẫn `VP_DATA_ROOT/raw`, Parquet, partition theo `topic` và `ingest_date` (ngày UTC của `kafka_timestamp`).

| Cột | Kiểu |
| --- | --- |
| topic | string |
| partition | int |
| offset | long |
| record_key | string |
| raw_value | string (JSON envelope gốc) |
| kafka_timestamp | timestamp |
| ingest_date | string |

## 4. `/clean` (batch-clean ghi, Đạt)

Luật xử lý, theo thứ tự:

1. Đọc mọi partition `ingest_date` mới từ lần chạy trước, parse `raw_value` thành envelope.
2. Bỏ bản ghi sai theo đúng luật của `validate_envelope` trong `common/envelope.py`; đếm vào `batch_runs`.
3. Bỏ bản ghi replay.
4. Bỏ trùng theo `document_id`, giữ bản có `ingest_time` lớn nhất (số like mới nhất).
5. `normalized_text` = `common.text_processing.normalize_text` của văn bản gốc.
6. Ghi đè các partition `event_date` bị ảnh hưởng. Bản ghi đến muộn làm partition cũ được tính lại.

### `vietpulse.clean_articles`

Đường dẫn `VP_DATA_ROOT/clean/articles`. Partition `event_date`; `bucketBy(16, "article_key")`, `sortBy("article_key")`.

| Cột | Kiểu | Lấy từ |
| --- | --- | --- |
| document_id | string | `source:record_id` |
| site | string | payload.site |
| article_id | string | payload.article_id |
| article_key | string | `site:article_id` |
| url | string | payload.url |
| category | string | payload.category |
| title | string | payload.title |
| summary | string | payload.summary |
| body | string | payload.body |
| normalized_text | string | normalize của title + summary + body |
| event_time | timestamp | envelope |
| ingest_time | timestamp | envelope |
| event_date | string | xem mục 1 |

### `vietpulse.clean_comments`

Đường dẫn `VP_DATA_ROOT/clean/comments`. Partition `event_date`; `bucketBy(16, "article_key")`, `sortBy("article_key")`.

| Cột | Kiểu | Lấy từ |
| --- | --- | --- |
| document_id | string | `source:record_id` |
| site | string | payload.site |
| comment_id | string | payload.comment_id |
| article_id | string | payload.article_id |
| article_key | string | `site:article_id` |
| parent_id | string | payload.parent_id |
| content | string | payload.content |
| normalized_text | string | normalize của content |
| author_hash | string | payload.author_hash |
| likes | int | payload.likes, thiếu thì 0 |
| event_time | timestamp | envelope |
| ingest_time | timestamp | envelope |
| event_date | string | xem mục 1 |

### `vietpulse.clean_forum_posts`

Đường dẫn `VP_DATA_ROOT/clean/forum_posts`. Partition `event_date`, không bucket.

| Cột | Kiểu | Lấy từ |
| --- | --- | --- |
| document_id | string | `source:record_id` |
| site | string | payload.site (`voz`) |
| post_id | string | payload.post_id |
| forum_id | int | payload.forum_id |
| thread_id | string | payload.thread_id |
| thread_title | string | payload.thread_title |
| url | string | payload.url |
| content | string | payload.content |
| normalized_text | string | normalize của thread_title + content |
| author_hash | string | payload.author_hash |
| event_time | timestamp | envelope |
| ingest_time | timestamp | envelope |
| event_date | string | xem mục 1 |

## 5. `/reference` (Đạt soạn, Thái duyệt ngày 09/12)

Nằm trong git ở `reference/`, chép lên `VP_DATA_ROOT/reference/` khi chạy trên cụm. UTF-8, mỗi dòng một alias, alias viết thường.

| File | Cột |
| --- | --- |
| `reference/topics.csv` | topic_key, topic_name, alias |
| `reference/entities.csv` | entity_key, entity_name, entity_type (`person`, `org`, `place`), alias |

Khớp alias trên `normalized_text`, nguyên từ, không phân biệt hoa thường; bảng alias nhỏ nên broadcast join.

## 6. `/curated` (batch-analytics ghi, Đạt)

Mọi bảng partition theo `event_date` hoặc `date`, ghi dưới `VP_DATA_ROOT/curated/`.

### `vietpulse.curated_doc_scores`: một dòng mỗi tài liệu

| Cột | Kiểu | Ghi chú |
| --- | --- | --- |
| document_id | string | |
| source | string | `news_article`, `news_comment`, `voz_post` |
| site | string | |
| article_key | string | null với VOZ |
| thread_id | string | chỉ VOZ |
| event_time | timestamp | |
| event_date | string | |
| label | string | mục 2 |
| score | double | mục 2 |
| p_pos, p_neu, p_neg | double | |
| model | string | `phobert-v1` |
| topics | array<string> | topic_key |
| entities | array<string> | entity_key |

Gắn chủ đề:
- Bài báo: khớp trên title + summary + body.
- Bình luận: chủ đề của bài báo cha (join qua `article_key`) hợp với chủ đề khớp từ chính bình luận.
- VOZ: khớp trên thread_title + content.

Thực thể chỉ lấy từ chính văn bản của tài liệu đó, không kế thừa.

### `vietpulse.curated_daily_source`: tổng hợp theo ngày, nguồn, trang

date, source, site, total (long), positive (long), neutral (long), negative (long), score_sum (double)

### `vietpulse.curated_daily_topic`: tổng hợp theo ngày, nguồn, chiều phân tích

date, source, dim (`topic`, `entity`, `lda`), key, total, positive, neutral, negative, score_sum. Một tài liệu có nhiều key thì được đếm ở mỗi key.

### `vietpulse.curated_daily_gap`: khoảng cách báo chí và dư luận

| Cột | Kiểu | Cách tính |
| --- | --- | --- |
| date | string | |
| topic_key | string | |
| press_score | double | điểm trung bình các bài báo của chủ đề trong ngày |
| comment_score | double | điểm trung bình bình luận |
| voz_score | double | điểm trung bình bài VOZ |
| public_score | double | điểm trung bình gộp bình luận + VOZ |
| gap | double | `public_score - press_score` |
| n_articles, n_comments, n_voz | long | |

Chỉ ghi dòng có ít nhất 1 bài báo và ít nhất 5 tài liệu dư luận (bình luận + VOZ).

### `vietpulse.curated_lda_topics`

model_run (string), lda_topic (int), top_terms (array<string>, 10 từ). k = 20. Mỗi tài liệu được gán topic có xác suất cao nhất, đưa vào `curated_daily_topic` với `dim = lda`, `key = lda_<số>`.

### `vietpulse.curated_entity_graph`: GraphFrames

- Cạnh: date, src, dst (entity_key, luôn `src < dst`), weight (long, số tài liệu cùng nhắc cả hai trong ngày).
- `vietpulse.curated_entity_rank`: date, entity_key, pagerank (double), degree (long), mentions (long). PageRank chạy trên đồ thị 7 ngày tính tới `date`.

## 7. MongoDB, database `vietpulse`

batch-publish (Đạt) ghi từ `/curated`; speed-window (Thái) ghi `rt_window`; API (Thái) đọc. Đếm là int64, điểm là double, `date` là string, timestamp là BSON Date UTC.

| Collection | `_id` | Trường | Ghi bởi |
| --- | --- | --- | --- |
| rt_window | `window_start\|source\|site` | window_start, window_end, source, site, total, positive, negative, neutral, score_sum, batch_id | speed-window |
| batch_daily | `date\|source\|site` | date, source, site, total, positive, neutral, negative, score_sum, model, run_id | batch-publish |
| batch_topic_daily | `date\|source\|dim\|key` | date, source, dim, key, total, positive, neutral, negative, score_sum, run_id | batch-publish |
| batch_gap_daily | `date\|topic_key` | mọi cột của `curated_daily_gap`, run_id | batch-publish |
| batch_lda_topics | `lda_<số>` | lda_topic, top_terms, model_run | batch-publish |
| batch_entity_graph | `date\|src\|dst` | date, src, dst, weight, run_id | batch-publish |
| batch_entity_rank | `date\|entity_key` | date, entity_key, pagerank, degree, mentions, run_id | batch-publish |
| batch_runs | `run_id\|job` | run_id, job, started_at, finished_at, status (`ok`, `failed`), counts (object: raw, invalid, replay, duplicates, theo nguồn) | cả 3 job batch |
| meta | `T` | T, run_id, finished_at | batch-publish, ghi sau cùng |

Thứ tự trong batch-publish:

1. Với mỗi ngày được tính lại: `ReplaceOne(upsert)` theo `_id`, rồi xóa document của ngày đó có `run_id` khác run hiện tại (key cũ không còn).
2. Ghi lại `vp-docs` (mục 8).
3. Chỉ khi 1 và 2 thành công mới cập nhật `meta.T`.
4. Sau đó xóa `rt_window` có `window_end <= T`.

`run_id` có dạng `YYYYMMDDTHHMMSSZ`, theo giờ UTC lúc bắt đầu chạy chuỗi batch.

API đọc `meta.T`. Phần trước T lấy từ `batch_daily`, phần sau T cộng các ô `rt_window`. Chỉ timeline theo nguồn/trang được gộp theo T; các view chủ đề, thực thể, khoảng cách, LDA, đồ thị chỉ có từ batch.

## 8. Elasticsearch `vp-docs`

`_id = document_id`. Mapping hiện có trong `jobs/setup_elasticsearch.py` giữ nguyên; Đạt thêm 2 trường vào `DOCS_MAPPING`:

| Trường | Kiểu |
| --- | --- |
| topics | keyword (mảng) |
| entities | keyword (mảng) |

- Speed layer ghi bản tạm: `sentiment.model = phobert-onnx-v1`, chưa có `topics`, `entities`.
- batch-publish ghi đè bản chuẩn: `sentiment.label`, `sentiment.score`, `sentiment.model = phobert-v1`, `topics`, `entities`. Các trường còn lại giữ như speed layer đã ghi.
- Speed layer không được ghi đè tài liệu đã có `sentiment.model = phobert-v1`.
