# VietPulse: theo dõi cảm xúc và chủ đề của báo chí và dư luận Việt Nam

Báo cáo milestone project · IT4043E Big Data Storage and Processing · Đại học Bách khoa Hà Nội · Giảng viên: Trần Việt Trung

**Phiên bản 1, ngày 19/12/2026** · Mã nguồn: <https://github.com/Thach375/VietPulse>

| Thành viên | MSSV | Phần phụ trách theo kế hoạch |
| --- | --- | --- |
| Thái (trưởng nhóm) | 20235557 | NLP/ML, speed layer, API, vận hành cụm, review, điều phối |
| Thạch | 20235556 | Hạ tầng k3s, CI/CD, giám sát |
| Quang | 20235554 | Streaming và serving |
| Đạt | 20235485 | Batch và lưu trữ, backfill Tuổi Trẻ |
| Thắng | 20235559 | Ingestion; phụ trách báo cáo và slide |

## Tóm tắt

VietPulse thu thập bài báo và bình luận của người đọc trên VnExpress và Tuổi Trẻ, chấm cảm xúc bằng PhoBERT, gắn chủ đề và thực thể, rồi cho thấy báo chí và người đọc nói về cùng một chủ đề khác nhau ra sao. Hệ thống dùng kiến trúc Lambda trên Kafka, Spark, HDFS, MongoDB và Elasticsearch, chạy trên một cụm k3s gồm 4 máy cá nhân nối với nhau qua Internet.

Kết quả chính:

- **Dữ liệu:** 250.530 tài liệu sau làm sạch (47.673 bài báo, 202.857 bình luận), phủ 232 ngày từ 01/05 đến 18/12/2026.
- **Vận hành:** hai job streaming chạy liên tục 24 giờ không khởi động lại, dù một node mất kết nối 4 lần trong khoảng đó, lần dài nhất 40 phút.
- **Độ chính xác của nhánh real-time:** ngày 18/12, nhánh real-time đếm được 1.588 trên 1.594 tài liệu mà batch đếm, tức thiếu 0,38%.
- **Độ trễ:** từ Kafka tới dashboard có trung vị 90 giây, lâu nhất 135 giây, so với mục tiêu dưới 5 phút.
- **Phân tích:** trong 7 ngày 12–18/12, bình luận tiêu cực hơn bài báo ở cả 20 chủ đề hiển thị trên dashboard.

Hai mục tiêu ban đầu chưa đạt: khối lượng vài triệu bản ghi và nguồn diễn đàn VOZ. Lý do nằm ở [mục 1.4](#14-kết-quả-so-với-mục-tiêu).

---

# 1. Problem Definition

## 1.1 Selected problem: bài toán

Một bài báo cho biết báo chí viết gì, còn phần bình luận cho biết người đọc phản ứng thế nào. Hai luồng này nằm rải rác trên nhiều trang, tăng liên tục, và khó so sánh với nhau theo thời gian nếu đọc bằng tay. VietPulse trả lời ba câu hỏi:

1. Chủ đề và nhân vật nào đang được nhắc nhiều, với cảm xúc ra sao?
2. Giọng điệu của bài báo khác phản ứng của người đọc ở chủ đề nào?
3. Cảm xúc theo chủ đề và theo nguồn thay đổi thế nào qua nhiều tháng?

## 1.2 Suitability for big data: vì sao phù hợp

| Đặc điểm | Trong dự án |
| --- | --- |
| Tốc độ | Dữ liệu mới đến liên tục; người dùng cần thấy kết quả sau vài phút, không phải sau một đêm |
| Đa dạng | Bài báo dài có cấu trúc, bình luận ngắn có teencode, emoji, thiếu dấu |
| Khối lượng | 304.906 bản ghi thô, phủ gần 8 tháng; chấm điểm lần đầu bằng PhoBERT mất khoảng 105 phút trên 4 nhân |
| Độ tin cậy | Bản ghi trùng, sai định dạng, đến muộn; bình luận Tuổi Trẻ phải chờ tòa soạn duyệt |

Về dung lượng, 250 nghìn tài liệu vẫn có thể xử lý trên một máy. Phần khó của dự án nằm ở chỗ dữ liệu đến liên tục và đến muộn, trong khi hệ thống phân tán phải tiếp tục đúng khi từng máy hỏng.

## 1.3 Scope and limitations: phạm vi và giới hạn

Phạm vi ban đầu gồm 3 nguồn bắt buộc và bình luận YouTube tùy chọn. Trong quá trình làm, nhóm đã điều chỉnh:

| Thay đổi | Lý do |
| --- | --- |
| Nguồn VOZ tạm dừng từ 12/12 | VOZ bật lớp chống bot của Cloudflare (HTTP 403). Nhóm quyết định không vượt cơ chế này |
| Không lấy bình luận YouTube (phần tùy chọn) | Chính sách API của YouTube không cho lưu bình luận quá 30 ngày nếu không làm mới, và không cho tạo chỉ số mới như điểm cảm xúc từ dữ liệu đó. Điều này trái với thiết kế giữ dữ liệu gốc lâu dài để tính lại |
| Bài và bình luận chỉ lấy từ VnExpress và Tuổi Trẻ | Trong các trang đã khảo sát, hai trang này có API bình luận mà crawler đọc được |
| PageRank tự viết bằng DataFrame thay cho GraphFrames | Tránh phụ thuộc gói ngoài chưa chắc chạy với Spark 4.0.4 |

Vì không có VOZ, từ "dư luận" trong báo cáo này chỉ có nghĩa là **bình luận dưới bài báo**.

## 1.4 Kết quả so với mục tiêu

| Tiêu chí đặt ra | Mục tiêu | Thực tế | Đạt? |
| --- | --- | --- | --- |
| Độ trễ speed layer | dưới 5 phút | trung vị 90 giây, lâu nhất 135 giây (20 mẫu, đo từ lúc gửi vào Kafka) | Đạt |
| Mất dữ liệu khi kill pod | 0 bản ghi | 0 bản ghi trong 2 lượt thử, mỗi lượt 2.145 bản ghi | Đạt |
| Batch hằng đêm xong trước 7 giờ sáng | tự động, 1 giờ sáng | Cả chuỗi chạy trong 26 phút, nhưng đang khởi động bằng tay; lịch tự động tạm tắt | Một phần |
| Khối lượng | từ vài triệu bản ghi | 304.906 bản ghi thô | Chưa |
| Số nguồn | 3 | 2 loại nguồn (bài báo, bình luận) từ 2 trang | Chưa |

Khối lượng bị giới hạn bởi tốc độ crawl lịch sự. Với giãn cách 5 giây mỗi request, một triệu bình luận VnExpress cần khoảng 67 nghìn request, tức gần 4 ngày chạy liên tục. Nhóm không chia một trang cho nhiều máy để né giới hạn này.

---

# 2. Architecture and Design

## 2.1 Overall architecture: Lambda

```mermaid
flowchart LR
    A["Bài báo<br/>VnExpress, Tuổi Trẻ"] --> C["Crawler<br/>CronJob 15 phút"]
    B["Bình luận"] --> C
    C --> K[("Kafka<br/>3 broker, RF=3")]
    K --> RI["raw-ingest<br/>Structured Streaming"]
    RI --> H[("HDFS<br/>master dataset")]
    K --> SS["speed-sentiment<br/>PhoBERT ONNX, cửa sổ 5 phút"]
    H --> BA["Batch<br/>clean → analytics → publish"]
    SS -->|rt_window| M[("MongoDB<br/>view")]
    BA -->|batch view, mốc T| M
    SS --> ES[("Elasticsearch<br/>tài liệu")]
    BA --> ES
    M --> API["FastAPI<br/>gộp theo mốc T"]
    ES --> API
    API --> ST["Streamlit"]
    ES --> KB["Kibana"]
```

Kafka là điểm vào duy nhất. Từ đó dữ liệu đi theo hai nhánh:

- **Speed layer** cho số liệu sau khoảng một đến hai phút, nhưng chỉ chấm phần tóm tắt của bài báo và bỏ bản ghi đến muộn quá 6 giờ.
- **Batch layer** đọc lại toàn bộ master dataset trên HDFS, chấm cả thân bài, tính chủ đề, đồ thị và LDA. Kết quả của nhánh này là số chính thức.

**Mốc T** nối hai nhánh. Batch xử lý xong ngày nào thì T chuyển tới 00:00 ngày kế tiếp, và các cửa sổ real-time trước T bị xóa. API lấy số batch cho phần trước T và số real-time cho phần sau T. `batch_daily`, việc dọn `rt_window` và mốc T được ghi trong cùng một transaction MongoDB, nên một tài liệu không bị đếm hai lần ở hai phía của T.

![Dòng thời gian: cột 06/12 đến 18/12 lấy từ batch, cột 19/12 (RT) lấy từ real-time](evidence/dashboard-k3s-timeline.png)

*Hình 1. Trang dòng thời gian sáng 19/12. Mốc T là 00:00 ngày 19/12. Cột ngày 13/12 thấp vì cụm phải tắt, không phải vì dư luận giảm quan tâm.*

## 2.2 Components and roles: các thành phần

| Yêu cầu của môn | Thành phần | Vai trò trong hệ thống |
| --- | --- | --- |
| Xử lý dữ liệu | Spark 4.0.4 (PySpark) | 2 job streaming chạy liên tục, 3 job batch chạy nối tiếp |
| Hàng đợi | Kafka 4.2.1 | Điểm vào duy nhất; 3 topic dữ liệu mới, 1 topic dữ liệu lịch sử, 1 topic bản ghi lỗi |
| Lưu trữ phân tán | HDFS 3.3.6 | Master dataset, bảng đã làm sạch, kết quả phân tích, checkpoint |
| Catalog | Hive Metastore 4.0.1 | Định nghĩa bảng, thông tin partition và bucket |
| NoSQL | MongoDB 7.0 | Các view mà API đọc theo khóa |
| NoSQL, tìm kiếm | Elasticsearch 8.19 | Tìm kiếm toàn văn trên bài và bình luận |
| Hiển thị | FastAPI, Streamlit, Kibana | API gộp hai nhánh; dashboard cho người dùng; bảng khám phá dữ liệu |
| Triển khai | k3s 1.35.9 (Kubernetes) | Chạy mọi thành phần trên 4 máy |
| Giám sát | Prometheus, Grafana | Số đo của Kafka, Spark và từng node |

## 2.3 Data flow: dữ liệu đi qua hệ thống thế nào

Sơ đồ dưới theo một bình luận từ lúc được viết tới lúc xuất hiện trên dashboard:

```mermaid
sequenceDiagram
    participant W as Trang báo
    participant C as Crawler
    participant K as Kafka
    participant S as speed-sentiment
    participant H as HDFS
    participant B as Batch
    participant M as MongoDB, Elasticsearch
    participant A as API, dashboard
    C->>W: đọc bình luận, 15 phút một lần
    C->>K: gửi envelope (acks=all)
    K-->>C: xác nhận, crawler lưu trạng thái
    K->>S: micro-batch 30 giây
    S->>M: điểm PhoBERT tạm, cửa sổ 5 phút
    A->>M: số real-time, trung vị 90 giây sau khi vào Kafka
    K->>H: raw-ingest ghi nguyên trạng, 10 phút một lần
    H->>B: đọc toàn bộ /raw
    B->>M: số chính thức, xóa cửa sổ cũ, dời mốc T
    A->>M: trước T lấy batch, sau T lấy real-time
```

Nếu bản ghi sai định dạng, `speed-sentiment` chuyển nó sang topic `dlq.raw` kèm lý do và tiếp tục chạy. Nếu bản ghi đến muộn quá 6 giờ, cửa sổ real-time bỏ qua nó, còn HDFS và batch vẫn tính đủ.

## 2.4 Các quyết định thiết kế

| Quyết định | Lựa chọn | Lý do |
| --- | --- | --- |
| Kiến trúc | Lambda | Bình luận đến muộn tới vài ngày; đổi mô hình chỉ cần chạy lại batch; LDA và PageRank cần toàn bộ dữ liệu |
| Hàng đợi | Kafka KRaft qua Strimzi | Nhiều consumer đọc cùng một log, phát lại được, operator lo việc vận hành |
| Lưu trữ dài hạn | HDFS | Bám sát nội dung môn học; bản MinIO community đã ngừng bảo trì |
| Lưu view | MongoDB | Upsert theo khóa nên ghi lại nhiều lần vẫn ra một kết quả |
| Tìm kiếm | Elasticsearch | Tìm kiếm toàn văn, có sẵn Kibana; dựng lại được từ HDFS nếu mất |
| Catalog | Hive Metastore và PostgreSQL | Bảng bucket cần catalog dùng chung |
| Nền tảng | k3s | Nhẹ, ghép được máy cá nhân, vẫn là Kubernetes đầy đủ |

## 2.5 Hợp đồng dữ liệu

Mọi bản ghi trong Kafka dùng chung một envelope gồm 6 trường: `source`, `record_id`, `event_time`, `ingest_time`, `schema_version` và `payload`. Khóa tài liệu là `source:record_id`, ví dụ `news_article:vnexpress:5133904`. Khóa này được dùng xuyên suốt: khóa Kafka, khóa khử trùng trong Spark, `_id` trong Elasticsearch.

Các bảng trên HDFS và MongoDB được quy định trong [contracts/batch-serving.md](../contracts/batch-serving.md), gồm tên cột, kiểu, khóa và bên ghi. Nhờ vậy speed layer, batch layer và API được viết song song.

## 2.6 Dữ liệu đến muộn

Đây là yếu tố ảnh hưởng nhiều nhất tới thiết kế của nhánh streaming. Tuổi Trẻ duyệt bình luận trước khi hiện, nên lúc bình luận được viết và lúc crawler nhìn thấy nó cách nhau từ vài phút tới nhiều giờ.

Trước khi viết code, nhóm đo 490 bình luận Tuổi Trẻ ngày 24/10:

| Watermark | Tỉ lệ bình luận Tuổi Trẻ bị bỏ khỏi real-time |
| --- | --- |
| 2 giờ (dự định ban đầu) | 16,7% |
| **6 giờ (đã chọn)** | **2,2%** |

Khi chạy thật ngày 18/12, 6 trên 368 bình luận Tuổi Trẻ đến muộn quá 6 giờ, tức **1,6%**, gần với dự tính. Bản ghi bị bỏ khỏi cửa sổ real-time vẫn vào HDFS và Elasticsearch, và batch tính lại đầy đủ.

---

# 3. Implementation Details

## 3.1 Source code: mã nguồn

| Thư mục | Nội dung |
| --- | --- |
| [common/](../common) | Logic dùng chung cho cả hai nhánh: envelope, chuẩn hóa văn bản, chấm cảm xúc, gắn nhãn |
| [crawlers/](../crawlers) | Crawler bài báo và bình luận, nạp dữ liệu lịch sử, phát lại, đo độ trễ |
| [jobs/](../jobs) | `raw_ingest.py`, `speed_sentiment.py`, `speed_window.py`, `batch.py` |
| [api/](../api), [dashboards/](../dashboards) | API gộp theo mốc T và dashboard Streamlit |
| [contracts/](../contracts) | Hợp đồng dữ liệu giữa các thành phần |
| [k8s/](../k8s), [infra/](../infra) | Manifest, script dựng và kiểm tra cụm, runbook |
| [tests/](../tests) | 305 test |

Cả speed layer và batch layer đều import `common/`, nên cùng một bình luận luôn được chuẩn hóa và chấm theo cùng một cách.

**Khử trùng và cửa sổ 5 phút** ([jobs/speed_window.py](../jobs/speed_window.py)), chạy thành hai truy vấn riêng:

```python
# Truy vấn 1: khử trùng
prepared.withWatermark("event_time", "6 hours").dropDuplicatesWithinWatermark(["document_id"])

# Truy vấn 2: đếm theo cửa sổ
scored.withWatermark("event_time", "6 hours")
      .groupBy(F.window("event_time", "5 minutes"), "source", "site")
      .agg(F.count("*").alias("total"), ...)
```

**Chỉ chấm tài liệu chưa có điểm** ([jobs/batch.py](../jobs/batch.py)):

```python
# score_key = sha256(document_id, văn bản, tên mô hình)
pending = pending.join(spark.read.parquet(scores_path).select("score_key"), "score_key", "left_anti")
```

**Dời mốc T trong một transaction** ([jobs/batch.py](../jobs/batch.py), rút gọn):

```python
with session.start_transaction(write_concern=WriteConcern(w="majority", j=True)):
    replace_all(database.batch_daily, documents, session=session)
    database.rt_window.delete_many({"window_end": {"$lte": boundary}}, session=session)
    database.meta.replace_one({"_id": "T"}, {"_id": "T", "T": boundary, ...}, upsert=True, session=session)
```

## 3.2 Environment-specific configuration: cấu hình theo môi trường

| | Máy phát triển | Cụm |
| --- | --- | --- |
| Cách chạy | `docker-compose.yml` | Kustomize, [k8s/overlays/multi-node](../k8s/overlays/multi-node) |
| Spark | Một tiến trình, local mode | Spark Operator, driver và executor là các pod riêng |
| Kafka | 1 broker | 3 broker, RF=3, `min.insync.replicas=2` |
| Lưu trữ | Thư mục trên máy | HDFS |
| Mật khẩu | Không bật, chỉ mở trên `127.0.0.1` | Secret của Kubernetes |

- Code không chứa địa chỉ cố định. Đường dẫn HDFS, địa chỉ Kafka và MongoDB, thư mục mô hình đều là tham số dòng lệnh hoặc biến môi trường.
- Phiên bản của mọi thành phần nằm trong một file, [infra/versions.yaml](../infra/versions.yaml).
- Thông tin từng máy nằm trong `infra/.env`, file này không được đưa lên Git. Cách điền: [env-configuration.md](../infra/docs/env-configuration.md).

## 3.3 Deployment strategy: triển khai

Cụm gồm 4 máy cá nhân ở những nơi khác nhau, nối qua mạng ảo ZeroTier. Độ trễ giữa hai máy khoảng 150 ms. Đây là khác biệt lớn nhất so với một cụm trong trung tâm dữ liệu, và là gốc của nhiều bài học ở Phần 4.

| Node | CPU, RAM | Vai trò | Thành phần chính |
| --- | --- | --- | --- |
| 1 (Thạch) | 16 luồng, 16 GB | Điều khiển, giao diện | k3s server, API, Streamlit, Prometheus, Grafana, các operator |
| 2 (Quang) | 16 luồng, 32 GB | Lưu trữ | Kafka broker, HDFS DataNode |
| 3 (Đạt, máy ảo) | 8 luồng, 8 GB | Streaming | Kafka broker, driver của hai job streaming, crawler |
| 4 (Thái) | 20 luồng, 128 GB | Lưu trữ, tính toán | Kafka broker, NameNode, DataNode, MongoDB, Elasticsearch, Kibana, Hive Metastore, executor Spark |

- **Chọn máy cho từng pod** bằng nhãn node (`vietpulse.io/data`, `vietpulse.io/streaming`...), không bằng tên máy.
- **Dịch vụ có trạng thái** do operator quản lý: Strimzi cho Kafka, Spark Operator, ECK cho Elasticsearch, MongoDB Kubernetes Operator.
- **Image:** GitHub Actions build 3 image (Spark, crawler, ứng dụng). Cụm kéo image theo digest, nên mọi node chạy đúng cùng một bản.
- **CI:** mỗi pull request phải qua kiểm tra định dạng, lint và toàn bộ test.
- **Kiểm tra sau triển khai:** mỗi lớp có một script `verify-*.sh` gửi dữ liệu thử qua lớp đó. Các bước dựng cụm: [cluster-runbook.md](../infra/docs/cluster-runbook.md).

## 3.4 Monitoring setup: giám sát

Prometheus lấy số đo 30 giây một lần từ driver Spark, Kafka exporter, node-exporter và kube-state-metrics, giữ 5 ngày. Dashboard Grafana có 10 ô: số broker, partition thiếu bản sao, node sẵn sàng, pod khởi động lại, bản ghi vào Kafka, thời gian và tốc độ micro-batch, CPU và RAM từng node (Hình 4 ở [mục 3.8](#38-kiểm-chứng)).

Với lần chạy 24 giờ, nhóm viết thêm một script kiểm tra 2 phút một lần: trạng thái node, broker, HDFS, job streaming, API, và **micro-batch đã mở quá lâu mà chưa xong**. Kiểm tra cuối cùng này được thêm sau sự cố ở [Lesson 7](#lesson-7-trạng-thái-running-không-có-nghĩa-là-đang-chạy).

Alertmanager và Loki có trong kế hoạch nhưng chưa được bật, nên cảnh báo hiện nằm trong log của script.

## 3.5 Pipeline

### Thu thập

- Crawler chạy bằng CronJob 15 phút một lần và tuân theo `robots.txt`. Mỗi lượt quét lại bình luận của tối đa 80 bài mới nhất mỗi trang, trong số các bài đăng chưa quá 72 giờ.
- Crawler chỉ lưu trạng thái "đã gửi" sau khi Kafka xác nhận với `acks=all`. Nếu Kafka lỗi giữa chừng, lượt sau gửi lại và Spark khử trùng.
- Tên và email người bình luận chỉ được lưu dưới dạng bản băm.
- Dữ liệu lịch sử từ 01/05/2026 được crawl riêng và nạp qua topic `raw.backfill`.

| Nguồn | VnExpress | Tuổi Trẻ | Tổng |
| --- | ---: | ---: | ---: |
| Bài báo | 12.193 | 35.480 | **47.673** |
| Bình luận | 97.274 | 105.583 | **202.857** |
| Tổng | 109.467 | 141.063 | **250.530** |

### Speed layer

`speed-sentiment` gồm các truy vấn Structured Streaming chạy song song, mỗi truy vấn có checkpoint riêng trên HDFS:

1. **Tài liệu:** kiểm tra envelope, đưa bản ghi lỗi sang DLQ, chấm cảm xúc rồi upsert vào Elasticsearch.
2. **Khử trùng:** `withWatermark("event_time", "6 hours")` và `dropDuplicatesWithinWatermark`.
3. **Cửa sổ:** đếm theo cửa sổ cố định 5 phút, ghi MongoDB qua `foreachBatch`.

Khử trùng và cửa sổ là hai truy vấn riêng vì Spark 4.0.4 không cho nối hai phép toán có trạng thái này trong chế độ Update. Truy vấn cửa sổ ghi **số tuyệt đối** của từng ô thay vì cộng dồn, nên chạy lại một micro-batch không làm số bị đếm hai lần.

`raw-ingest` là job riêng, ghi nguyên trạng mọi bản ghi xuống HDFS 10 phút một lần. Batch vì thế luôn có thể tính lại từ đầu.

**Độ trễ từ lúc gửi vào Kafka tới lúc API trả ra**, 20 mẫu trên cụm ngày 12/12, không mất mẫu nào:

| Đường | Trung vị | p95 | Lâu nhất |
| --- | ---: | ---: | ---: |
| Tìm kiếm (Elasticsearch) | 61 giây | 97 giây | 114 giây |
| Dòng thời gian (MongoDB) | 90 giây | 133 giây | 135 giây |

### Batch layer

Ba bước chạy nối tiếp, bước sau chỉ chạy khi bước trước thành công:

| Bước | Việc làm | Thời gian, dữ liệu đến 18/12 |
| --- | --- | ---: |
| `clean` | Đọc toàn bộ `/raw`, lọc lỗi, khử trùng, chấm PhoBERT cho tài liệu mới | 548 giây |
| `analytics` | Chủ đề, thực thể, khoảng cách báo chí và dư luận, LDA, PageRank | 682 giây |
| `publish` | Ghi view vào MongoDB và Elasticsearch, cập nhật mốc T | 284 giây |

Bước `clean` đưa 304.906 bản ghi thô thành 250.530 tài liệu. Phần bị loại gồm 47.911 bản trùng, 6.444 bản phát lại dùng để thử nghiệm và 21 bản sai định dạng.

Điểm PhoBERT được lưu theo mã băm của nội dung và tên mô hình. Lần đầu chấm 226.105 tài liệu mất khoảng 105 phút; các lần sau chỉ chấm phần mới, nên `clean` còn khoảng 9 phút.

## 3.6 Data processing requirements: sáu nhóm kỹ thuật Spark

| Nhóm trong guideline | Đã dùng trong dự án | Chưa dùng |
| --- | --- | --- |
| 1. Complex Aggregations | `row_number` lấy bản mới nhất và xếp hạng thực thể; pivot theo nhóm nguồn; đếm có điều kiện | Unpivot; hàm tổng hợp tự viết (UDAF) |
| 2. Advanced Transformations | Pipeline 3 bước; UDF chuẩn hóa, chấm PhoBERT, gắn nhãn; hàm bậc cao `transform`, `slice`, `flatten` | |
| 3. Join Operations | Broadcast join với bảng loại thực thể; sort-merge join trên bảng bucket; anti join tìm tài liệu chưa chấm | |
| 4. Performance Optimization | Partition theo ngày; 16 bucket theo `article_key`; `cache` và `unpersist`; so execution plan | |
| 5. Streaming Processing | Chế độ append và update; watermark 6 giờ; khử trùng có trạng thái; checkpoint trên HDFS | Chế độ complete |
| 6. Advanced Analytics | LDA 20 chủ đề (MLlib); PageRank có trọng số; chuỗi thời gian theo ngày | GraphFrames, đã thay bằng PageRank tự viết trên DataFrame |

Vị trí trong code và test của từng kỹ thuật: [m4.7-spark-requirements.md](m4.7-spark-requirements.md).

### Pivot: khoảng cách báo chí và dư luận

```python
scores.select("date", F.explode("topics").alias("topic_key"), "score", group.alias("group"))
      .groupBy("date", "topic_key")
      .pivot("group", ["press", "comment", "voz"])
      .agg(F.avg("score").alias("score"), F.count("score").alias("n"))
```

### Execution plan: bucketing bỏ được shuffle

Plan của phép join bình luận với bài báo, lấy trên dữ liệu của bộ test và rút gọn:

```text
Bật bucketing                                Tắt bucketing
SortMergeJoin [article_key]                  SortMergeJoin [article_key]
:- Sort                                      :- Sort
:  +- FileScan clean_comments                :  +- Exchange hashpartitioning(article_key)
:     Bucketed: true                         :     +- FileScan clean_comments
+- Sort                                      +- Sort
   +- FileScan clean_articles                   +- Exchange hashpartitioning(article_key)
      Bucketed: true                               +- FileScan clean_articles
```

Hai bước `Exchange` biến mất khi bật bucketing. Một test trong bộ test kiểm tra điều này ở mỗi lần chạy CI.

### Tối ưu nào thật sự có tác dụng

| Thay đổi | Trước | Sau | Nhận xét |
| --- | ---: | ---: | --- |
| Đọc ghi HDFS ngay trên node 4 thay vì qua ZeroTier (`clean`) | 1.861 giây | 515 giây | Nhanh hơn 3,6 lần |
| Ghi 1 bản thay vì 2 bản qua ZeroTier (`analytics`) | 2.395 giây | 506 giây | Nhanh hơn 4,7 lần; đổi lại mất dự phòng cho dữ liệu tính lại được |
| Lưu đệm điểm PhoBERT | khoảng 105 phút | chỉ chấm phần mới | Có tác dụng ở mọi lần chạy sau lần đầu |
| Bucketing và broadcast join tự động (`analytics`) | 662 giây (tắt) | 682 giây (bật) | **Không thấy khác biệt**; mỗi cấu hình đo một lần |

Plan tốt hơn không làm job nhanh hơn ở quy mô này. Lý do được bàn ở [Lesson 6](#lesson-6-plan-đẹp-hơn-chưa-chắc-chạy-nhanh-hơn). Số đo gốc: [batch-perf.jsonl](evidence/batch-perf.jsonl).

## 3.7 Kết quả phân tích

### Phân bố cảm xúc

| | Tích cực | Trung tính | Tiêu cực |
| --- | ---: | ---: | ---: |
| Bài báo (47.673) | 40,8% | 54,0% | 5,2% |
| Bình luận (202.857) | 34,2% | 38,4% | 27,4% |

### Khoảng cách giữa báo chí và người đọc

Điểm cảm xúc nằm trong khoảng từ −1 (tiêu cực) đến +1 (tích cực). Khoảng cách bằng điểm bình luận trừ điểm bài báo. Bảng dưới là 5 chủ đề lệch nhiều nhất trong 30 ngày đến 18/12:

| Chủ đề | Bài báo | Bình luận | Khoảng cách | Số bài | Số bình luận |
| --- | ---: | ---: | ---: | ---: | ---: |
| An toàn thực phẩm | +0,36 | −0,06 | −0,41 | 128 | 613 |
| Văn hóa, giải trí | +0,53 | +0,12 | −0,41 | 216 | 1.204 |
| Thuế | +0,30 | −0,11 | −0,41 | 218 | 1.500 |
| Ngân hàng, tỷ giá, lãi suất | +0,42 | +0,02 | −0,40 | 410 | 1.941 |
| Xăng dầu, điện | +0,47 | +0,12 | −0,35 | 156 | 1.058 |

![Khoảng cách báo chí và dư luận trong 7 ngày](evidence/dashboard-k3s-gap.png)

*Hình 2. Bảy ngày 12–18/12: điểm bình luận (cam) thấp hơn điểm bài báo (xanh) ở mọi chủ đề hiển thị.*

Trong 10 chủ đề được nhắc nhiều nhất 30 ngày qua, An ninh trật tự là chủ đề duy nhất có điểm trung bình âm (−0,22).

**Cần đọc khoảng cách này một cách thận trọng.** Một phần chênh lệch có thể đến từ cách đo: bài báo được chấm theo nhiều đoạn rồi lấy trung bình, bình luận thì chấm một lần; văn phong báo chí cũng khác văn nói. Vì vậy, so sánh **giữa các chủ đề** đáng tin hơn bản thân con số của một chủ đề. Người để lại bình luận cũng không đại diện cho toàn bộ người đọc.

### Chủ đề, LDA và đồ thị thực thể

![Chủ đề nóng ngày 18/12](evidence/dashboard-k3s-topics.png)

*Hình 3. Ngày 18/12, Giáo dục (324 tài liệu) và Giao thông (304) được nhắc nhiều nhất.*

- **LDA** tìm ra các nhóm từ dễ nhận biết mà không cần nhãn, ví dụ "bệnh viện, bác sĩ, y tế", "trump, tổng thống, đảng, bầu", "giá, bán, hàng, mua". Một số nhóm còn lẫn vì văn bản được tách theo âm tiết, chưa tách từ tiếng Việt.
- **PageRank** trên đồ thị đồng xuất hiện 7 ngày xếp cao nhất là Mỹ, TP.HCM, Donald Trump, Hà Nội và Trung Quốc. Cặp Mỹ và Donald Trump được nhắc cùng nhau nhiều nhất (90 tài liệu trong 7 ngày).
- **Hạn chế:** thực thể được khớp theo tên gọi. "Quốc hội" có thể là Quốc hội Việt Nam hoặc của nước khác, và cặp Quốc hội với Donald Trump (24 tài liệu) cho thấy khả năng lẫn này.

## 3.8 Kiểm chứng

### Đối chiếu real-time với batch, ngày 18/12

| Nguồn | Real-time | Batch | Thiếu |
| --- | ---: | ---: | ---: |
| Bài Tuổi Trẻ | 90 | 90 | 0 |
| Bài VnExpress | 48 | 48 | 0 |
| Bình luận Tuổi Trẻ | 362 | 368 | **6** |
| Bình luận VnExpress | 1.088 | 1.088 | 0 |
| **Tổng** | **1.588** | **1.594** | **6 (0,38%)** |

Cả 6 bình luận thiếu đều giải thích được. Chúng được viết từ 00:30 đến 01:26 nhưng tới 08:03–08:05 sáng mới được duyệt, nên đến muộn từ 6,8 đến 7,7 giờ và vượt watermark.

Số lượng bài báo khớp hoàn toàn, nhưng **nhãn cảm xúc của bài báo khác nhau** giữa hai nhánh. Ví dụ, Tuổi Trẻ có 17 bài tiêu cực ở real-time và 1 bài ở batch. Khác biệt này nằm trong thiết kế: speed layer chỉ chấm phần tóm tắt để giữ độ trễ thấp, batch chấm cả tiêu đề, tóm tắt và thân bài. Với bình luận, hai nhánh chấm cùng một văn bản nên VnExpress khớp cả số lượng lẫn nhãn. Số liệu: [reconcile-2026-12-18.json](evidence/reconcile-2026-12-18.json).

### Tình huống biên

Một script phát lại gửi dồn 2.145 bản ghi vào Kafka, rồi đếm kết quả ở đầu ra:

| Tình huống | Gửi | Kết quả trên cụm |
| --- | ---: | --- |
| Tin tăng vọt | 2.000 | 2.000 tài liệu |
| Bản trùng (20 tài liệu, mỗi bản gửi 5 lần) | 100 | 20 tài liệu |
| Đến muộn 1–30 giờ | 25 | 25 tài liệu trong tìm kiếm |
| Văn bản khó (emoji, teencode, rỗng, rất dài) | 12 | 12 tài liệu |
| Sai định dạng | 8 | 8 bản ghi trong DLQ |

### Chịu lỗi

**Thử nghiệm chủ động (12/12).** Xóa driver Spark và một broker Kafka ngay trong lúc đang gửi dữ liệu. Cả hai hồi phục sau khoảng 29 giây, không mất và không trùng bản ghi nào ([fault-k3s.md](evidence/fault-k3s.md)).

**Sự cố thật (18/12).** Node 2 mất mạng hoàn toàn trong khoảng 40 phút, từ 19:46 đến 20:26:

![Grafana trong đợt node 2 mất kết nối](evidence/node2-mat-ket-noi/grafana-k3s.png)

*Hình 4. Grafana từ 18:45 đến 21:30 ngày 18/12. Số broker, số node sẵn sàng sụt xuống rồi trở lại; Kafka vẫn nhận bản ghi trong suốt thời gian đó. Micro-batch chậm nhất mất khoảng 8 phút, quanh 20:00.*

| Thành phần | Điều gì xảy ra |
| --- | --- |
| Kafka | Còn 2 trên 3 broker. 21 partition thiếu bản sao nhưng vẫn ghi được vì `min.insync.replicas=2` |
| Streaming | Không khởi động lại. Ghi checkpoint chậm lại khoảng 13 phút đầu, tới khi HDFS loại DataNode đã mất |
| Crawler | Một lượt hỏng vì Kafka chưa xác nhận; lượt sau gửi lại, không mất bản ghi |
| HDFS | 3 block checkpoint cũ tạm thời không đọc được, vì bản sao còn lại đã hỏng từ một lần mất điện |
| API | Trả lời bình thường ở mọi lần kiểm tra |

Kafka chịu được lỗi này đúng như thiết kế. HDFS thì chưa hoàn toàn, vì chỉ có 2 DataNode.

### Chạy liên tục 24 giờ

Từ 07:16 ngày 18/12 đến 07:20 ngày 19/12, một script kiểm tra hệ thống 2 phút một lần:

- 611 lần kiểm tra, API trả lời ở cả 611 lần.
- Hai job streaming không khởi động lại lần nào.
- 52 cảnh báo, trong đó 48 cảnh báo gắn với 4 lần node 2 mất kết nối.

Khung giờ này bắt đầu sau khi nhóm tìm ra và khắc phục lỗi mạng ở [Lesson 7](#lesson-7-trạng-thái-running-không-có-nghĩa-là-đang-chạy). Trước đó trong đêm, `speed-sentiment` đã đứng hai lần. Log đầy đủ: [soak-24h.txt](evidence/soak-24h.txt).

### Kiểm thử tự động

Bộ test có 305 test, tất cả đều đạt ngày 19/12. GitHub Actions chạy test cho mỗi pull request và mỗi lần đẩy lên nhánh chính.

---

# 4. Lessons Learned

Mỗi bài theo mẫu của môn và ứng với một trong 11 nhóm. Nội dung dựa trên những gì đã xảy ra hoặc đã đo trong dự án. Phương án chỉ được cân nhắc mà chưa chạy thử thì ghi rõ *(cân nhắc)*. Nhật ký đầy đủ, kèm giờ và nguyên nhân: [su-co-van-hanh.md](evidence/su-co-van-hanh.md).

| Lesson | Nhóm | Ý chính |
| --- | --- | --- |
| 1 | Data Ingestion | Quét bài cũ trước làm bình luận luôn đến muộn |
| 2 | Data Processing with Spark | Lưu lại kết quả đắt tiền thay vì tính lại |
| 3 | Stream Processing | Đo độ trễ của nguồn trước khi chọn watermark |
| 4 | Data Storage | File nhỏ và số bản sao trên mạng trễ cao |
| 5 | System Integration | Tên dịch vụ trong cụm bị phân giải ra Internet |
| 6 | Performance Optimization | Bỏ được shuffle nhưng không nhanh hơn |
| 7 | Monitoring & Debugging | Job đứng 37 phút mà vẫn báo `RUNNING` |
| 8 | Scaling | Thêm máy ở xa làm batch chậm đi |
| 9 | Data Quality & Testing | Script báo xong nhưng thiếu 3.400 bản ghi |
| 10 | Security & Governance | Bảo vệ tới đâu, và tôn trọng nguồn dữ liệu ra sao |
| 11 | Fault Tolerance | Có bản sao chưa chắc đã an toàn |

### Lesson 1: Thứ tự quét quyết định dữ liệu có kịp hay không

#### Problem Description

- **Bối cảnh:** mỗi lượt, crawler quét lại bình luận của các bài đăng trong 72 giờ gần nhất.
- **Khó khăn:** số bình luận VnExpress theo ngày đăng giảm còn 1.027, 443 rồi 20 trong ba ngày liên tiếp. Crawler không báo lỗi nào.
- **Ảnh hưởng:** phần lớn bình luận đến muộn hơn 6 giờ, nên biểu đồ real-time gần như trống dù tổng số bản ghi thu được vẫn tăng.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Quét từ bài cũ nhất, tối đa 100 bài (bản đầu) | Không bỏ sót bài sắp hết hạn 72 giờ | Có 302 bài trong hàng đợi nên chỉ quét được bài đã đăng 41–72 giờ |
| Tăng số bài mỗi lượt *(cân nhắc)* | Phủ được nhiều bài hơn | Thêm request, trong khi giãn cách 3 giây là giới hạn nhóm tự đặt |
| Quét từ bài mới nhất | Bình luận mới tới kịp cửa sổ real-time | Bài cũ được quét ít hơn |

#### Final Solution

Crawler sắp xếp bài mới trước và quét tối đa 80 bài mỗi trang. Nhóm thêm test cho thứ tự này. Ngày 18/12, hệ thống thu được 1.088 bình luận VnExpress, và cả 1.088 đều có mặt trong số liệu real-time.

#### Key Takeaways

- Khi không thể quét hết, thứ tự ưu tiên là một phần của logic nghiệp vụ.
- Theo dõi dữ liệu theo **ngày đăng**. Tổng số bản ghi gửi được vẫn đẹp trong lúc lỗi này xảy ra.

### Lesson 2: Lưu lại kết quả đắt tiền thay vì tính lại

#### Problem Description

- **Bối cảnh:** batch đọc lại toàn bộ dữ liệu mỗi lần chạy để tính đúng các bản ghi đến muộn.
- **Khó khăn:** chấm PhoBERT cho 226.105 tài liệu mất khoảng 105 phút trên 4 nhân. Mỗi bước batch bị giới hạn 2 giờ, nên bước `clean` bị dừng giữa chừng ở lần chạy đầy đủ đầu tiên.
- **Ảnh hưởng:** nếu chấm lại mỗi lần, mỗi đêm batch tốn thêm gần hai giờ, và mỗi sự cố làm mất chừng đó thời gian tính toán.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Chấm lại toàn bộ mỗi lần *(thiết kế ban đầu)* | Đơn giản, không có trạng thái | Thời gian tăng theo toàn bộ lịch sử |
| Chỉ xử lý ngày mới *(cân nhắc)* | Nhanh | Bỏ sót bản ghi đến muộn và bài đã sửa |
| Lưu điểm theo mã băm của nội dung | Đúng với cả bài đã sửa, chỉ chấm phần mới | Thêm một bảng phải quản lý |

#### Final Solution

Điểm được ghi vào bảng `/scores`, khóa là SHA-256 của mã tài liệu, văn bản và tên mô hình. Một phép `left_anti` join tìm ra các tài liệu chưa có điểm. Khi đổi mô hình, khóa thay đổi nên mọi tài liệu tự được chấm lại.

Mô hình chạy trong tiến trình Python, nằm ngoài bộ nhớ heap của JVM. Vì vậy mỗi executor batch được cấp 3 GB heap và thêm 2 GB `memoryOverhead`.

Kết quả: `clean` trên toàn bộ dữ liệu còn 548 giây. Sau các lần mất điện và treo máy, không điểm nào phải chấm lại.

#### Key Takeaways

- Tách phần tính toán đắt ra một bảng riêng, với khóa phản ánh đúng mọi thứ ảnh hưởng tới kết quả.
- Với UDF dùng mô hình học máy, phần cần tăng là `memoryOverhead`, không phải heap.

### Lesson 3: Đo độ trễ của nguồn trước khi chọn watermark

#### Problem Description

- **Bối cảnh:** Tuổi Trẻ duyệt bình luận trước khi hiện, nên lúc viết và lúc crawler thấy cách nhau từ vài phút tới nhiều giờ.
- **Khó khăn:** watermark ngắn làm mất dữ liệu khỏi real-time, watermark dài làm Spark phải giữ nhiều trạng thái hơn.
- **Ảnh hưởng:** con số 2 giờ ban đầu sẽ bỏ mất khoảng 1/6 bình luận Tuổi Trẻ.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Watermark 2 giờ *(tính từ số đo)* | Ít trạng thái | Bỏ 16,7% bình luận Tuổi Trẻ (đo trên 490 bình luận) |
| Watermark 6 giờ | Chỉ bỏ 2,2% | Giữ trạng thái lâu gấp ba |
| Nối khử trùng và cửa sổ trong một truy vấn | Ít thành phần | Spark 4.0.4 không cho phép ở chế độ update |

#### Final Solution

Watermark 6 giờ, khử trùng và cửa sổ là hai truy vấn riêng, mỗi truy vấn một checkpoint. Kết quả cửa sổ được ghi đè theo khóa bằng **số tuyệt đối**, nên chạy lại một micro-batch không làm số bị cộng hai lần.

Chạy thật ngày 18/12: 6 trên 368 bình luận Tuổi Trẻ đến quá muộn, tức **1,6%** so với dự tính 2,2%. Cả 6 được viết sau nửa đêm và chỉ được duyệt lúc 8 giờ sáng. Batch bù lại đủ 6.

#### Key Takeaways

- Watermark là quyết định dựa trên số đo của nguồn dữ liệu.
- Độ trễ ở đây đến từ giờ làm việc của tòa soạn. Crawler chạy dày hơn cũng không rút ngắn được, nên vẫn cần batch layer.

### Lesson 4: File nhỏ và số bản sao trên mạng trễ cao

#### Problem Description

- **Bối cảnh:** bảng `clean` được chia theo ngày (232 ngày) và theo 16 bucket.
- **Khó khăn:** số file bằng ngày × bucket × số tác vụ ghi. Hiện bảng `clean` có 8.333 file cho 839 MB, trung bình khoảng 100 KB mỗi file, trong khi block HDFS mặc định là 128 MB.
- **Ảnh hưởng:** mỗi file cần nhiều lượt trao đổi với NameNode và DataNode. Với độ trễ 150 ms, riêng việc ghi đã mất hàng giờ ở lần đầu.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Giữ 2 bản cho mọi dữ liệu | An toàn như nhau | Ghi mọi file nhỏ qua Internet; `analytics` mất 2.395 giây |
| Giảm số phân vùng shuffle, dùng commit v2 | Ít file và ít bước đổi tên hơn | Commit v2 có thể để lại file dở khi job hỏng |
| Giữ số bản sao theo loại dữ liệu | Nhanh, vẫn bảo vệ dữ liệu gốc | Mất máy thì phải tính lại các bảng dẫn xuất |

#### Final Solution

- Dữ liệu **không tính lại được hoặc tính lại rất đắt** (`/raw`, `/scores`) giữ 2 bản.
- Dữ liệu **tính lại được** (`/clean`, `/curated`) giữ 1 bản, ghi ngay trên máy tính toán.
- Dữ liệu được gom theo bucket trước khi ghi, để mỗi tác vụ không mở file ở mọi bucket.

`analytics` còn 506 giây. Toàn bộ dữ liệu dùng định dạng Parquet nén Snappy; `/raw` chỉ chiếm 216 MB.

#### Key Takeaways

- Tính số file trước khi chọn partition và bucket. Với dữ liệu cỡ này, chia theo tháng thay vì theo ngày sẽ hợp lý hơn, và đây là việc nhóm nên sửa tiếp.
- Số bản sao nên theo giá trị của dữ liệu, không nên dùng chung một con số.

### Lesson 5: Tên dịch vụ trong cụm bị phân giải ra Internet

#### Problem Description

- **Bối cảnh:** các thành phần tìm nhau bằng tên, ví dụ `hdfs-namenode.storage.svc.cluster.local`.
- **Khó khăn:** driver streaming trên node 3 báo `Connection refused` khi gọi NameNode, trong khi cùng image đó chạy tốt trên máy khác.
- **Ảnh hưởng:** cả hai job streaming không khởi động được.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Để operator tự khởi động lại driver | Không cần thao tác | Lỗi lặp lại, vì nguyên nhân nằm ở máy chứ không ở pod |
| Ghi thẳng địa chỉ IP vào cấu hình *(cân nhắc)* | Tránh được DNS | IP của pod đổi sau mỗi lần khởi động |
| So kết quả phân giải tên giữa các node | Chỉ ra đúng node 3 trả về một IP công cộng | Phải vào từng máy |

#### Final Solution

Mạng ở nơi đặt node 3 cấp thêm search domain `DHCP HOST`. Vì `.host` là một đuôi tên miền công cộng, tên dịch vụ được ghép thêm đuôi này và phân giải ra một địa chỉ trên Internet. Bỏ search domain đó thì cả hai job chạy lại ngay.

Bản sửa ban đầu chỉ có hiệu lực tới lần khởi động kế tiếp. Đêm 18/12, node 3 khởi động lại và lỗi quay lại đúng như cũ.

#### Key Takeaways

- Pod kế thừa một phần cấu hình DNS của máy chủ. Máy cá nhân trong mạng gia đình có thể mang theo cấu hình lạ.
- Một bản sửa chưa được viết thành script hoặc cấu hình lâu dài thì chưa xong.

### Lesson 6: Plan đẹp hơn chưa chắc chạy nhanh hơn

#### Problem Description

- **Bối cảnh:** nhóm bucket hai bảng bài báo và bình luận theo `article_key` để join không cần shuffle.
- **Khó khăn:** cần biết kỹ thuật này có đáng với chi phí tạo thêm file hay không.
- **Ảnh hưởng:** nếu không đo, báo cáo dễ khẳng định một cải thiện không có thật.

#### Approaches Tried

| Cách | `analytics`, dữ liệu đến 18/12 | Plan |
| --- | ---: | --- |
| Bật bucketing và broadcast tự động | 682 giây | Không có `Exchange` |
| Tắt cả hai | 662 giây | Có hai bước `Exchange` |

Hai lần chạy dùng cùng dữ liệu và cùng cụm, mỗi cấu hình một lần.

#### Final Solution

Nhóm giữ bucketing vì bảng vẫn đúng và join có thể lớn lên, nhưng không tính nó vào phần cải thiện. Những thay đổi có tác dụng rõ là lưu đệm điểm ([Lesson 2](#lesson-2-lưu-lại-kết-quả-đắt-tiền-thay-vì-tính-lại)) và đưa dữ liệu lại gần nơi tính toán ([Lesson 8](#lesson-8-thêm-máy-ở-xa-làm-batch-chậm-đi)).

Cách giải thích hợp lý nhất: với 250 nghìn tài liệu và các executor cùng nằm trên node 4, shuffle chỉ là chép dữ liệu trong một máy nên vốn đã rẻ.

#### Key Takeaways

- Execution plan cho biết Spark **làm gì**, còn đồng hồ cho biết việc đó **tốn bao nhiêu**. Cần cả hai.
- Tìm nút thắt trước khi chọn kỹ thuật. Ở đây nút thắt là ghi file qua mạng.

### Lesson 7: Trạng thái RUNNING không có nghĩa là đang chạy

#### Problem Description

- **Bối cảnh:** đêm 18/12, hệ thống bắt đầu chạy liên tục và được một script kiểm tra 2 phút một lần.
- **Khó khăn:** `speed-sentiment` đứng 37 phút rồi tự khởi động lại, và sáng hôm đó đứng lần nữa. Trong lúc đứng, pod vẫn `RUNNING` và không ghi dòng `ERROR` nào.
- **Ảnh hưởng:** số liệu real-time trễ tới 37 phút mà giám sát không báo đúng nguyên nhân.

#### Approaches Tried

| Cách | Kết quả |
| --- | --- |
| Xem log và trạng thái pod | Không thấy lỗi |
| Ping giữa các máy với cỡ mặc định | Thông, nên ban đầu nhóm kết luận sai là mạng chập chờn thoáng qua |
| Lấy thread dump và xem hàng đợi TCP ngay lúc job đang đứng | Driver gửi đi gửi lại đúng 1.293 byte mà không tới nơi |
| Ping lần lượt từng cỡ gói | **Gói IP dài đúng 1.395 byte bị rơi 100%**, gói nhỏ hơn và lớn hơn đều qua |

#### Final Solution

TCP gửi lại đoạn dữ liệu với cùng kích thước, nên một đoạn rơi đúng cỡ này sẽ treo kết nối mãi mãi. Nhóm dùng iptables giới hạn MSS của TCP ở 1.240 byte, để không gói TCP nào chạm tới cỡ bị rơi.

Script giám sát có thêm một phép kiểm tra: micro-batch nào đã mở lâu mà chưa commit. Sau khi sửa, cả hai job chạy liên tục 24 giờ không khởi động lại.

Nhóm chưa biết vì sao ZeroTier làm rơi đúng cỡ gói này.

#### Key Takeaways

- Giám sát **tiến độ**, không chỉ trạng thái.
- Với mạng phủ, phải thử nhiều cỡ gói. Cỡ mặc định và cỡ lớn nhất đều có thể qua trong khi một cỡ ở giữa bị rơi.
- Thu thập bằng chứng khi lỗi đang xảy ra. Khởi động lại ngay sẽ xóa mất manh mối.

### Lesson 8: Thêm máy ở xa làm batch chậm đi

#### Problem Description

- **Bối cảnh:** cụm có 4 máy rất khác nhau, từ 8 GB đến 128 GB RAM, đặt ở nhiều nơi.
- **Khó khăn:** batch dùng cả node 2 và node 4 chạy chậm, đôi khi hỏng vì đường mạng tới node 2 chập chờn.
- **Ảnh hưởng:** `clean` mất 1.861 giây, còn `analytics` hỏng khi đọc một block quá 60 giây đủ 4 lần.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Mở rộng ngang: HDFS và tính toán trên 2 máy | Thêm dung lượng, có bản sao thứ hai | Mỗi lượt đọc ghi chịu trễ 150 ms; một máy rớt là job hỏng |
| Mở rộng dọc: dồn batch về máy 128 GB | `clean` còn 515 giây, ổn định | Máy này thành điểm đơn lỗi |
| Ghim driver vào một máy | Dễ đoán | Node 2 mất mạng làm batch đứng |

#### Final Solution

- **Batch** chạy gọn trên node 4, gần dữ liệu. DataNode ở node 2 tạm tắt trong lúc batch chạy rồi bật lại để giữ bản sao.
- **Kafka** vẫn trải trên 3 máy, vì ở đây mục tiêu là chịu lỗi chứ không phải tốc độ.
- Tài nguyên của từng pod được đặt giới hạn theo từng máy. Hệ thống không dùng auto-scaling, vì số máy cố định.

#### Key Takeaways

- Mở rộng ngang chỉ nhanh hơn khi mạng giữa các máy đủ nhanh so với lượng dữ liệu phải trao đổi.
- Phân tán để **chịu lỗi** và phân tán để **tăng tốc** là hai mục tiêu khác nhau, cần quyết định riêng cho từng thành phần.

### Lesson 9: Chạy xong không có nghĩa là gửi đủ

#### Problem Description

- **Bối cảnh:** dữ liệu lịch sử được nạp vào Kafka bằng `kafka-console-producer`.
- **Khó khăn:** script kết thúc bình thường nhưng thiếu khoảng 3.400 bản ghi. Ở một chỗ khác, LDA trả về các mảnh chữ như "kh ng", "th ng" dù mọi test đều đạt.
- **Ảnh hưởng:** 813 bài Tuổi Trẻ và nhiều bình luận bị thiếu trong kết quả; chủ đề LDA không đọc được.

#### Approaches Tried

| Cách | Kết quả |
| --- | --- |
| Tin vào mã thoát của script | Không phát hiện được |
| So số bản ghi ở file gốc, Kafka và bảng `clean` | Thấy ngay đoạn bị thiếu |
| Nạp lại toàn bộ *(cân nhắc)* | Đúng nhưng chậm |
| Nạp lại riêng đoạn 40.000 bản ghi chứa phần thiếu | Nhanh; bản trùng được batch loại bỏ |

#### Final Solution

- Producer chờ lâu hơn, và script đếm số bản ghi trên Kafka rồi báo lỗi nếu không khớp.
- LDA dùng biểu thức `\w` của Java, mặc định không nhận chữ có dấu. Nhóm thêm cờ `(?U)` và viết test bằng câu tiếng Việt có dấu.
- Mỗi ngày có thể đối chiếu hai nhánh bằng `api.reconcile`. Ngày 18/12, hai nhánh lệch 0,38% và giải thích được từng bản ghi.
- Hiện có 305 test, gồm test cho code Spark, API, crawler và manifest triển khai.

#### Key Takeaways

- Đối chiếu số lượng ở mỗi chỗ dữ liệu chuyển từ hệ thống này sang hệ thống khác.
- Dữ liệu test phải giống dữ liệu thật. Test chỉ dùng chữ không dấu sẽ bỏ lọt lỗi này.

### Lesson 10: Bảo vệ hệ thống và tôn trọng nguồn dữ liệu

#### Problem Description

- **Bối cảnh:** hệ thống lưu bình luận của người thật, chạy trên máy cá nhân, và mã nguồn để công khai.
- **Khó khăn:** cần chặn rò rỉ mật khẩu và danh tính người bình luận. Từ 12/12, VOZ còn bật lớp chống bot.
- **Ảnh hưởng:** một mật khẩu bị đưa lên Git là lộ vĩnh viễn. Vượt lớp chống bot là trái ý chủ trang.

#### Approaches Tried

| Vấn đề | Lựa chọn | Đánh đổi |
| --- | --- | --- |
| Mật khẩu | Secret của Kubernetes; file cấu hình máy bị Git bỏ qua | Phải tạo Secret bằng tay khi dựng cụm |
| Danh tính người bình luận | Chỉ lưu bản băm SHA-256 của mã người dùng | Vẫn đếm được người dùng, nhưng người biết mã gốc có thể băm thử để đối chiếu |
| Quyền ghi HDFS giữa Spark và Hive | ACL trên từng thư mục, thay vì mở quyền cho tất cả | Thiếu quyền ở thư mục `/scores` từng làm batch hỏng |
| VOZ chặn bot | Dừng nguồn này, không giả trình duyệt | Mất nguồn diễn đàn |

#### Final Solution

- MongoDB và Elasticsearch yêu cầu đăng nhập; Elasticsearch dùng TLS. Crawler, API, HDFS chạy bằng user thường, và bộ điều phối batch có một Role riêng với quyền giới hạn.
- Crawler đọc `robots.txt`, giãn cách request, và mỗi trang chỉ được crawl từ một máy.
- **Chưa làm:** Kafka và HDFS chưa có xác thực, dashboard chưa có đăng nhập, chưa có audit log. Hiện các dịch vụ này dựa vào việc mạng ZeroTier chỉ cho thành viên tham gia. Như vậy đủ cho bài tập lớn, chưa đủ để đưa ra dùng thật.

#### Key Takeaways

- Băm mã người dùng là ẩn danh một phần. Muốn chặt hơn cần thêm khóa bí mật khi băm.
- Ghi rõ phần bảo mật chưa làm cũng quan trọng như phần đã làm.

### Lesson 11: Có bản sao chưa chắc đã an toàn

#### Problem Description

- **Bối cảnh:** cụm chạy trên máy cá nhân với điện và mạng gia đình.
- **Khó khăn:** ngày 17/12, node 4 mất điện hai lần và treo hai lần; ngày 18/12, node 2 mất kết nối 5 lần.
- **Ảnh hưởng:** sau một lần mất điện, HDFS báo thiếu hàng nghìn block.

#### Approaches Tried

| Cách | Được | Mất |
| --- | --- | --- |
| Xóa các block bị báo thiếu để HDFS khỏe lại *(cân nhắc)* | Nhanh | Có thể xóa mất dữ liệu còn tốt |
| Kiểm tra các DataNode đã đăng ký đủ chưa rồi mới xử lý | Giữ được dữ liệu | Mất thời gian chẩn đoán |
| Dùng 3 bản sao cho Kafka | Mất 1 broker vẫn ghi được | Tốn dung lượng gấp ba; mất 2 broker thì ngừng ghi |

#### Final Solution

Trong lần mất điện đó, một DataNode chưa đăng ký lại với NameNode. Khởi động lại pod của nó thì toàn bộ block trở lại, không mất gì.

Cấu hình cuối cùng: Kafka giữ 3 bản với tối thiểu 2 bản đồng bộ, Spark khôi phục từ checkpoint, và batch chia thành các bước có kết quả lưu lại. Nhờ vậy khi node 2 mất mạng 40 phút, dữ liệu vẫn vào và API vẫn trả lời ([mục 3.8](#38-kiểm-chứng)).

Đợt đó cũng lộ ra một lỗ hổng: 3 block checkpoint tưởng có 2 bản, nhưng một bản đã hỏng từ lần mất điện trước. Khi node 2 rớt, chúng không đọc được cho tới lúc node này trở lại.

#### Key Takeaways

- Block "thiếu" chưa chắc đã mất. Kiểm tra trước khi xóa.
- Số bản sao trên giấy khác số bản sao còn đọc được. Cần định kỳ kiểm tra bản sao hỏng.
- Thử lỗi chủ động (xóa pod, xóa broker) cho biết hệ thống hồi phục ra sao trước khi sự cố thật xảy ra.

---

# Hạn chế và hướng phát triển

| Hạn chế hiện tại | Hướng xử lý |
| --- | --- |
| Batch đang chạy bằng tay và tạm tắt DataNode của node 2 | Đưa quy trình này vào CronJob, hoặc đặt các DataNode gần nhau |
| Nhiều thành phần chỉ có một bản: NameNode, MongoDB, Elasticsearch | Thêm bản sao khi có thêm máy; Elasticsearch dựng lại được từ HDFS |
| Cả hai driver streaming nằm trên node 3 | Cho phép Kubernetes chuyển driver sang node khác |
| Giới hạn MSS mất khi máy khởi động lại | Lưu luật iptables, hoặc giảm MTU của mạng trong cụm |
| Chưa đo độ chính xác của mô hình cảm xúc trên dữ liệu của dự án | Gán nhãn tay một mẫu bài báo và bình luận, tính F1 |
| Crawler bài báo chỉ đọc 100 mục đầu của mỗi trang nên lệch về một số chuyên mục | Chia đều hạn mức theo chuyên mục |
| Giám sát mới có dashboard, chưa có cảnh báo tự động và log tập trung | Thêm luật Alertmanager và Loki như kế hoạch ban đầu |
| Chỉ có hai trang báo, chưa có diễn đàn hay mạng xã hội | Thêm nguồn có API chính thức |

# Chạy lại

- Môi trường phát triển và hướng dẫn chạy: [README.md](../README.md)
- Dựng cụm: [cluster-runbook.md](../infra/docs/cluster-runbook.md), [processing-runbook.md](../infra/docs/processing-runbook.md), [app-runbook.md](../infra/docs/app-runbook.md)
- Khảo sát nguồn dữ liệu: [m1.5-nguon-du-lieu.md](m1.5-nguon-du-lieu.md)
- Kế hoạch và tiến độ: [VietPulse-Plan-and-Tracker.md](../VietPulse-Plan-and-Tracker.md)
