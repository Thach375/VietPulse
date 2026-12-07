# VietPulse

VietPulse là hệ thống big data theo dõi cảm xúc và xu hướng chủ đề của dư luận Việt Nam gần thời gian thực. Hệ thống thu thập bài viết trên báo điện tử, bình luận dưới bài báo và bài đăng trên diễn đàn VOZ, rồi phân tích xem chủ đề nào đang nóng lên và công chúng đang phản ứng tích cực hay tiêu cực.

Đây là milestone project của môn IT4043E Big Data Storage and Processing (HUST).

## Hệ thống trả lời được gì

- Chủ đề và nhân vật nào đang được nhắc đến nhiều, cảm xúc về chúng ra sao trong vài giờ gần nhất.
- Giọng điệu của bài báo khác phản ứng của người đọc ở đâu.
- Cảm xúc theo chủ đề và theo nguồn thay đổi thế nào qua nhiều tháng.

## Kiến trúc

Dự án dùng kiến trúc Lambda. Dữ liệu từ crawler đi vào Kafka, rồi tách làm hai nhánh:

- **Speed layer:** Spark Structured Streaming cho kết quả trong vài phút.
- **Batch layer:** Spark batch tính lại toàn bộ trên HDFS mỗi đêm để có số liệu chính xác.

Kết quả của hai nhánh được gộp theo mốc T: MongoDB giữ các view, Elasticsearch giữ tài liệu để tìm kiếm. Dashboard dùng Kibana và Streamlit. Toàn bộ hệ thống chạy trên Kubernetes (k3s).

**Công nghệ chính:** Kafka · Spark (PySpark) · HDFS · MongoDB · Elasticsearch · PhoBERT · k3s · Prometheus, Grafana

Kế hoạch chi tiết và tiến độ hằng tuần: [VietPulse-Plan-and-Tracker.md](VietPulse-Plan-and-Tracker.md)

## Cấu trúc repo

```text
common/      logic dùng chung cho crawler, speed layer và batch layer (envelope, làm sạch, chấm điểm)
contracts/   hợp đồng dữ liệu dạng máy đọc được (JSON Schema)
crawlers/    crawler báo điện tử, bình luận và VOZ; công cụ phát lại và đo độ trễ
jobs/        Spark job của speed layer và batch layer, công cụ tạo mapping Elasticsearch
api/         FastAPI gộp số batch và số real-time theo mốc T
dashboards/  dashboard Streamlit
scripts/     xuất mô hình PhoBERT sang ONNX
k8s/         manifest triển khai trên k3s
infra/       script và hướng dẫn dựng cụm
tests/       pytest
docs/        tài liệu kỹ thuật, kết quả khảo sát và đo đạc
docker/      Dockerfile và file phụ cho docker-compose
```

## Bắt đầu

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -e ".[crawler,dev]"
pytest
python -m crawlers.sample --out data/samples   # crawl thử, xem docs/m1.5-nguon-du-lieu.md
```

## Môi trường dev

`docker-compose.yml` dựng Kafka, Spark, MongoDB, Elasticsearch và Kibana trên máy cá nhân. Cần Docker Desktop (hoặc Docker Engine kèm Compose v2), và cấp cho Docker ít nhất 8 GB RAM.

```bash
docker compose up -d --build
docker compose ps                                              # chờ các dịch vụ healthy, kafka-init thoát với mã 0
docker compose exec spark spark-submit docker/spark-dev/smoke_test.py   # in "Môi trường dev OK"
```

Lần chạy Spark đầu tiên tải jar connector nên mất vài phút; các lần sau dùng lại volume `ivy-cache`.

| Dịch vụ | Từ máy host | Từ container khác | Phiên bản |
| --- | --- | --- | --- |
| Kafka (KRaft) | `localhost:9094` | `kafka:9092` | 4.0.0 |
| Spark (local mode, Python 3.11) | UI `localhost:4040` khi có job | chạy bằng `docker compose exec spark ...` | 4.0.4 |
| MongoDB | `localhost:27017` | `mongodb:27017` | 7.0.14 |
| Elasticsearch | `localhost:9200` | `elasticsearch:9200` | 8.15.3 |
| Kibana | `localhost:5601` | | 8.15.3 |

- Repo được mount vào `/workspace` trong container Spark, nên sửa code trên máy là chạy được ngay.
- Bản dev không bật bảo mật và chỉ mở cổng trên `127.0.0.1`.
- `docker compose down` xóa dữ liệu Kafka (topic được tạo lại ở lần `up` sau). `docker compose down -v` xóa cả dữ liệu MongoDB và Elasticsearch.
- Bản dev không có HDFS: job Spark đọc ghi thư mục local, ví dụ `/workspace/data/`.

Quy trình nhánh, commit và pull request: [CONTRIBUTING.md](CONTRIBUTING.md)

## Speed layer bản đầu (M2.3)

Query A đọc ba topic raw, chấm sentiment bằng luật và upsert tài liệu vào `vp-docs`; bản ghi lỗi sang Kafka `dlq.raw` và Elasticsearch `vp-dlq` (alias, ILM 3 ngày).

```bash
docker compose exec spark python -m jobs.setup_elasticsearch --url http://elasticsearch:9200
docker compose exec spark spark-submit jobs/speed_sentiment.py
```

Hướng dẫn chạy, checkpoint, mapping và kiểm thử toàn luồng: [docs/m2.3-speed-sentiment.md](docs/m2.3-speed-sentiment.md).

## Chạy thông cả luồng (M2.2–M2.4)

Crawler → Kafka → speed-sentiment → Elasticsearch → Kibana trên docker-compose:

```bash
docker compose up -d --build
docker compose exec spark python -m jobs.setup_elasticsearch --url http://elasticsearch:9200
python -m jobs.setup_kibana --url http://localhost:5601          # tạo dashboard "VietPulse · Real-time"
docker compose exec -d spark spark-submit jobs/speed_sentiment.py  # speed layer chạy nền, liên tục
python -m crawlers.run --interval-minutes 15                       # crawler chạy trên máy host
```

- Dashboard: <http://localhost:5601/app/dashboards#/view/vp-realtime>. Tự làm mới mỗi 30 giây.
- `python -m crawlers.run --once` quét một lượt rồi thoát; `--sites tuoitre,vnexpress --max-new-articles 5` để chạy nhanh khi demo.
- Ô tổng hợp 5 phút trong MongoDB và điểm PhoBERT chỉ có khi chạy speed layer theo mục [API và dashboard](#api-và-dashboard) bên dưới.
- Crawler nhớ bản ghi đã gửi trong `data/state/crawler.sqlite`, nên chạy lại không gửi trùng. Xóa file này để gửi lại từ đầu.
- Bình luận của mỗi bài được quét lại theo lịch: 15 phút một lần trong 6 giờ đầu, mỗi giờ một lần đến giờ thứ 48, lần cuối ở giờ thứ 72.

## API và dashboard

Speed layer với PhoBERT và ô tổng hợp 5 phút. Bước đầu xuất mô hình trên máy host, chỉ làm một lần:

```bash
pip install torch onnx onnxscript -e ".[crawler,sentiment,api,dashboard]"
python scripts/export_sentiment_onnx.py --output data/models/sentiment
docker compose exec -d spark spark-submit jobs/speed_sentiment.py --enable-windows   --mongo-uri "mongodb://mongodb:27017/?directConnection=true" --mongo-password-file ""   --sentiment-model-dir /workspace/data/models/sentiment
```

API và dashboard, mỗi lệnh một cửa sổ:

```bash
uvicorn api.main:app --port 8000                  # http://localhost:8000/docs
python -m streamlit run dashboards/app.py         # http://localhost:8501
```

Xem thử dashboard đầy đủ khi chưa có số batch: `python -m api.seed_fake`, rồi chạy API với biến môi trường `VP_MONGO_DB=vietpulse_fake`.

Phát lại tình huống biên và đo độ trễ:

```bash
python -m crawlers.replay send                    # in ra mã run
python -m crawlers.replay verify --run <mã>
python -m crawlers.measure_latency --samples 12
```

Triển khai trên cụm: [processing-runbook.md](infra/docs/processing-runbook.md), rồi [app-runbook.md](infra/docs/app-runbook.md).
