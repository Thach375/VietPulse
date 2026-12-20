# Đầu vào cho báo cáo và slide

Dành cho Thắng (viết báo cáo 4 phần và slide, hạn trước 18/12/2026). File này chỉ ra nội dung nằm ở đâu và khi nào có số liệu thật.

**Bản báo cáo v1 (19/12):** [BaoCao-VietPulse-v1.md](BaoCao-VietPulse-v1.md). Số liệu trong đó đã đối chiếu với file gốc; sửa tiếp trên bản này.

## Viết được ngay (không cần số liệu)

| Nội dung | Nguồn trong repo |
| --- | --- |
| Bài toán, mục tiêu, phạm vi | chương 1 của [báo cáo final](BaoCao-VietPulse-final.md) |
| Kiến trúc Lambda, sơ đồ | chương 3 của báo cáo final |
| Nguồn dữ liệu, cách crawl lịch sự, bình luận đến muộn | `docs/m1.5-nguon-du-lieu.md`, `infra/docs/backfill.md` |
| Hợp đồng dữ liệu, các bảng, MongoDB, Elasticsearch | `contracts/batch-serving.md` (đọc mục 0 trước: các điều chỉnh ngày 12/12) |
| Speed layer: watermark, khử trùng, DLQ | mục 3.4 của báo cáo final, `docs/m2.3-speed-sentiment.md` |
| Batch layer: PhoBERT, chủ đề, thực thể, LDA, khoảng cách báo chí và dư luận, PageRank | `contracts/batch-serving.md` mục 0, 6; `jobs/batch.py` (docstring đầu file) |
| Triển khai: k3s 4 node qua ZeroTier, Strimzi, HDFS/Hive, MongoDB, ECK, Spark Operator | `infra/docs/session-1.md`, `infra/docs/processing-runbook.md` |
| Các quyết định kiến trúc (ADR) | mục 2.3 và chương 3 của báo cáo final |
| Đối chiếu yêu cầu Spark của guideline | `docs/m4.7-spark-requirements.md` |
| Sự cố đã gặp, cho Lessons Learned | bảng "Khi có lỗi" trong `infra/docs/session-1.md`; VOZ chặn bot; GHCR chậm ở Việt Nam |

## Số liệu sẽ có (Thái gửi)

| Bằng chứng | File | Dự kiến |
| --- | --- | --- |
| Số đo trên Compose (PhoBERT, replay, độ trễ) | `docs/evidence/README.md` | đã có |
| Ảnh Grafana, dashboard trên cụm | `docs/evidence/*.png` | tối 13/12 |
| Replay tình huống biên trên cụm | `docs/evidence/replay-k3s.json` | tối 14/12 |
| Kiểm thử chịu lỗi (kill pod, broker) | `docs/evidence/fault-k3s.md` | tối 14/12 |
| Độ trễ Kafka → API trên cụm | `docs/evidence/latency-k3s.json` | tối 14/12 |
| Khối lượng dữ liệu (số bản ghi theo nguồn, số ngày) | `python -m crawlers.backfill stats`, `batch_runs` | tối 15/12 |
| Hiệu năng trước và sau tối ưu | `docs/evidence/batch-perf.jsonl` | tối 15/12 |
| Chạy real-time 24 giờ (07:16 18/12 → 07:20 19/12), đối chiếu batch và real-time | `docs/evidence/reconcile-2026-12-18.json`, `rt-2026-12-18.json`, `soak-24h.txt`, ảnh Grafana `node2-mat-ket-noi`, `24h-sang`, `24h-trua`, `24h-toi`, `24h-sang-19` | đã có (19/12) |
| Sự cố vận hành và bài học | [`docs/evidence/su-co-van-hanh.md`](evidence/su-co-van-hanh.md) | 17/12 |

Nếu đêm nào trễ, số liệu lùi một ngày; để sẵn chỗ trống trong báo cáo và slide.

## Điểm cần nói thẳng trong báo cáo

- Phạm vi đã được điều chỉnh: bỏ YouTube (phần tùy chọn), thay GraphFrames bằng PageRank tự viết, backfill chỉ VnExpress và Tuổi Trẻ.
- VOZ chặn bot bằng Cloudflare từ 12/12/2026; nhóm không vượt chặn, nên "dư luận" chủ yếu là bình luận báo.
- Khối lượng dữ liệu thấp hơn mục tiêu "vài triệu bản ghi" do giới hạn tốc độ crawl lịch sự; ghi con số thật.
- Cụm chạy trên máy cá nhân qua ZeroTier và chỉ bật buổi tối.
