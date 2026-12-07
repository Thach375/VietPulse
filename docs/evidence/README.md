# Kết quả chạy thử trên Compose, 07/12/2026

Chạy trên một máy, Spark local mode, dữ liệu crawl thật. Số đo trên cụm k3s sẽ thêm sau buổi 12/12.

## Luồng từ crawler tới dashboard

- Một lượt crawl thật thu 1.117 bản ghi: 96 bài báo, 921 bình luận, 100 bài VOZ.
- Tổng trong `rt_window` của MongoDB khớp đúng 1.117.

![Dashboard, gồm cả 2.057 bản ghi phát lại và các bản ghi đo độ trễ](dashboard-compose.png)

## PhoBERT ONNX

Mô hình `wonrax/phobert-base-vietnamese-sentiment`, int8, một luồng CPU.

| Chỉ số | Kết quả |
| --- | --- |
| Dung lượng | 136 MB |
| Tốc độ | 24,4 tài liệu/giây |
| Thời gian mỗi tài liệu, p50 / p95 | 30 / 96 ms |
| RAM | 390 MB |
| Lệch xác suất lớn nhất so với bản PyTorch | 0,084 |

## Phát lại tình huống biên

`crawlers.replay`, lượt `1207161314`: gửi 2.145 bản ghi trong 0,69 giây, đối chiếu đúng hết sau 79 giây.

| Tình huống | Gửi | Kỳ vọng | Thực tế |
| --- | --- | --- | --- |
| Tin tăng vọt | 2.000 | 2.000 tài liệu | 2.000 |
| Trùng, mỗi bản gửi 5 lần | 100 | 20 tài liệu | 20 |
| Đến muộn 1–30 giờ | 25 | 25 tài liệu | 25 |
| Văn bản khó | 12 | 12 tài liệu | 12 |
| Sai định dạng | 8 | 8 bản ghi vào DLQ | 8 |

## Độ trễ từ lúc gửi vào Kafka tới lúc API trả ra

12 mẫu, trigger 30 giây, `spark.sql.shuffle.partitions=8` như trên cụm. Đơn vị giây; số gốc ở [latency-compose-8-partitions.json](latency-compose-8-partitions.json).

| Đường | p50 | p95 | Lớn nhất |
| --- | --- | --- | --- |
| Tìm kiếm, qua Elasticsearch | 24,7 | 31,4 | 38,2 |
| Dòng thời gian, qua ô 5 phút trong MongoDB | 51,2 | 61,6 | 71,1 |

Lượt đo trước đó ([latency-compose.json](latency-compose.json)) dùng 200 partition mặc định, p50 là 33,5 và 66,1 giây. Trong lượt đó máy còn chạy test và build image, nên **không dùng hai lượt này làm số trước và sau tối ưu**.

## Kiểm thử tự động

Trên Linux với Spark 4.0.4: 275 test đạt, 1 test lỗi vì container không có `git`.
