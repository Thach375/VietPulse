# Kiểm thử chịu lỗi trên cụm k3s (12/12/2026)

Cụm có 4 node qua ZeroTier. Kafka gồm 3 broker và mỗi broker kiêm controller KRaft: `vietpulse-batch-0` (node 2), `vietpulse-data-1` (node 4), `vietpulse-streaming-2` (node 3). Topic có RF=3, minISR=2, crawler gửi với `acks=all`. Job streaming chạy driver trên node 3 và executor trên node 4, với restartPolicy `OnFailure`, mỗi lần thử lại cách nhau 30 giây. Checkpoint lưu trên HDFS.

Giờ ghi theo giờ Việt Nam. Bộ dữ liệu phát lại có 2.145 bản ghi: 2.000 bản tin tăng vọt, 20 bản trùng, 25 bản đến muộn, 12 bản văn bản khó và 8 bản sai định dạng phải vào DLQ.

## Lần 0: phát lại khi không có lỗi

- 20:42, run `1212134222`, kết quả `"ok": true`, ở [replay-k3s.json](replay-k3s.json).

## Lần 1: xóa pod, đồng thời mất một node ngoài kế hoạch

| Giờ | Sự kiện |
| --- | --- |
| 20:46:23 | Node 3 (máy của Đạt) gửi heartbeat lần cuối rồi mất mạng. Lỗi mạng thật, không do kịch bản gây ra |
| 20:46:46 | Gửi replay, run `1212134643` |
| 20:46:52 | Xóa executor speed-sentiment; executor mới Running sau khoảng 9 giây |
| 20:47:01 | Xóa driver speed-sentiment; operator nộp lại lúc 20:47:07, driver mới chạy lúc 20:47:11, executor lúc 20:47:24 (hồi phục sau khoảng 23 giây) |
| 20:47:28 | Xóa broker `vietpulse-batch-0`, lúc đó đang là leader KRaft (epoch 14) |
| 20:47–21:00 | Quorum chỉ còn node 1 vì node 3 mất mạng, nên không bầu được leader. `vietpulse-batch-0` rơi vào CrashLoopBackOff với lỗi `IllegalStateException: Cannot transition to Follower with leader 0 and epoch 14 since it matches the local node.id`. Trong khoảng này Kafka không nhận ghi |
| khoảng 20:57 | Node 3 có mạng lại. KRaft bầu node 1 làm leader (epoch 15); `vietpulse-batch-0` tự lên lại sau lần restart thứ 7, không phải can thiệp tay |
| 20:57:50 | Spark Operator tự nộp lại raw-ingest và speed-sentiment, vì driver của cả hai nằm trên node 3 |
| 21:03 | 4 node Ready, 3 broker 1/1, 0 partition thiếu replica |
| 21:05 | `verify` run `1212134643` cho kết quả `"ok": true`: không mất, không trùng, đủ 8 bản trong DLQ |

Lần 1 có thể chưa đủ chặt, vì speed layer có lẽ đã xử lý xong replay trước khi pod bị xóa. Lần 2 xóa pod ngay trong lúc dữ liệu đang được gửi.

## Lần 2: xóa driver và broker trong lúc đang gửi

Kiểm tra trước khi bắt đầu: 4 node Ready, 3 broker 1/1.

| Giờ | Sự kiện |
| --- | --- |
| 21:04:16 | Pod replay bắt đầu gửi, run `1212140415`. Cùng lúc xóa driver speed-sentiment và broker `vietpulse-batch-0`, lúc này không còn là leader KRaft |
| 21:04:22 | Operator nộp lại speed-sentiment (lần nộp thứ 4); Strimzi tạo lại pod broker |
| 21:04:26 | Replay gửi xong 2.145 bản ghi trong 8,9 giây với `acks=all`, dù chỉ còn 2 broker |
| 21:04:45 | Broker Ready, executor speed-sentiment Running: cả hai hồi phục sau khoảng 29 giây |
| 21:08:56 | `verify` cho kết quả `"ok": true`: đủ 2.000, 20, 25 và 12 tài liệu, đủ 8 bản DLQ; không mất, không trùng. Số liệu đầy đủ sau khoảng 4 phút vì job phải đọc lại từ checkpoint |

Sau lượt thử: 0 partition thiếu replica.

## Rút ra

- Mất một broker vẫn chịu được: với minISR=2, ghi vẫn thành công. Mất hai controller trong ba thì Kafka dừng ghi cho tới khi một trong hai quay lại. Vì vậy chỉ xóa broker để thử nghiệm khi cả 4 node đã `Ready`; bước này đã thêm vào [app-runbook.md](../../infra/docs/app-runbook.md).
- Khi quorum hồi phục, cả Kafka lẫn Spark tự trở lại trạng thái bình thường mà không mất dữ liệu: Kafka giữ log, Spark có checkpoint và `OnFailure` retry.
- Driver của cả hai job streaming đều nằm trên node 3, nên node 3 là điểm yếu nhất của cụm: đây là máy ảo, đường mạng đi qua relay ZeroTier với độ trễ khoảng 150 ms.
