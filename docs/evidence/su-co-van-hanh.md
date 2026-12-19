# Sự cố vận hành trên cụm, từ đêm 16/12 đến sáng 19/12

Cụm gồm 4 máy cá nhân nối qua ZeroTier (độ trễ giữa các máy khoảng 150 ms). Giờ ghi theo giờ Việt Nam. Mục "nguyên nhân" ghi rõ chỗ nào mới là phỏng đoán.

| Giờ (17/12) | Sự cố | Nguyên nhân | Đã xử lý |
|---|---|---|---|
| ~01:11 | Kafka không còn quorum, broker khởi động lại liên tục | Node 3 đang được tắt rồi bật lại, chỉ còn 2 broker và các broker chưa lên đủ | Tự hồi phục khi node 3 lên lại (01:14) |
| 01:16–01:59 | Chép image 1 GB giữa các máy bị cụt ở cuối, hỏng nhiều lần | Phỏng đoán: đẩy qua `ssh` vào `sudo` bật `use_pty`, chưa kiểm chứng | Chép file bằng `rsync`, kiểm SHA-256, rồi import từ file |
| ~02:10 | Job streaming trên node 3 không kết nối được NameNode | Mạng của node 3 cấp thêm search domain `DHCP HOST`; `.host` là đuôi công cộng nên tên dịch vụ trong cụm bị phân giải ra IP ngoài internet | Bỏ search domain đó bằng `resolvectl` (tạm, mất khi khởi động lại) |
| ~02:11 và 08:20 | Batch hỏng ở bước lưu điểm sentiment | Thư mục HDFS `/vietpulse/scores` chưa được tạo; thư mục rỗng hoặc ghi dở làm Spark không đọc được Parquet | Cấp quyền ghi cho user `spark`; sửa code để kiểm tra file `_SUCCESS` |
| 02:25 | Node 4 treo cứng, màn hình đen dù nguồn vẫn chạy | Chưa xác định. Ngay trước đó nhiệt độ khoảng 53°C, RAM còn trống khoảng 111 GiB, CPU khoảng 9% | Khởi động lại lúc 08:06 |
| 02:37 và 08:36 | Phép thử batch bị cắt sau 15 phút | Giới hạn của script kiểm tra, không đủ cho lần chấm điểm đầu | Chạy batch không qua giới hạn này |
| 08:50 | Đẩy backfill đứng khi còn khoảng 3.500 bản ghi | Kết nối `kubectl exec` không đóng được luồng (quan sát, chưa rõ gốc) | Đẩy lại 9.000 bản ghi cuối; batch loại bản trùng |
| 08:30–09:00 | Ghi bảng `clean` rất chậm (hàng nghìn file nhỏ) | Mỗi file đi qua ZeroTier nhiều lượt: bản sao thứ hai, commit v1, nhiều tác vụ trên mỗi ngày và bucket | Replication 1 cho dữ liệu tính lại được, commit v2, giảm phân vùng; sau đó gom theo bucket trước khi ghi |
| 11:02 | `clean` bị dừng ở 2 giờ | Bộ điều phối batch giới hạn 7.200 giây mỗi bước; riêng chấm 226.105 tài liệu mất khoảng 105 phút | Chạy từng bước riêng; điểm đã lưu nên không chấm lại |
| 11:14–11:21 | Node 2 mất mạng, batch đứng | Driver batch bị ghim cố định vào node 2 | Tạm chuyển driver sang node 4 |
| ~11:37–12:14 | Mất điện tại node 4 | Sự cố điện | 127 file hỏng, tất cả trong thư mục đang ghi dở `clean/articles`; HDFS vào safe mode. Thoát safe mode, xóa thư mục dở, chạy lại |
| 13:06–13:19 | Mất điện tại node 4 lần thứ hai, khi `analytics` đang chạy | Sự cố điện | Sau khi máy lên, datanode node 2 không tự đăng ký lại với NameNode nên hàng nghìn block bị báo thiếu. Khởi động lại pod đó: HDFS HEALTHY, 0 block thiếu, 0 block hỏng. Tạo lại hai job streaming, chạy lại từ `analytics` (không phải chạy lại `clean`) |
| 13:28–13:30 | NameNode bị OOMKilled hai lần, `analytics` mất kết nối | Lỗi thao tác: chạy nhiều tiến trình `hdfs dfs -get` song song ngay trong pod NameNode (giới hạn 2 GB) | NameNode tự khởi động lại; không chạy việc nặng trong pod đó nữa; chạy lại `analytics` |
| 13:31–14:02 | `analytics` hỏng: một tác vụ đọc quá 60 giây đủ 4 lần | Bảng `clean` chỉ có 1 bản, một nửa nằm trên node 2; đường ZeroTier tới node 2 chập chờn (có lần ping mất 70% gói) | Tạm tắt datanode node 2 để batch đọc ghi toàn bộ trên node 4 |
| Phát hiện 13:45 | Lần đẩy backfill buổi sáng thiếu khoảng 3.400 bản ghi (813 bài Tuổi Trẻ, còn lại là bình luận) mà script vẫn chạy tiếp | `kafka-console-producer` mặc định chờ 1,5 giây và thử lại ít lần rồi bỏ bản ghi; script không đối chiếu số lượng | Đẩy lại đoạn 40.000 bản ghi chứa phần thiếu, topic nhận đủ 40.000; sửa `push-backfill.sh` để chờ lâu hơn và báo lỗi khi thiếu |
| 14:33 | `analytics` hỏng ở bước đăng ký bảng sau khi đã tính xong | Lỗi code: chạy `MSCK REPAIR TABLE` cho `lda_topics` là bảng không có partition | Sửa `register_table`, thêm test, chạy lại |
| 14:55 | Batch PASS nhưng API `/lda` trả rỗng | Lỗi code: `publish` xóa chủ đề LDA có `run_id` khác mình, tức là xóa chính kết quả của `analytics` khi hai bước chạy riêng | Sửa điều kiện xóa, thêm test, chạy lại `publish` |
| 15:00 | Từ khóa chủ đề LDA là mảnh chữ (“kh ng”, “th ng”) | Lỗi code: `\w` của Java mặc định chỉ gồm chữ không dấu nên tách từ tiếng Việt sai | Thêm cờ `(?U)`, thêm test, chạy lại `analytics` và `publish` |
| ~18:58 | Node 4 treo cứng lần hai khi `clean` đang chạy, phải giữ nút nguồn | Chưa xác định. Số liệu trước khi treo: CPU 23%, nhiệt độ CPU cao nhất khoảng 69°C, RAM trống 102 GiB, không nghẽn I/O; kernel không ghi lỗi | Khởi động lại lúc 19:39, bật lại datanode node 2 và job streaming. Từ 20:15 tắt trạng thái C6 của CPU và tiết kiệm điện SATA để thử (nghi phạm, chưa xác nhận) |

## Chạy thử real-time 1 giờ (17/12, 21:35–22:36)

- 26 mẫu, mỗi 2 phút: không node nào rớt, không job streaming hay broker Kafka nào khởi động lại, API luôn trả lời, không mất gói tới node 2 và node 3. Không có cảnh báo nào.
- Đối chiếu trong ngày 17/12 lúc 22:23: số bài báo trên biểu đồ real-time bằng số trong chỉ mục tìm kiếm (159). Số bình luận lệch: 62 trên biểu đồ, 150 trong tìm kiếm.
- Nguyên nhân lệch: nhánh cửa sổ real-time bỏ bản ghi đến trễ quá 6 giờ (watermark). Trong 150 bình luận có 90 cái được thu sau khi đăng hơn 6 giờ. Đây là hành vi theo thiết kế; batch ban đêm cộng lại đầy đủ. Lúc đó đoán là do cụm tắt nhiều lần; đoán này chưa đủ, xem mục dưới về crawler bình luận.

## Khởi động lại cụm trước lần chạy 24 giờ (đêm 18/12)

| Giờ | Hiện tượng | Nguyên nhân | Cách xử lý |
| --- | --- | --- | --- |
| 01:38–01:44 | HDFS chỉ đọc (safe mode) khi node 2 chưa bật | NameNode cần tối thiểu 2 datanode mới rời safe mode | Bật node 2, HDFS tự rời safe mode, không thiếu block |
| 01:45–01:49 | Driver streaming báo `Connection refused` tới NameNode | Node 3 khởi động lại nên mất chỉnh sửa DNS; tên dịch vụ trong cụm lại phân giải ra IP ngoài | Chạy lại `resolvectl domain enp0s3 ""`, khởi động lại broker trên node 3 (tạo trước khi sửa), tạo lại hai job streaming |

Trong lần chạy 24 giờ, node 2 mất kết nối khoảng 4 phút (khoảng 02:06–02:10). Máy không sleep và không khởi động lại, chỉ mất đường mạng tới control plane. Nguyên nhân chưa xác định; máy đang bật đồng thời mạng dây và Wi-Fi (mới là phỏng đoán). Hai job streaming không khởi động lại, Kafka còn đủ 2 broker để ghi, sau đó HDFS không thiếu block và Kafka không thiếu bản sao.

Streaming chạy ổn định từ khoảng 01:52. Khung đo real-time: 02:00 ngày 18/12 đến 02:00 ngày 19/12; đối chiếu theo dữ liệu ngày 18/12, phần 00:00–02:00 được xử lý bù.

Bài học: chỉnh sửa DNS trên node 3 cần được lưu vĩnh viễn, nếu không sẽ phải làm lại sau mỗi lần khởi động.

## Crawler bình luận quét bài cũ trước (phát hiện khoảng 02:33 ngày 18/12)

- Triệu chứng: số bình luận VnExpress theo ngày đăng giảm dần (15/12: 1027, 16/12: 443, 17/12: 20); không có bình luận VnExpress nào mới hơn 17:59 ngày 17/12.
- Nguyên nhân: `crawlers/publish.py` xếp bài trong 72 giờ theo thứ tự cũ trước rồi chỉ quét 100 bài đầu mỗi báo. Đo lúc 02:33: VnExpress có 302 bài trong 72 giờ, 100 bài được quét đều đã đăng 41–72 giờ; Tuổi Trẻ có 256 bài, được quét các bài 18–68 giờ.
- Ảnh hưởng: phần lớn bình luận đến trễ hơn 6 giờ nên không vào biểu đồ real-time.
- Sửa: xếp bài mới trước, thêm test (`tests/test_crawler_publish.py`).
- Áp lên cụm lúc 02:37 (ConfigMap, chưa build image mới). Lượt 02:50 gửi 500 bản ghi trong 5 phút 49 giây; lúc 03:05 real-time ngày 18/12 có 11 bình luận, bằng số trong tìm kiếm.

## `speed-sentiment` đứng rồi tự khởi động lại (18/12): ZeroTier làm rơi một cỡ gói

**Triệu chứng.** Theo thời điểm ghi `commits` trong checkpoint, batch của `speed-sentiment` mở lúc 03:11 đến 03:48 mới xong. Driver chuyển sang Failed lúc 03:45:23, operator tự nộp lại. Khoảng 06:52 job đứng lần nữa theo cùng kiểu. Script giám sát lúc đó không phát hiện được vì driver vẫn `RUNNING` và không ghi `ERROR`.

**Truy vết (07:07–07:12, trong lúc đang đứng).**
- Executor (node 4) kéo một khối broadcast từ driver (node 3), kết nối im 120 giây thì bị coi là chết, rồi thử lại. Executor chỉ có 1 core nên một tác vụ kẹt làm cả hai truy vấn chờ; 4 lần thất bại thì driver chết.
- Phía driver: 1.293 byte nằm trong hàng gửi, gửi lại 8 lần không tới.
- Ping có cờ DF qua mạng pod: cỡ 1317 byte (gói IP 1345) mất 100% giữa mọi cặp đã đo, cả hai chiều; 1316 byte trở xuống và 1318 byte trở lên đều qua.
- Ping thẳng qua ZeroTier: cỡ 1367 byte (gói IP 1395 = 1345 + 50 byte VXLAN) mất 100%.
- 1.293 byte dữ liệu TCP + 52 byte header = đúng 1345.

**Nguyên nhân.** Mạng ZeroTier giữa các máy làm rơi mọi gói IP dài đúng 1395 byte. Đoạn TCP cuối nào rơi đúng cỡ đó sẽ được gửi lại với cùng cỡ mãi, nên kết nối treo. Vì sao ZeroTier rơi đúng cỡ này thì chưa biết.

**Cách xử lý (07:15).** Ép MSS 1240 bằng iptables trên node 4, node 3 và node 1 (`infra/local/mss-clamp.sh`), rồi tạo lại hai job streaming. Các kết nối driver–executor mới dùng MSS 1228. Luật mất khi máy khởi động lại.

**Ảnh hưởng tới lần chạy 24 giờ.** Real-time bị trễ tối đa khoảng 37 phút trong hai đợt (03:11–03:48 và khoảng 06:52–07:16). Kafka và checkpoint giữ nguyên nên các batch đang dở được chạy lại sau khi khởi động.

**Chưa kiểm chứng.** Một số lỗi "đứng không rõ lý do" trước đó (chép image bị cụt ở cuối, `kubectl exec` không đóng luồng) có thể cùng gốc này.

## Node 2 mất kết nối lần hai (18/12, khoảng 09:10–09:19)

- Soak ghi mất 100% gói tới node 2 từ 09:12, node 2 NotReady, 21 partition Kafka thiếu bản sao (broker `batch-0` trên node 2 không đồng bộ được). Lúc 09:18 ping thông lại nhưng trễ tới 2,2 giây và mất 10% gói; 09:19 trở lại bình thường (144 ms, 0% mất gói), node Ready, Kafka không thiếu bản sao, HDFS không thiếu block.
- Hai job streaming không khởi động lại, API không gián đoạn, cửa sổ real-time vẫn tiến. Cùng kiểu với đợt 02:06–02:10. Nguyên nhân chưa xác định; chưa có bằng chứng gắn với lỗi gói 1395 byte nên không nối hai việc này.

Lần thứ ba (15:56–15:59): node 2 NotReady khoảng 3 phút nhưng ping không mất gói; HDFS khôi phục đường ghi checkpoint của `speed-sentiment` (chậm 62 giây, ghi một dòng ERROR) rồi xong, không batch nào hỏng. Phỏng đoán chưa kiểm chứng: các kết nối dài hạn của kubelet tới node 1 được mở trước khi áp luật MSS nên chưa được bảo vệ (lúc 16:00 node 1 còn 43 kết nối tới cổng 6443 dùng MSS 2698–2748, so với 11 kết nối đã dùng MSS 1228). Chỉ khởi động lại k3s agent hoặc máy mới làm các kết nối đó dùng MSS mới.

Lần thứ tư (16:04–16:11): node 2 lại NotReady khoảng 7 phút, 21 partition Kafka thiếu bản sao tạm thời, tự hồi phục; hai job streaming, API và crawler không gián đoạn. Cả bốn lần node 2 rớt trong ngày (02:06, 09:10, 15:56, 16:04) đều tự hồi phục; nguyên nhân chưa xác định.

Lần thứ năm (19:46–20:26, khoảng 40 phút, lần dài nhất): node 2 NotReady, ping mất 100%; về lại lúc khoảng 20:25, Kafka đủ bản sao lúc 20:26, HDFS 2 datanode và 0 block thiếu. Tác động đo được:
- Job `news-articles` lượt 19:45 hỏng (`Kafka did not acknowledge the crawler envelope`) vì broker trên node 2 mất lúc đang ghi. Trạng thái không được ghi nên lượt 20:00 gửi lại, không mất bản ghi.
- Ghi checkpoint của hai job streaming lên HDFS chờ khoảng 66 giây mỗi lần cho tới khi NameNode coi datanode trên node 2 là chết (khoảng 19:59). Batch `speed-sentiment` mở lúc 19:52 phải đến 19:59 mới xong; sau đó các batch commit lại bình thường.
- HDFS báo 3 block thiếu, đều là 3 file parquet cũ trong `checkpoints/speed-sentiment-dedup-output`, bản sao tốt duy nhất nằm trên node 2 (bản trên node 4 hỏng sau các lần mất điện hôm trước). Block không mất mà chỉ không có datanode phục vụ; sẽ trở lại khi node 2 online.
- Kafka thiếu bản sao 21 partition, không partition nào ngừng ghi.

## Bài học

- **Lưu kết quả trung gian đắt tiền.** Điểm sentiment được lưu riêng nên 105 phút tính toán không mất qua các lần hỏng sau đó.
- **Phân biệt dữ liệu gốc và dữ liệu tính lại được.** Sau mất điện, dữ liệu thô (replication 2), điểm và checkpoint còn nguyên. Phần hỏng là bảng đang ghi dở, dựng lại được từ dữ liệu gốc.
- **Test trên một máy không lộ hết lỗi phân tán.** Quyền HDFS, số file nhỏ, giới hạn thời gian và DNS chỉ xuất hiện trên cụm thật.
- **Máy cá nhân và mạng gia đình là điểm yếu chính.** Trong một đêm gặp treo máy, mất điện, mất mạng và đổi cấu hình DNS. Driver ghim vào một máy biến máy đó thành điểm đơn lỗi.
- **Block “thiếu” chưa chắc đã mất.** Trước khi xóa dữ liệu, kiểm tra đủ datanode đã đăng ký lại chưa. Lần mất điện thứ hai, toàn bộ dữ liệu còn nguyên trên node 2.
- **Chia việc thành từng bước có đầu ra lưu lại.** `clean` (31 phút) đã xong trước lần mất điện thứ hai nên không phải chạy lại.
- **Đối chiếu số lượng ở mỗi khâu.** Công cụ gửi dữ liệu kết thúc bình thường không có nghĩa là đã gửi đủ; chỉ khi so số bản ghi gốc với bảng `clean` mới thấy thiếu.
- **Một bản sao (replication 1) đổi tốc độ ghi lấy độ tin cậy khi đọc.** Block chỉ nằm ở một máy thì máy đó chập chờn là cả job hỏng.
- **Trạng thái `RUNNING` không có nghĩa là đang chạy.** Phải theo dõi tiến độ thật (batch đã mở có xong không), không chỉ trạng thái pod và log lỗi.
- **Mạng phủ (overlay) có thể hỏng theo cỡ gói.** Ping mặc định và kiểm tra MTU tối đa đều qua, chỉ quét từng cỡ mới lộ ra.
- **Ghi file nhỏ qua đường trễ cao rất tốn.** Số file phải được tính theo (ngày × bucket × tác vụ) trước khi chọn cách phân vùng.

## Hệ quả với kế hoạch

- Không có lần chạy real-time liên tục 24 giờ cho ngày 17/12, nên không ghi là đã đạt.
- Trên biểu đồ theo ngày, 13/12 rất thấp và 16/12 thấp hơn các ngày bên cạnh. Từ 13/12 dữ liệu chỉ đến từ crawl real-time, nên nhiều khả năng đây là lỗ hổng thu thập khi cụm tắt (chưa kiểm chứng). Không diễn giải thành dư luận giảm quan tâm.
- Chuỗi batch đầy đủ PASS lần đầu lúc 14:48 ngày 17/12, dữ liệu đến hết ngày 16/12:

| Bước | Thời gian | Ghi chú |
|---|---|---|
| `clean` | 515 giây | 295.745 bản ghi thô → 45.718 bài và 195.748 bình luận (21 lỗi, 6.444 replay, 47.814 trùng) |
| `analytics` | 506 giây | |
| `publish` | khoảng 4 phút | 230 ngày; 34.693 dòng chủ đề theo ngày, 69.740 cạnh đồ thị thực thể |

- Số bài và bình luận trong `clean` bằng backfill (45.415 và 193.486) cộng phần thu real-time.
- Ba số thời gian trên đo khi datanode node 2 tạm tắt, nghĩa là HDFS đọc ghi hoàn toàn trên node 4. Lần `clean` trước đó, đọc ghi qua ZeroTier, mất 1.861 giây. Hai lần này khác cấu hình lưu trữ, không phải phép so trước/sau của tối ưu Spark.
- Điểm sentiment được dùng lại từ lần chấm trước, nên thời gian `clean` không gồm khoảng 105 phút chấm điểm.
- Lúc 20:28, sau khi thu bù Tuổi Trẻ 01–12/12 (1.750 bài, 4.444 bình luận), cả chuỗi được chạy lại và PASS: 302.103 bản ghi thô → **47.371 bài và 200.356 bình luận**; `clean` 685 giây, `analytics` 652 giây. Đây là số mới nhất, dùng số này trong báo cáo.
- Sau khi sửa lỗi tách từ, `analytics` và `publish` được chạy lại, xong lúc 15:56; 20 chủ đề LDA đã là từ tiếng Việt đầy đủ. Lần `analytics` này ghi kết quả 2 bản khi node 2 đã bật lại và mất 2.395 giây, so với 506 giây khi ghi 1 bản ngay trên node 4: chi phí ghi qua ZeroTier rất lớn khi có nhiều file nhỏ.

## Kết thúc lần chạy 24 giờ và đối chiếu ngày 18/12 (sáng 19/12)
- Cửa sổ sạch: từ 07:16 ngày 18/12 (sau khi áp mss-clamp và tạo lại hai job streaming) đến 07:20 ngày 19/12. Trong 24 giờ này `raw-ingest` và `speed-sentiment` đều RUNNING từ lần chạy 1, không khởi động lại, không có cảnh báo "has been quiet for" ở executor. Log có 4 dòng ERROR, đều nằm trong hai đợt node 2 mất kết nối (1 dòng lúc 15:56, 3 dòng lúc 19:50); batch chậm nhất mất khoảng 8 phút, cũng trong đợt 19:46–20:26. Lần kiểm cuối lúc 07:20: 4 node Ready, 3 broker 1/1, 0 partition thiếu bản sao, HDFS 0 block thiếu.
- Trong cửa sổ này node 2 vẫn rớt kết nối vài lần (xem mục "Node 2 mất kết nối"); dữ liệu không mất nhờ RF=3 của Kafka và bản sao HDFS trên node 4.
- Dữ liệu sáng 19/12 về lại từ khoảng 05:45 (RSS không có tin mới ban đêm), không cần can thiệp crawler.
- 07:21: chụp snapshot real-time ngày 18 (`docs/evidence/rt-2026-12-18.json`: 501 cửa sổ). Trước khi chạy batch đã kiểm tra: NameNode ghi cả 17.398 block đều có bản sao trên node 4. Danh sách này tính cả bản sao hỏng: khi tắt datanode node 2, HDFS lại báo thiếu đúng 3 block (checkpoint cũ trong `speed-sentiment-dedup-output`), vì bản trên node 4 của chúng đã hỏng từ lần mất điện. Batch không đọc các file này nên không bị ảnh hưởng.
- 07:22–07:59: chạy batch đến hết 18/12 với datanode node 2 tạm tắt: `clean` 548 giây, `analytics` khoảng 11 phút, `publish` khoảng 5 phút (232 ngày; 38.526 dòng chủ đề theo ngày, 72.235 cạnh đồ thị thực thể, 14.944 dòng xếp hạng thực thể, 20 chủ đề LDA). Datanode node 2 được bật lại lúc 07:59, 4 node vẫn Ready.
- Đối chiếu real-time với batch ngày 18/12 (`docs/evidence/reconcile-2026-12-18.json`): real-time 1.588 bản ghi, batch 1.594, chênh 6 bình luận Tuổi Trẻ (0,38%). Đó là bình luận đến muộn hơn hạn watermark 6 giờ của đường real-time (theo thiết kế; batch bù lại). Bình luận VnExpress khớp tuyệt đối (1.088 và 1.088, cùng phân bố sentiment).
- Nhãn sentiment của **bài viết** giữa hai đường khác nhau (Tuổi Trẻ: real-time 35/38/17 dương/trung tính/âm, batch 35/54/1; VnExpress: 15/23/10 và 13/32/3; điểm trung bình batch cao hơn). Nguyên nhân là khác biệt có chủ đích đã ghi ở `contracts/batch-serving.md` mục 2: speed layer chỉ chấm `summary` của bài (khoảng 150–170 ký tự, rỗng mới dùng `title`), còn batch chấm `title` + `summary` + `body`, cắt đoạn khoảng 180 từ, tối đa 3 đoạn, rồi lấy trung bình xác suất. Chưa chấm lại cùng một bài bằng hai cách để đo riêng từng yếu tố, nên chưa khẳng định lý do batch nghiêng về trung tính. Số bài thì khớp tuyệt đối (90 và 48). Với bình luận, hai đường cùng chấm `content` nên VnExpress khớp tuyệt đối, Tuổi Trẻ chỉ lệch do 6 bình luận bên dưới.
- 6 bình luận Tuổi Trẻ chênh nhau: không phải bình luận bị gỡ. Cả 6 vẫn nằm trong batch và trong tìm kiếm; chúng đăng lúc 00:30–01:26 giờ VN ngày 18/12 nhưng crawler chỉ thu lúc 08:10–08:13 (trễ 6,8–7,7 giờ, quá watermark 6 giờ của nhánh cửa sổ real-time). Trong 368 bình luận Tuổi Trẻ ngày 18, đúng 6 cái có độ trễ trên 6 giờ, bằng đúng số `missing_in_rt`. Nguyên nhân gốc là **khâu duyệt bình luận của Tuổi Trẻ**: theo trường `published_time` trong bản ghi gốc, cả 6 bình luận chỉ được duyệt lúc 08:03–08:05 sáng, và crawler thu chúng trong vòng 10 phút sau đó. Với mọi bình luận Tuổi Trẻ ngày 18/12 trong Kafka (369 bản ghi lúc đo), thời gian chờ duyệt có trung vị 18 phút và p95 108 phút; từ lúc duyệt tới lúc thu có trung vị 10 phút, lâu nhất 58 phút. Tỉ lệ trễ quá 6 giờ là 6/368 = 1,6%, gần với 2,2% dự tính khi chọn watermark.
- Ngày 18/12 gồm cả giai đoạn trước khi sửa lỗi ZeroTier (hai lần đứng 03:11–03:48 và khoảng 06:52–07:16) và 5 lần node 2 rớt, nên số liệu ngày 18 không phải của một ngày hoàn toàn sạch; bằng chứng 24 giờ sạch là log soak từ 07:16 ngày 18/12.
- Sau `publish`, bảng real-time ngày 18 bị xóa (cửa sổ 0), vì batch thay phần real-time trước ngày T bằng kết quả batch (theo thiết kế).

## M5.2: đo `analytics` khi tắt tối ưu (19/12)
- Cùng ngày dữ liệu (đến 2026-12-18), cùng điều kiện (datanode node 2 tạm tắt, streaming vẫn chạy): có tối ưu `perf-analytics-1219074230` mất 682 giây; tắt `spark.sql.sources.bucketing.enabled` và `spark.sql.autoBroadcastJoinThreshold=-1` (`perf-analytics-1219082416`) mất 662 giây. Số gốc ở `docs/evidence/batch-perf.jsonl`.
- Kết quả: hai cấu hình này **không tạo khác biệt đo được** trên bộ dữ liệu hiện tại (chênh 3%, mỗi cấu hình một lần chạy). Các lần `analytics` trước đó (506 và 652 giây) dùng bộ dữ liệu nhỏ hơn nên không dùng để ước lượng dao động. Báo cáo không nên nói bucketing và broadcast join làm batch nhanh hơn.
- Các khác biệt lớn đã đo được đều nằm ở lưu trữ và mạng: đọc ghi HDFS trên node 4 thay vì qua ZeroTier (`clean` 1.861 giây xuống 515–685 giây); dùng lại điểm sentiment đã lưu đệm (khoảng 105 phút chấm điểm lần đầu); `dfs.replication=2` làm `analytics` chậm hẳn (2.395 giây).
- Mỗi cấu hình chỉ chạy một lần nên chưa có thống kê chặt chẽ.
