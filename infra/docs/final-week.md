# Tuần cuối: các buổi chạy cụm (13–20/12/2026)

Dành cho Thái. Cụm chỉ bật buổi tối. Mọi lệnh gõ **trên node 4** ở thư mục gốc repo, với `export DISABLE_HTTP2=true` (đường tới node 1 đi qua relay ZeroTier). Việc không cần cụm (code, backfill, báo cáo) làm ban ngày.

## Mỗi lần bật cụm

1. Cả 4 máy vào Ubuntu, chờ khoảng 5 phút.
2. Kiểm tra:

   ```bash
   kubectl get nodes                                              # 4 Ready
   kubectl get pods -A | grep -vE 'Running|Completed'             # chỉ còn dòng tiêu đề
   kubectl -n processing get sparkapplication raw-ingest speed-sentiment
   ```

3. Job streaming không ở `RUNNING` (máy tắt giữa chừng làm operator hết lượt thử lại) thì nộp lại từ release; checkpoint trên HDFS giữ nguyên nên không mất, không trùng:

   ```bash
   kubectl -n processing delete sparkapplication raw-ingest speed-sentiment
   kubectl apply -f infra/local/task6-release.yaml
   ```

   Apply lại release sẽ tạm dừng các CronJob; bật lại theo mục "Bật lịch" của [processing-runbook.md](processing-runbook.md) (trừ `voz`).
4. Trước khi tắt máy: không có batch nào đang chạy (`kubectl -n processing get lease`), rồi tắt cả 4 máy.

## Đêm 13/12: image mới, xong Task 6, Task 7

Ban ngày: Thái commit và push code, chạy workflow **Application images** với `publish=true` (`gh workflow run "Application images" -f publish=true`), chép 3 digest vào `infra/local/application-images.yaml`.

1. Render release mới và đưa image Spark lên các node. Thử tải 5 MB trên từng máy như ngày 12/12; máy nào chậm thì tải sẵn về node 4 rồi chép qua ZeroTier (`~/vietpulse-images/`).

   ```bash
   ~/.venvs/vietpulse/bin/python infra/scripts/render_processing.py \
     --images-file infra/local/application-images.yaml > infra/local/task6-release.yaml
   kubectl apply -f infra/local/task6-release.yaml
   ```

2. Mapping `vp-docs` có thêm `topics`, `entities`: batch-publish tự thêm, không cần làm tay.
3. Nạp mẫu backfill (vài ngày VnExpress đã thu): `PYTHON=~/.venvs/vietpulse/bin/python bash infra/scripts/push-backfill.sh ~/backfill`. Chờ 10 phút.
4. Kiểm tra batch (giới hạn 15 phút nên chỉ dùng mẫu nhỏ): `bash infra/scripts/verify-processing.sh --check-pipelines`.
5. Bật lịch crawler `news-articles`, `news-comments` và `vietpulse-batch`.
6. Task 7: Prometheus, Grafana, API, dashboard theo [app-runbook.md](app-runbook.md) mục 1–2 (đổi `sudo k3s kubectl` thành `kubectl`, bỏ `--kubeconfig`). Chụp Grafana và dashboard.

## Đêm 14/12: Task 8

Theo app-runbook mục 3–4:

1. Phát lại tình huống biên, lưu JSON kết quả `verify` vào `docs/evidence/replay-k3s.json`.
2. Kiểm thử chịu lỗi: gửi `replay send`, xóa executor, driver speed-sentiment, rồi một broker Kafka; `verify` vẫn phải `"ok": true`. Ghi lại lệnh và thời gian hồi phục vào `docs/evidence/fault-k3s.md`.
3. Đo độ trễ 20 mẫu, lưu `docs/evidence/latency-k3s.json`.

## Đêm 15/12: dữ liệu đầy đủ, batch thật, M5.2

1. Nạp toàn bộ backfill của Thái và Đạt bằng `push-backfill.sh`, chờ 10 phút.
2. Chạy batch tay (không giới hạn 15 phút):

   ```bash
   kubectl -n processing create job batch-full-1215 --from=cronjob/vietpulse-batch
   kubectl -n processing logs -f job/batch-full-1215
   ```

   Lần đầu chấm PhoBERT toàn bộ nên lâu nhất; các lần sau chỉ chấm phần mới.
3. M5.2, đo cùng một ngày cuối (ví dụ `2026-12-14`):

   ```bash
   bash infra/scripts/run-batch-stage.sh analytics 2026-12-14
   bash infra/scripts/run-batch-stage.sh analytics 2026-12-14 \
     spark.sql.sources.bucketing.enabled=false spark.sql.autoBroadcastJoinThreshold=-1
   bash infra/scripts/run-batch-stage.sh clean 2026-12-14     # lần chạy lại: điểm đã lưu đệm
   ```

   Kết quả cộng dồn vào `docs/evidence/batch-perf.jsonl`. Chụp thêm tab SQL của Spark UI nếu kịp.
4. Kiểm tra dashboard đã có số ở trang chủ đề và trang khoảng cách, rồi chụp lại toàn bộ:

   ```bash
   ~/.venvs/vietpulse/bin/python infra/scripts/capture_screens.py docs/evidence
   ```

## 16/12 00:00 → 17/12 01:30: chạy real-time 24 giờ

Ngày dữ liệu theo giờ Việt Nam, nên chạy trọn ngày 16/12 rồi để batch 01:00 sáng 17/12 xử lý đúng ngày đó.

1. Bật cụm trước 23:00 ngày 15/12, kiểm tra như trên; crawler và lịch batch đang bật.
2. Trong ngày chỉ theo dõi, không deploy gì mới. Chụp Grafana vài lần (sáng, trưa, tối), mỗi lần một thư mục riêng cho khỏi ghi đè, ví dụ `~/.venvs/vietpulse/bin/python infra/scripts/capture_screens.py docs/evidence/24h-sang grafana --grafana-range now-6h` (rồi `24h-trua`, `24h-toi`).
3. **Trước 01:00 ngày 17/12**, chụp số real-time của ngày 16/12:

   ```bash
   kubectl -n serving exec deployment/vietpulse-api -- python3 -m api.reconcile snapshot --date 2026-12-16 \
     > docs/evidence/rt-2026-12-16.json
   ```

4. Sau khi batch 01:00 xong (`kubectl -n processing get jobs`), đối chiếu:

   ```bash
   kubectl -n serving exec -i deployment/vietpulse-api -- python3 -m api.reconcile compare --date 2026-12-16 \
     < docs/evidence/rt-2026-12-16.json > docs/evidence/reconcile-2026-12-16.json
   ```

5. Gửi Thắng gói bằng chứng theo [report-inputs.md](../../docs/report-inputs.md).

## 19/12: tập demo

Cả 4 máy bật trước khoảng 1 giờ. Tập 2 lần theo mục 7 của bảng kế hoạch, quay màn hình lần tốt nhất làm video dự phòng.
