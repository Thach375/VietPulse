# API, dashboard, giám sát và kiểm thử trên cụm

Làm sau khi Kafka, HDFS, MongoDB, Elasticsearch và hai job streaming đã chạy ([processing-runbook.md](processing-runbook.md)). Mọi lệnh chạy ở thư mục gốc của repo trên node 1.

## 1. API và dashboard

API và dashboard dùng chung image `app`. Chúng nằm trong bản release của Task 6, nên `kubectl apply -f infra/local/task6-release.yaml` đã triển khai luôn. Kiểm tra:

```bash
sudo k3s kubectl -n serving rollout status deployment/vietpulse-api
sudo k3s kubectl -n serving rollout status deployment/vietpulse-dashboard
curl -s http://127.0.0.1/api/health
```

| Địa chỉ | Nội dung |
| --- | --- |
| `http://<IP node bất kỳ>/` | dashboard Streamlit |
| `http://<IP node bất kỳ>/api/docs` | danh sách endpoint của API |
| `http://<IP node bất kỳ>:30300` | Grafana, sau khi làm mục 2 |

Nếu bật UFW thì mở TCP 80 và 30300 cho mạng LAN. API chưa có số batch thì dashboard vẫn chạy, chỉ hiện phần real-time.

## 2. Prometheus và Grafana

Tạo mật khẩu Grafana một lần rồi cài chart:

```bash
sudo k3s kubectl create namespace monitoring --dry-run=client -o yaml | sudo k3s kubectl apply -f -
sudo k3s kubectl -n monitoring create secret generic grafana-admin \
  --from-literal=username=admin --from-literal=password="$(openssl rand -base64 18)"

source infra/scripts/lib/common.sh
repo_root=$PWD
sudo helm upgrade --install monitoring "$(version_pin monitoring prometheus_chart)" \
  --repo "$(version_pin monitoring prometheus_repository)" \
  --version "$(version_pin monitoring prometheus_chart_version)" \
  --kubeconfig /etc/rancher/k3s/k3s.yaml --namespace monitoring \
  -f k8s/base/monitoring/values.yaml --wait --timeout 10m
sudo k3s kubectl apply -k k8s/base/monitoring
```

Xem mật khẩu: `sudo k3s kubectl -n monitoring get secret grafana-admin -o jsonpath='{.data.password}' | base64 -d`. Dashboard tên **VietPulse: Kafka và Spark**. Kiểm tra Prometheus đã lấy được số:

```bash
sudo k3s kubectl -n monitoring get --raw \
  '/api/v1/namespaces/monitoring/services/monitoring-kube-prometheus-prometheus:9090/proxy/api/v1/query?query=kafka_brokers'
```

Kết quả phải có giá trị `3`. Bốn ô Spark chỉ có số khi job streaming đang chạy.

## 3. Phát lại tình huống biên

Năm tình huống: tin tăng vọt, trùng, đến muộn, sai định dạng, văn bản khó. `record_id` đều bắt đầu bằng `replay:`.

```bash
crawler_image=$(sudo k3s kubectl -n processing get configmap vietpulse-image-pins -o jsonpath='{.data.crawler}')
sudo k3s kubectl -n ingestion run replay --rm -i --restart=Never --image="$crawler_image" \
  --command -- python3 -m crawlers.replay send --bootstrap vietpulse-kafka-bootstrap.messaging.svc:9092
```

Lệnh in ra `run`. Chờ khoảng 2 phút rồi đối chiếu; `"ok": true` nghĩa là không mất, không trùng và bản ghi sai đã vào DLQ:

```bash
sudo k3s kubectl -n serving exec deployment/vietpulse-api -- python3 -m crawlers.replay verify \
  --run MÃ_RUN --es-url https://vietpulse-es-es-http.serving.svc:9200
```

Kiểm thử chịu lỗi: gửi `replay send`, xóa ngay một pod, chờ pod lên lại rồi chạy `verify`.

```bash
sudo k3s kubectl -n processing delete pod -l vietpulse.io/application=speed-sentiment,vietpulse.io/spark-role=executor
sudo k3s kubectl -n processing delete pod -l vietpulse.io/application=speed-sentiment,vietpulse.io/spark-role=driver
sudo k3s kubectl -n messaging get pods   # rồi xóa một broker Kafka
```

Chỉ xóa broker khi cả 4 node `Ready` và cả 3 pod broker `1/1`. Mỗi broker cũng là một controller KRaft. Nếu một node đã mất mạng mà vẫn xóa thêm một broker thì quorum chỉ còn 1/3 và Kafka dừng hẳn. Broker vừa bị xóa có thể kẹt ở CrashLoopBackOff với lỗi `Cannot transition to Follower ... matches the local node.id` (ngày 12/12/2026). Khi node kia có mạng trở lại và quorum đã bầu được leader, xóa pod broker đang crash thêm một lần.

## 4. Đo độ trễ từ Kafka tới dashboard

```bash
sudo k3s kubectl -n ingestion run latency --rm -i --restart=Never --image="$crawler_image" \
  --command -- python3 -m crawlers.measure_latency --samples 20 \
  --bootstrap vietpulse-kafka-bootstrap.messaging.svc:9092 \
  --api-url http://vietpulse-api.serving.svc.cluster.local
```

Lưu phần JSON cuối vào `docs/evidence/latency-k3s.json`.

## 5. Đổi mô hình cảm xúc

Mô hình nằm sẵn trong image Spark. Đổi `SENTIMENT_MODEL` và `SENTIMENT_REVISION` trong `docker/spark-k3s/Dockerfile`, build và publish lại image rồi áp bản release mới. Speed layer chỉ chấm tóm tắt bài báo và không ghi đè điểm `phobert-v1` của batch.

## Khi có lỗi

| Hiện tượng | Xem ở đâu |
| --- | --- |
| API không Ready | `curl http://127.0.0.1/api/health`, rồi log của `deployment/vietpulse-api` |
| Dashboard báo không gọi được API | `sudo k3s kubectl -n serving get endpoints vietpulse-api` |
| Grafana không có số Kafka | log của `deployment/kafka-exporter` trong namespace monitoring |
| Executor speed-sentiment bị OOMKilled | tăng `memoryOverhead` trong `k8s/base/processing/applications.yaml` |
