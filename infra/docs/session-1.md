# Buổi cụm 1: dựng hạ tầng qua ZeroTier

Mỗi máy ở một nhà, nối với nhau bằng ZeroTier. Thái gõ mọi lệnh **trên node 4**, trừ lệnh chuẩn bị ở bước 2. Một lệnh báo lỗi thì dừng, xem mục [Khi có lỗi](#khi-có-lỗi), rồi chạy lại đúng lệnh đó.

| Node | Máy | Việc trong cụm |
| --- | --- | --- |
| 1 | Thạch | quản lý cụm, API, dashboard, Grafana |
| 2 | Quang | Kafka, HDFS, batch |
| 3 | Đạt | Kafka, crawler, streaming |
| 4 | Thái | Kafka, HDFS, MongoDB, Elasticsearch |

## A. Trước buổi, khoảng 30 phút

**1. Tạo mạng.** Vào <https://my.zerotier.com>, tạo một network và chép mã 16 ký tự. Phần địa chỉ IPv4 tự cấp chọn dải nào cũng được, trừ dải bắt đầu bằng `10.42` hoặc `10.43` vì k3s dùng hai dải này.

**2. Chuẩn bị các máy.** Trên node 4:

```bash
sudo apt install -y git
git clone https://github.com/Thach375/VietPulse.git ~/VietPulse
cd ~/VietPulse
sudo bash infra/scripts/prepare-node.sh 4 MÃ_MẠNG
```

Cuối màn hình có sẵn ba lệnh cho node 1, 2, 3. Gửi mỗi người một lệnh, họ chạy xong thì gửi lại phần `XONG`.

Lệnh này đổi tên máy, tắt swap, tắt tường lửa, tắt chế độ ngủ, vào mạng ZeroTier, và **cho node 4 quyền quản trị máy từ xa**. Xong đồ án thì gỡ bằng `sudo bash infra/scripts/prepare-node.sh undo`.

**3. Duyệt máy.** Trên trang ZeroTier, đánh dấu duyệt 4 máy theo ZeroTier ID. Mỗi máy sẽ có một địa chỉ IP, ghi lại theo số node.

## B. Trong buổi

### Bước 1. Khai báo 4 máy (10 phút)

Chạy `tmux new -A -s vp` trước, để lỡ đóng cửa sổ thì lệnh vẫn chạy; chạy lại lệnh này để vào lại. Sau đó:

```bash
cd ~/VietPulse && git pull
nano infra/.env
```

Dán nội dung sau rồi điền. `STORAGE_PATH` là phân vùng còn trống nhiều nhất trong danh sách người đó gửi, thường là `/`.

```text
NODE1_IP=
NODE1_USER=
NODE1_STORAGE_PATH=/
NODE2_IP=
NODE2_USER=
NODE2_STORAGE_PATH=/
NODE3_IP=
NODE3_USER=
NODE3_STORAGE_PATH=/
NODE4_IP=
NODE4_USER=
NODE4_STORAGE_PATH=/
FIREWALL_POLICY=ufw-disabled
SSH_PORT=22
SSH_IDENTITY_FILE=/home/TÊN_CỦA_BẠN/.ssh/vietpulse
```

Nối thử tới 4 máy. Kết quả phải là `vp-node-1` đến `vp-node-4`:

```bash
chmod 600 infra/.env
get() { grep -oP "^NODE$1_$2=\K.*" infra/.env; }
for n in 1 2 3 4; do
  ssh -n -i ~/.ssh/vietpulse -o StrictHostKeyChecking=accept-new "$(get $n USER)@$(get $n IP)" hostname
done
bash infra/scripts/00-preflight.sh --env-file infra/.env --read-only
```

✅ Dòng gần cuối: `PASS: all four inventories collected`.

### Bước 2. k3s (30 phút)

```bash
bash infra/scripts/01-install-k3s-server.sh --node 1
export K3S_TOKEN=$(ssh -n -i ~/.ssh/vietpulse "$(get 1 USER)@$(get 1 IP)" sudo cat /var/lib/rancher/k3s/server/node-token)
for n in 2 3 4; do bash infra/scripts/02-join-k3s-agent.sh --node $n || break; done
unset K3S_TOKEN
bash infra/scripts/03-label-nodes.sh
bash infra/scripts/04-create-namespaces.sh
bash infra/scripts/verify-cluster.sh --check-network --check-storage
```

✅ Dòng cuối: `PASS: requested cluster foundation checks passed.`

### Bước 3. kubectl và Helm trên node 4 (5 phút)

```bash
cd /tmp
curl -fsSLO https://dl.k8s.io/release/v1.35.9/bin/linux/amd64/kubectl
echo "$(curl -fsSL https://dl.k8s.io/release/v1.35.9/bin/linux/amd64/kubectl.sha256)  kubectl" | sha256sum -c && sudo install -m 755 kubectl /usr/local/bin/kubectl
curl -fsSLO https://get.helm.sh/helm-v3.20.2-linux-amd64.tar.gz
curl -fsSL https://get.helm.sh/helm-v3.20.2-linux-amd64.tar.gz.sha256sum | sha256sum -c && tar -xzf helm-v3.20.2-linux-amd64.tar.gz && sudo install -m 755 linux-amd64/helm /usr/local/bin/helm
cd ~/VietPulse
mkdir -p ~/.kube
ssh -n -i ~/.ssh/vietpulse "$(get 1 USER)@$(get 1 IP)" sudo cat /etc/rancher/k3s/k3s.yaml | sed "s/127.0.0.1/$(get 1 IP)/" > ~/.kube/config
chmod 600 ~/.kube/config
kubectl get nodes
```

✅ Đủ 4 node, đều `Ready`. Từ đây, hướng dẫn khác ghi `sudo k3s kubectl` thì gõ `kubectl`; ghi `sudo helm … --kubeconfig …` thì gõ `helm` và bỏ phần `--kubeconfig`.

### Bước 4. Kafka (20 phút)

```bash
helm upgrade --install strimzi strimzi-kafka-operator --repo https://strimzi.io/charts/ --version 1.2.0 \
  --namespace messaging -f k8s/base/messaging/operator-values.yaml --wait --timeout 10m
kubectl apply -k k8s/base/messaging
bash infra/scripts/verify-kafka.sh
```

✅ Dòng cuối: `PASS: Kafka verification completed`. **Tới đây là đạt mức tối thiểu của buổi 1.**

### Bước 5. HDFS và Hive (30 phút)

```bash
kubectl -n storage create secret generic hive-metastore-db --from-literal=username=hive \
  --from-literal=database=metastore --from-literal=password="$(openssl rand -hex 16)"
kubectl apply -k k8s/base/storage
bash infra/scripts/verify-storage.sh
```

✅ Dòng cuối: `PASS: HDFS storage and Hive catalog verification completed.` Lệnh `create secret` chỉ chạy một lần.

### Bước 6. MongoDB và Elasticsearch (30 phút)

```bash
kubectl -n serving create secret generic vietpulse-mongodb-password --from-literal=password="$(openssl rand -hex 16)"
kubectl -n serving create secret generic vietpulse-kibana-keys \
  --from-literal=xpack.security.encryptionKey="$(openssl rand -hex 32)" \
  --from-literal=xpack.encryptedSavedObjects.encryptionKey="$(openssl rand -hex 32)" \
  --from-literal=xpack.reporting.encryptionKey="$(openssl rand -hex 32)"
helm upgrade --install mongodb-kubernetes mongodb-kubernetes --repo https://mongodb.github.io/helm-charts --version 1.14.0 \
  --namespace serving -f k8s/base/serving/operators/mongodb-values.yaml --wait --timeout 10m
helm upgrade --install eck-operator eck-operator --repo https://helm.elastic.co --version 3.5.0 \
  --namespace serving -f k8s/base/serving/operators/eck-values.yaml --wait --timeout 10m
kubectl apply -k k8s/base/serving
bash infra/scripts/verify-serving.sh
```

✅ Dòng cuối: `PASS: persistent serving database verification completed.`

## C. Sau buổi

Các máy tắt được như bình thường, dữ liệu vẫn còn. Lần sau chỉ cần cả 4 máy bật Ubuntu, có mạng, là cụm tự chạy lại. Thái làm tiếp các bước còn dở từ node 4, không cần chủ máy ngồi cùng.

## Khi có lỗi

| Lỗi | Cách xử lý |
| --- | --- |
| `Cannot reach peer`, SSH không vào được | trên máy đó chạy `sudo zerotier-cli listnetworks`, phải hiện `OK`; hiện `ACCESS_DENIED` là chưa duyệt trên trang ZeroTier |
| `Permission denied (publickey)` | máy đó chạy lại lệnh chuẩn bị |
| Mạng rất chậm | `sudo zerotier-cli peers` trên node 4; máy nào hiện `RELAY` thì đổi sang mạng khác, ví dụ phát 4G |
| `Cross-node HTTP check failed` hoặc lỗi DNS | trên cả 4 máy: `sudo apt install -y ethtool && sudo ethtool -K flannel.1 tx-checksum-ip-generic off` |
| `timed out waiting` | thường do đang tải image; xem `kubectl get pods -A`, đợi hết `ContainerCreating` rồi chạy lại |
| `Unmanaged or partial K3s installation exists` | máy đó từng cài k3s; **dừng lại hỏi**, vì gỡ k3s sẽ mất dữ liệu của bản cũ |
| `get: command not found` | cửa sổ mới chưa có lệnh tắt; chạy lại `cd ~/VietPulse` và dòng `get() {…}` ở bước 1 |
| `Unexpected hostname` | điền nhầm IP giữa các node trong `infra/.env` |
| Pod `Pending` hoặc `Evicted` | `kubectl describe pod TÊN -n NAMESPACE`; hay gặp nhất là hết RAM hoặc hết ổ đĩa |
| Node vừa join đã `NotReady`, log `k3s-agent` báo `dial tcp …:6443: connect: connection timed out`, `sudo zerotier-cli peers` hiện đường đi `10.42.x.x/9993` | ZeroTier đang đi qua giao diện mạng của k3s. Máy đó chạy lại lệnh chuẩn bị bản mới (tự thêm `interfacePrefixBlacklist` vào `/var/lib/zerotier-one/local.conf`), cần làm trên mọi máy đã cài k3s |
| Kéo image báo `TLS handshake timeout` trong khi `curl` tới cùng địa chỉ vẫn chạy | Lỗi MTU, hay gặp ở máy ảo VirtualBox. Thử `ping -c2 -M do -s 1472 1.1.1.1`: nếu rơi gói thì `sudo nmcli connection modify "TÊN_KẾT_NỐI" 802-3-ethernet.mtu 1450`, `sudo ip link set CARD_MẠNG mtu 1450` và `echo net.ipv4.tcp_mtu_probing=1 \| sudo tee /etc/sysctl.d/90-vietpulse-mtu.conf && sudo sysctl --system` |
| Join đứng lâu ở `Downloading binary` | Mạng máy đó tải GitHub quá chậm. Dừng lệnh, **dừng lại hỏi**: cách đã dùng là chép `/usr/local/bin/k3s` từ node 1 sang (so `sha256sum`) rồi cài bằng `INSTALL_K3S_SKIP_DOWNLOAD=true`; join dở để lại `/etc/rancher/k3s` thì phải xem kỹ trước khi xóa |
| `helm` hoặc `kubectl` trên node 4 báo `http2: client connection lost` | Đường từ node 4 tới node 1 đi qua relay ZeroTier, kết nối HTTP/2 dài hơi bị cắt. Chạy lại với `DISABLE_HTTP2=true` đặt trước lệnh, ví dụ `DISABLE_HTTP2=true helm upgrade ...` |
| Image trên GHCR kéo quá chậm (vài chục KB/s) | Thử tải 5 MB trên từng máy trước. Máy nào chậm thì tải sẵn về node 4 bằng `~/vietpulse-images/ghcr_fetch.py` rồi chép qua ZeroTier (`ctr images export \| ssh ... ctr images import`) |

Gửi lỗi đi hỏi thì chép cả lệnh và 20 dòng cuối. Không gửi nội dung `K3S_TOKEN`, `~/.kube/config` hay `~/.ssh/vietpulse`.
