#!/usr/bin/env bash
# Nạp các file do crawlers/backfill.py thu được vào topic raw.backfill.
# Chạy trên máy operator (node 4) có kubectl; dữ liệu đi qua kubectl exec vào pod broker nên không cần
# mở listener Kafka ra ngoài cụm. raw.backfill chỉ giữ 2 ngày, nên chỉ nạp khi raw-ingest đang RUNNING.
#
#   PYTHON=~/.venvs/vietpulse/bin/python bash infra/scripts/push-backfill.sh ~/backfill
set -euo pipefail
out=${1:?usage: push-backfill.sh BACKFILL_DIR}
out=$(cd "$out" && pwd)
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
python=${PYTHON:-python3}
# Đường tới API server đi qua relay ZeroTier; HTTP/2 dài hơi hay bị cắt (xem infra/docs/session-1.md).
export DISABLE_HTTP2=${DISABLE_HTTP2:-true}

state=$(kubectl -n processing get sparkapplication raw-ingest -o jsonpath='{.status.applicationState.state}')
if [[ $state != RUNNING ]]; then
    printf 'raw-ingest đang ở trạng thái "%s"; chỉ nạp khi RUNNING để dữ liệu kịp xuống HDFS trong 2 ngày.\n' "$state" >&2
    exit 1
fi
broker=$(kubectl -n messaging get pods -l strimzi.io/cluster=vietpulse,strimzi.io/broker-role=true \
    --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
[[ -n $broker ]] || { echo 'Không tìm thấy pod broker Kafka đang chạy' >&2; exit 1; }

kafka() { kubectl -n messaging exec -i "$broker" -c kafka -- "/opt/kafka/bin/$1" "${@:2}"; }
end_offsets() {
    kafka kafka-get-offsets.sh --bootstrap-server vietpulse-kafka-bootstrap:9092 --topic raw.backfill |
        awk -F: '{sum += $3} END {print sum + 0}'
}

before=$(end_offsets)
"$python" -m crawlers.backfill export --out "$out" |
    kafka kafka-console-producer.sh --bootstrap-server vietpulse-kafka-bootstrap:9092 --topic raw.backfill \
        --property parse.key=true --property "key.separator=$(printf '\t')" \
        --producer-property acks=all --producer-property enable.idempotence=true
after=$(end_offsets)
printf 'PASS: raw.backfill nhận thêm %s bản ghi (offset cuối %s → %s).\n' "$((after - before))" "$before" "$after"
printf 'raw-ingest ghi xuống HDFS sau tối đa 10 phút; sau đó chạy batch như processing-runbook.\n'
