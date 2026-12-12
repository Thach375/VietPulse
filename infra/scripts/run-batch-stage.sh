#!/usr/bin/env bash
# Chạy riêng một stage batch (clean hoặc analytics) để đo thời gian, có thể đổi cấu hình Spark (M5.2).
# Chạy trên node 4. Giữ khóa vietpulse-heavy-batch như processing_control nên không chạy chồng lịch 01:00.
#
#   bash infra/scripts/run-batch-stage.sh analytics 2026-12-15                       # có tối ưu
#   bash infra/scripts/run-batch-stage.sh analytics 2026-12-15 \
#       spark.sql.sources.bucketing.enabled=false spark.sql.autoBroadcastJoinThreshold=-1   # tắt tối ưu
#
# Kết quả ghi đè /clean hoặc /curated bằng đúng dữ liệu đó, nên không làm sai view đã publish.
set -euo pipefail
stage=${1:?usage: run-batch-stage.sh clean|analytics THROUGH_DATE [spark.conf=value ...]}
through=${2:?usage: run-batch-stage.sh clean|analytics THROUGH_DATE [spark.conf=value ...]}
shift 2
[[ $stage == clean || $stage == analytics ]] || { echo 'Chỉ đo clean hoặc analytics; publish ghi vào serving' >&2; exit 1; }
[[ $through =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]] || { echo 'THROUGH_DATE dạng YYYY-MM-DD' >&2; exit 1; }
export DISABLE_HTTP2=${DISABLE_HTTP2:-true}
k() { kubectl -n processing "$@"; }

run_id="perf-$stage-$(date +%m%d%H%M%S)"
holder="run-batch-stage-$run_id"
k create -f - >/dev/null <<YAML
apiVersion: coordination.k8s.io/v1
kind: Lease
metadata: {name: vietpulse-heavy-batch}
spec: {holderIdentity: $holder}
YAML
release() {
    [[ $(k get lease vietpulse-heavy-batch -o jsonpath='{.spec.holderIdentity}' 2>/dev/null) == "$holder" ]] &&
        k delete lease vietpulse-heavy-batch >/dev/null
}
trap release EXIT

k get sparkapplication "batch-$stage" -o json | python3 -c '
import copy, json, sys
template = json.load(sys.stdin)
name, through, *confs = sys.argv[1:]
spec = copy.deepcopy(template["spec"])
spec.update(suspend=False, restartPolicy={"type": "Never"}, timeToLiveSeconds=86400)
spec["arguments"] = spec.get("arguments", []) + ["--run-id", name, "--through-date", through]
spec.setdefault("sparkConf", {}).update(dict(conf.split("=", 1) for conf in confs))
print(json.dumps({"apiVersion": template["apiVersion"], "kind": "SparkApplication",
                  "metadata": {"name": name, "labels": {"vietpulse.io/heavy": "true", "vietpulse.io/run": name}},
                  "spec": spec}))
' "$run_id" "$through" "$@" | k create -f - >/dev/null
printf 'Đã gửi %s (cấu hình thêm: %s)\n' "$run_id" "${*:-không}"

deadline=$((SECONDS + 10800))
while ((SECONDS < deadline)); do
    state=$(k get sparkapplication "$run_id" -o jsonpath='{.status.applicationState.state}')
    case $state in
        COMPLETED|FAILED|SUBMISSION_FAILED|FAILED_SUBMISSION) break ;;
    esac
    sleep 15
done
started=$(k get sparkapplication "$run_id" -o jsonpath='{.status.lastSubmissionAttemptTime}')
finished=$(k get sparkapplication "$run_id" -o jsonpath='{.status.terminationTime}')
seconds=$(( $(date -d "$finished" +%s) - $(date -d "$started" +%s) ))
printf '%s: %s trong %s giây (%s → %s)\n' "$run_id" "${state:-UNKNOWN}" "$seconds" "$started" "$finished"
printf '{"run":"%s","stage":"%s","through":"%s","conf":"%s","state":"%s","seconds":%s}\n' \
    "$run_id" "$stage" "$through" "$*" "$state" "$seconds" >> docs/evidence/batch-perf.jsonl
[[ $state == COMPLETED ]]
