#!/usr/bin/env bash
# Single-command verification for Partie 1 (Tests T01 through T06)
# Runs real checks against Docker Compose services and saves evidence in reports/evidence/.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
EVIDENCE_DIR="${ROOT_DIR}/reports/evidence"
mkdir -p "${EVIDENCE_DIR}"

if [[ -f "${ROOT_DIR}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${ROOT_DIR}/.env"
  set +a
fi

SPARK_MASTER_UI_PORT="${SPARK_MASTER_UI_PORT:-8080}"
KAFKA_TOPIC="${KAFKA_TOPIC:-urgences}"
MINIO_BUCKET="${MINIO_BUCKET:-lake}"

echo "=== [T01] Validating docker-compose.yml ==="
docker compose -f "${ROOT_DIR}/docker-compose.yml" config --quiet
echo "T01 OK"

echo "=== [T02] Checking running containers ==="
docker compose -f "${ROOT_DIR}/docker-compose.yml" ps -a | tee "${EVIDENCE_DIR}/partie1_docker_ps.txt"

echo "=== [T03] Checking Spark Master UI active workers (expected: 2) ==="
ALIVE_WORKERS=0
for _attempt in $(seq 1 15); do
  if curl -sf "http://127.0.0.1:${SPARK_MASTER_UI_PORT}/json/" > "${EVIDENCE_DIR}/partie1_spark_master.json"; then
    ALIVE_WORKERS="$(python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(sum(1 for w in d.get("workers",[]) if w.get("state")=="ALIVE"))' "${EVIDENCE_DIR}/partie1_spark_master.json")"
    if [[ "${ALIVE_WORKERS}" == "2" ]]; then
      break
    fi
  fi
  sleep 2
done
python3 - "${EVIDENCE_DIR}/partie1_spark_master.json" <<'PY'
import json, sys
data = json.load(open(sys.argv[1], encoding="utf-8"))
workers = [w for w in data.get("workers", []) if w.get("state") == "ALIVE"]
print(f"Master URL      : {data.get('url')}")
print(f"Alive workers   : {len(workers)}")
for w in workers:
    print(f"  - {w.get('id')} | {w.get('host')}:{w.get('port')} | cores={w.get('cores')} | mem={w.get('memory')}MB | state={w.get('state')}")
if len(workers) != 2:
    sys.exit(f"ERROR: Expected 2 ALIVE workers, found {len(workers)}")
PY
echo "T03 OK"

echo "=== [T04] Checking MinIO bucket '${MINIO_BUCKET}' ==="
for _attempt in $(seq 1 15); do
  if docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T jupyter mc ls local/ > "${EVIDENCE_DIR}/partie1_minio_buckets.txt" 2>/dev/null \
     && grep -q "${MINIO_BUCKET}/" "${EVIDENCE_DIR}/partie1_minio_buckets.txt"; then
    break
  fi
  sleep 2
done
cat "${EVIDENCE_DIR}/partie1_minio_buckets.txt"
grep -q "${MINIO_BUCKET}/" "${EVIDENCE_DIR}/partie1_minio_buckets.txt"
echo "T04 OK"

echo "=== [T05] Checking Kafka topic '${KAFKA_TOPIC}' (expected: 3 partitions) ==="
for _attempt in $(seq 1 15); do
  if docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T kafka \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic "${KAFKA_TOPIC}" \
    > "${EVIDENCE_DIR}/partie1_kafka_topic.txt" 2>/dev/null \
     && grep -q "PartitionCount: 3" "${EVIDENCE_DIR}/partie1_kafka_topic.txt"; then
    break
  fi
  sleep 2
done
cat "${EVIDENCE_DIR}/partie1_kafka_topic.txt"
grep -q "PartitionCount: 3" "${EVIDENCE_DIR}/partie1_kafka_topic.txt"
echo "T05 OK"

echo "=== [T06] Running SparkSession cluster check inside Jupyter container ==="
docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T jupyter \
  python3 /workspace/scripts/00_check_environment.py \
  --save-json /workspace/reports/evidence/partie1_env_check.json \
  | tee "${EVIDENCE_DIR}/partie1_env_check.txt"
echo "T06 OK"

echo ""
echo "ALL PARTIE 1 ACCEPTANCE CHECKS (T01-T06) PASSED."
