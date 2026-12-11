#!/usr/bin/env bash
# Partie 5: stop the Silver query for 2 minutes while Kafka keeps receiving events, then
# restart it on the same checkpoint. No other Silver query may be running.
#   ./scripts/08_restart_experiment.sh <first unused visit number> [events at 20/s]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

VISIT_START=${1:?first unused visit number, e.g. 100001}
EVENTS=${2:-6000}
OUT=reports/evidence/partie5_reprise.txt
CKPT=local/lake/checkpoints/part5/silver
LOGS=logs/reprise; mkdir -p "$LOGS"
J="docker compose exec -T jupyter"
K="docker compose exec -T kafka /opt/kafka/bin"

say() { echo "[$(date -u +%H:%M:%SZ)] $*" | tee -a "$OUT"; }
silver_pid() { $J sh -c 'for p in /proc/[0-9]*; do tr "\0" " " <$p/cmdline 2>/dev/null | grep -q "^python3 /workspace/scripts/06_part5_silver.py" && basename $p; done; true'; }
last() { $J mc ls "$CKPT/$1/" | awk '{print $NF}' | sort -n | tail -1; }
snapshot() {
  say "--- $1"
  echo "Kafka, derniers offsets :" | tee -a "$OUT"
  $K/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic urgences | tee -a "$OUT"
  local o c; o=$(last offsets); c=$(last commits)
  echo "Checkpoint Spark : dernier offsets/$o = $($J mc cat "$CKPT/offsets/$o" | tail -1) ; dernier commits/$c" | tee -a "$OUT"
}
start_silver() {
  ./scripts/06_run_part5_silver.sh >"$LOGS/$1.log" 2>&1 &
  until grep -q SILVER_STARTED "$LOGS/$1.log"; do sleep 2; done
  say "Silver démarré ($1)"
}
stop_silver() {
  local p; p=$(silver_pid); [ -n "$p" ] || { say "Silver introuvable"; exit 1; }
  $J kill -INT $p
  while [ -n "$(silver_pid)" ]; do sleep 2; done
  say "Silver arrêté"
}
groups() {
  say "kafka-consumer-groups.sh --describe --all-groups ($1)"
  $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list 2>&1 | sed 's/^/  groupe : /' | tee -a "$OUT"
  $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups 2>&1 | tee -a "$OUT"
}

[ -z "$(silver_pid)" ] || { echo "A Silver query is already running" >&2; exit 1; }
: >"$OUT"
echo "Partie 5 — Reprise après arrêt du job Silver" >>"$OUT"
snapshot "Avant l'essai"
start_silver avant_arret
$J python3 /workspace/producer.py --mode kafka --rate 20 --seed 2026 \
  --visit-start "$VISIT_START" --max-events "$EVENTS" >"$LOGS/producer.log" 2>&1 &
PRODUCER=$!
say "Producteur démarré : $EVENTS événements à 20/s, visites à partir de $VISIT_START"
sleep 90
groups "Silver actif"
stop_silver
snapshot "Juste après l'arrêt"
sleep 120
snapshot "Après 2 minutes d'arrêt, producteur toujours actif"
groups "Silver arrêté"
start_silver apres_reprise
wait $PRODUCER || true
tail -1 "$LOGS/producer.log" | tee -a "$OUT"
sleep 45
stop_silver
snapshot "Fin de l'essai"
echo "Micro-batchs après la reprise :" >>"$OUT"
grep SILVER_PROGRESS "$LOGS/apres_reprise.log" | head -4 >>"$OUT" || true
