#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
docker compose exec -T jupyter /opt/spark/bin/spark-submit \
  --packages io.delta:delta-spark_2.12:3.3.2 \
  --repositories https://repo.maven.apache.org/maven2 \
  "/workspace/scripts/${GOLD_SCRIPT:-07_part5_gold.py}" "$@"
