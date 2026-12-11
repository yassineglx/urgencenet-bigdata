#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
docker compose exec -T jupyter /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 \
  --repositories https://repo.maven.apache.org/maven2 \
  /workspace/scripts/05_part4_streaming.py "$@"
