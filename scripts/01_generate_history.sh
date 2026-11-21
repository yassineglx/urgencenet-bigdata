#!/usr/bin/env bash
# Phase 3 helper: Generate the 50,000-event synthetic history dataset
# Uses producer.py --mode file --n 50000 and stores output in data/generated/urgences_history.jsonl.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_FILE="${1:-${ROOT_DIR}/data/generated/urgences_history.jsonl}"

mkdir -p "$(dirname "${OUT_FILE}")"

echo "=== Generating UrgenceNet.ma historical dataset ==="
python3 "${ROOT_DIR}/producer.py" \
  --mode file \
  --n 50000 \
  --facilities "${ROOT_DIR}/data/reference/facilities.json" \
  --output "${OUT_FILE}"

echo "=== Output file check ==="
ls -lh "${OUT_FILE}"
wc -l "${OUT_FILE}"
