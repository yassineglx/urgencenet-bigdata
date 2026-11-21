#!/usr/bin/env bash
# Phase 3 helper: Upload generated urgences_history.jsonl into MinIO Bronze layer
# Target path (Official PDF Section 2.2): lake/bronze/history/urgences_history.jsonl

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_FILE="${1:-${ROOT_DIR}/data/generated/urgences_history.jsonl}"
EVIDENCE_DIR="${ROOT_DIR}/reports/evidence"
mkdir -p "${EVIDENCE_DIR}"

if [[ ! -f "${SRC_FILE}" ]]; then
  echo "ERROR: Source file not found: ${SRC_FILE}" >&2
  echo "Run ./scripts/01_generate_history.sh first." >&2
  exit 1
fi

# Resolve path relative to /workspace inside the Jupyter container
REL_PATH="$(python3 -c 'import os, sys; print(os.path.relpath(sys.argv[1], sys.argv[2]))' "${SRC_FILE}" "${ROOT_DIR}")"
CONTAINER_SRC="/workspace/${REL_PATH}"

echo "=== Uploading ${REL_PATH} to MinIO local/lake/bronze/history/urgences_history.jsonl ==="
docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T jupyter \
  mc cp "${CONTAINER_SRC}" local/lake/bronze/history/urgences_history.jsonl

echo "=== Verifying MinIO Bronze object via mc ls --recursive local/lake/ ==="
docker compose -f "${ROOT_DIR}/docker-compose.yml" exec -T jupyter \
  mc ls --recursive local/lake/ | tee "${EVIDENCE_DIR}/phase3_bronze_upload.txt"

grep -q "bronze/history/urgences_history.jsonl" "${EVIDENCE_DIR}/phase3_bronze_upload.txt"
echo "T08 OK: urgences_history.jsonl verified in MinIO Bronze layer."
