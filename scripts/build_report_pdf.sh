#!/usr/bin/env bash
# Reproducible LaTeX-to-PDF compiler using official TeX Live Docker image.
# Compiles reports/latex/report_parties_1_2_3.tex -> reports/latex/report_parties_1_2_3.pdf

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TEX_IMAGE="${TEXLIVE_IMAGE:-texlive/texlive:latest-medium}"
TEX_DIR="reports/latex"
TEX_FILE="report_parties_1_2_3.tex"

if [[ ! -f "${ROOT_DIR}/${TEX_DIR}/${TEX_FILE}" ]]; then
  echo "ERROR: LaTeX source not found: ${ROOT_DIR}/${TEX_DIR}/${TEX_FILE}" >&2
  exit 1
fi

echo "=== Compiling ${TEX_DIR}/${TEX_FILE} with ${TEX_IMAGE} ==="
docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "${ROOT_DIR}:/workdir" \
  -w "/workdir/${TEX_DIR}" \
  "${TEX_IMAGE}" \
  bash -c "rm -f report_parties_1_2_3.aux report_parties_1_2_3.out report_parties_1_2_3.toc && pdflatex -interaction=nonstopmode -halt-on-error ${TEX_FILE} && pdflatex -interaction=nonstopmode -halt-on-error ${TEX_FILE} && pdflatex -interaction=nonstopmode -halt-on-error ${TEX_FILE}"

echo "=== Compiled PDF ==="
ls -lh "${ROOT_DIR}/${TEX_DIR}/report_parties_1_2_3.pdf"
