#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

echo "== compile =="
python3 -m compileall -q model_patch_loader validate.py

echo "== unit and real multi-process tests =="
python3 -m unittest discover -s tests -v

echo "== quick real-file acceptance (128 MiB base, 4 nodes) =="
python3 validate.py acceptance \
  --profile quick \
  --clean-workdir \
  --workdir .acceptance-work/checks-quick \
  --report artifacts/quick-check-report.json

echo "All checks passed."
