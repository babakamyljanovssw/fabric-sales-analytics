#!/usr/bin/env bash
# Runs the whole pipeline locally: raw data -> Bronze -> Silver -> Gold -> Power BI workbook.
set -euo pipefail
cd "$(dirname "$0")"
export JAVA_HOME="${JAVA_HOME:-$(/usr/libexec/java_home -v 17 2>/dev/null || true)}"
PY=.venv/bin/python
$PY src/generate_raw_data.py
for nb in notebooks/0*.py; do echo "== $nb"; $PY "$nb"; done
$PY src/export_for_powerbi.py
