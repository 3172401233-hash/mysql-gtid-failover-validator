#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q mysql_gtid_failover_validator tests run_validator.py
python3 -m unittest discover -s tests -v
python3 run_validator.py acceptance
python3 run_validator.py pressure

echo "All MySQL GTID failover validator checks passed."
