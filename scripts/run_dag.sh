#!/usr/bin/env bash
# Trigger an Airflow DAG (optionally with a business date) and wait for the result.
#   scripts/run_dag.sh <dag_id> [YYYY-MM-DD]
# Exit code 0 = success, 1 = failed / timed out. Called by `make demo-data` / `make deploy-sql`,
# which set AIRFLOW_EXEC to the `docker compose ... exec -T airflow-scheduler` command.
set -euo pipefail
dag=$1; day=${2:-}
: "${AIRFLOW_EXEC:?run via make (make demo-data / make deploy-sql)}"
# shellcheck disable=SC2086  # AIRFLOW_EXEC is intentionally word-split
exec_af() { $AIRFLOW_EXEC "$@"; }
latest() {
  exec_af airflow dags list-runs "$dag" -o json 2>/dev/null | python3 -I -c '
import json, sys
try:
    runs = sorted(json.load(sys.stdin), key=lambda r: r["run_after"])
except ValueError:  # no runs yet: the CLI prints a message instead of JSON
    runs = []
print((runs[-1]["run_id"] + " " + runs[-1]["state"]) if runs else "- none")'
}
before=$(latest | cut -d" " -f1)
exec_af airflow dags unpause "$dag" >/dev/null 2>&1
if [ -n "$day" ]; then
  exec_af airflow dags trigger "$dag" -c "{\"business_date\": \"$day\"}" >/dev/null 2>&1
else
  exec_af airflow dags trigger "$dag" >/dev/null 2>&1
fi
for _ in $(seq 1 180); do
  read -r run state <<<"$(latest)"
  if [ "$run" != "$before" ] && { [ "$state" = success ] || [ "$state" = failed ]; }; then
    echo "$dag ${day:+[$day] }-> $state ($run)"
    [ "$state" = success ]; exit $?
  fi
  sleep 5
done
echo "$dag ${day:+[$day] }-> timed out"; exit 1
