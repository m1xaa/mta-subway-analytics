#!/usr/bin/env bash
# Prikazuje stanje servisa. Sa --wait čeka da nijedan servis ne bude u stanju "starting".
set -uo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" = "--wait" ]; then
  for _ in $(seq 1 120); do
    if ! docker compose ps --format '{{.Status}}' | grep -q "starting"; then break; fi
    sleep 5
  done
fi

docker compose ps -a --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}' \
  | sed -E 's/0\.0\.0\.0:([0-9]+)->[0-9]+\/tcp(, \[::\]:[0-9]+->[0-9]+\/tcp)?/:\1/g'

echo
echo "Web interfejsi:"
cat <<'LIST'
  HDFS NameNode     http://localhost:9870
  YARN              http://localhost:8088
  YARN Timeline     http://localhost:8188/applicationhistory/
  HiveServer2 UI    http://localhost:10002
  Spark Master      http://localhost:8000
  Kafka UI          http://localhost:8092
  Airflow           http://localhost:8080
  Metabase          http://localhost:3000
  Hue               http://localhost:8888
  Citus (SQL)       localhost:5432, baza/korisnik iz .env
LIST
