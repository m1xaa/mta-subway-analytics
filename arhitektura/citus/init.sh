#!/usr/bin/env bash
# Čeka sve čvorove Citus klastera i izvršava init.sql na koordinatoru.
set -euo pipefail
for host in citus-coordinator citus-worker1 citus-worker2; do
  until pg_isready -h "$host" -p 5432 -U "$POSTGRES_USER" -d "$POSTGRES_DB" >/dev/null 2>&1; do
    echo "Čekam $host..."; sleep 2
  done
done
psql -v ON_ERROR_STOP=1 -h citus-coordinator -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /init/init.sql
