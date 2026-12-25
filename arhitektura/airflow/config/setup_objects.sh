#!/usr/bin/env bash
# Kreira Airflow konekcije i pool-ove. Idempotentno: postojeći objekti se zamenjuju.
set -euo pipefail

add_conn() {
  local id=$1 json=$2
  airflow connections delete "$id" >/dev/null 2>&1 || true
  airflow connections add "$id" --conn-json "$json"
}

add_conn SPARK_CONNECTION '{"conn_type": "spark", "host": "spark://spark-master", "port": 7077, "extra": {"deploy-mode": "client"}}'
add_conn HDFS_CONNECTION  '{"conn_type": "webhdfs", "host": "namenode", "port": 9870, "login": "hadoop"}'
add_conn HIVE_CONNECTION  '{"conn_type": "hiveserver2", "host": "hive-server", "port": 10000, "schema": "default"}'
add_conn CITUS_CONNECTION "{\"conn_type\": \"postgres\", \"host\": \"citus-coordinator\", \"port\": 5432, \"login\": \"${CITUS_USER}\", \"password\": \"${CITUS_PASSWORD}\", \"schema\": \"${CITUS_DB}\"}"

# Batch obrada: najviše 2 Spark posla istovremeno.
airflow pools set spark 2 "Batch Spark poslovi (ograničenje memorije)"

echo "Airflow konekcije i pool-ovi su podešeni."
