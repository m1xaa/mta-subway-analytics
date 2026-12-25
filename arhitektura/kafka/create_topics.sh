#!/usr/bin/env bash
# Kreira Kafka teme sistema. Skripta je idempotentna (--if-not-exists).
set -uo pipefail

BOOTSTRAP="broker1:9092,broker2:9092"
KT=/opt/kafka/bin/kafka-topics.sh
RETENTION_MS=259200000   # 3 dana

echo "Čekam da oba brokera budu dostupna..."
for i in $(seq 1 60); do
  if /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$BOOTSTRAP" 2>/dev/null | grep -c "^broker" | grep -q 2; then
    break
  fi
  sleep 3
done

create() {
  local topic=$1 partitions=$2
  for attempt in $(seq 1 20); do
    if $KT --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
        --topic "$topic" --partitions "$partitions" --replication-factor 2 \
        --config retention.ms=$RETENTION_MS --config compression.type=zstd \
        --config min.insync.replicas=1; then
      return 0
    fi
    sleep 3
  done
  echo "Neuspešno kreiranje teme $topic" >&2
  return 1
}

create mta.trip_updates 6 || exit 1
create mta.alerts 2       || exit 1
create mta.stop_events 6  || exit 1
create mta.dlq 1          || exit 1

$KT --bootstrap-server "$BOOTSTRAP" --describe --topic 'mta\..*' | grep -v 'Partition: '
