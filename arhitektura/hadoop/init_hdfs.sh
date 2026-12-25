#!/usr/bin/env bash
# Kreira strukturu data lake-a (Bronze/Silver/Gold) i servisne direktorijume na HDFS-u.
set -euo pipefail

echo "Čekam da NameNode izađe iz safe mode-a..."
until hdfs dfsadmin -safemode get 2>/dev/null | grep -q 'Safe mode is OFF'; do sleep 3; done

hdfs dfs -mkdir -p \
  /data/bronze/ridership \
  /data/bronze/stations \
  /data/bronze/gtfs_rt/trip_updates \
  /data/bronze/gtfs_rt/alerts \
  /data/silver \
  /data/gold \
  /checkpoints \
  /user/hive/warehouse \
  /spark-logs \
  /app-logs \
  /tmp
hdfs dfs -chmod -R 777 /tmp /app-logs /spark-logs /checkpoints /user/hive

echo "HDFS struktura:"
hdfs dfs -ls -R /data
