#!/usr/bin/env bash
# Gasi arhitekturu. Sa -v briše i sve volumene (podatke na HDFS-u, u Kafki i bazama).
set -euo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" = "-v" ]; then
  docker compose down -v --remove-orphans
else
  docker compose down --remove-orphans
fi
