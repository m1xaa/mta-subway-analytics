#!/usr/bin/env bash
# Učitava podatke i pokreće celu obradu preko Airflow-a, ispravnim redosledom:
#   refresh_stations -> ingest_batch -> batch_pipeline -> streaming_jobs
#
#   ./scripts/run_pipeline.sh                    četiri meseca (2024-09 do 2024-12, oko 1 GB)
#   ./scripts/run_pipeline.sh 2020-01 2024-12    cela istorija (60 meseci, oko 20 GB)
#   ./scripts/run_pipeline.sh --stream           samo obrada toka (batch je već izvršen)
#   ./scripts/run_pipeline.sh --stop             zaustavlja obradu toka
#
# Na serveru sa 16 GB glavna paketna obrada i obrada toka ne staju istovremeno u memoriju,
# pa se tok zaustavlja dok traje batch. Poruke za to vreme čekaju u Kafki, a obrada
# nastavlja od checkpoint-a.
set -euo pipefail
cd "$(dirname "$0")/.."

python3 - "$@" <<'PY'
import json, re, sys, time, urllib.error, urllib.request
from datetime import datetime
from urllib.parse import quote

API = "http://localhost:8080"


def call(method, path, body=None, token=None):
    request = urllib.request.Request(API + path, method=method, data=json.dumps(body).encode() if body else None)
    request.add_header("Content-Type", "application/json")
    if token:
        request.add_header("Authorization", f"Bearer {token}")
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def af(method, path, body=None):
    return call(method, "/api/v2/dags/" + path, body, TOKEN)


def pause(dag, paused):
    af("PATCH", dag, {"is_paused": paused})


def runs(dag):
    return af("GET", f"{dag}/dagRuns?order_by=-run_after&limit=5")["dag_runs"]


def wait_for(dag, find):
    print(f"> {dag} ", end="", flush=True)
    while True:
        run = find()
        state = run["state"] if run else "none"
        if state == "success":
            print(" gotovo")
            return
        if state == "failed":
            sys.exit(f" NEUSPEŠNO (logovi: {API}/dags/{dag})")
        print(".", end="", flush=True)
        time.sleep(5)


def trigger(dag, conf=None):
    run_id = f"skripta__{dag}__{datetime.now():%Y%m%dT%H%M%S}"
    af("POST", f"{dag}/dagRuns", {"dag_run_id": run_id, "logical_date": None, "conf": conf or {}})
    wait_for(dag, lambda: af("GET", f"{dag}/dagRuns/{quote(run_id, safe='')}"))


def stop_stream():
    pause("streaming_jobs", True)
    active = [r for r in runs("streaming_jobs") if r["state"] in ("running", "queued")]
    for run in active:
        af("PATCH", f"streaming_jobs/dagRuns/{quote(run['dag_run_id'], safe='')}", {"state": "failed"})
    if active:
        print("> Obrada toka je zaustavljena; nastavlja se od poslednjeg checkpoint-a.")
        time.sleep(15)          # Spark aplikacije oslobađaju resurse


args = sys.argv[1:]
mode = args[0] if args else ""
if mode.startswith("--") and mode not in ("--stream", "--stop"):
    sys.exit("Upotreba: run_pipeline.sh [OD DO] | --stream | --stop")
if not mode.startswith("--"):
    period = args or ["2024-09", "2024-12"]
    if len(period) != 2 or not all(re.fullmatch(r"20\d\d-(0[1-9]|1[0-2])", m) for m in period) or period[0] > period[1]:
        sys.exit("Period se zadaje kao dva meseca, npr. 2024-09 2024-12")

try:
    TOKEN = call("GET", "/auth/token")["access_token"]
except (urllib.error.URLError, OSError):
    sys.exit("Airflow nije dostupan. Prvo pokreni ./scripts/start.sh")

if mode == "--stop":
    stop_stream()
    print("> streaming_jobs je pauziran.")
    sys.exit()

if mode != "--stream":
    stop_stream()
    for dag in ("refresh_stations", "ingest_batch", "batch_pipeline"):
        pause(dag, False)
    trigger("refresh_stations")
    print(f"> Period: {period[0]} do {period[1]}")
    before = {r["dag_run_id"] for r in runs("batch_pipeline")}
    trigger("ingest_batch", {"od": period[0], "do": period[1]})
    # batch_pipeline okida ingest_batch, pa se čeka izvršavanje koje ranije nije postojalo
    wait_for("batch_pipeline", lambda: next((r for r in runs("batch_pipeline") if r["dag_run_id"] not in before), None))

pause("streaming_jobs", False)
print("> streaming_jobs je uključen. Prvi rezultati su na operativnoj tabli za oko 2 minuta.")
print("  Airflow   http://localhost:8080")
print("  Metabase  http://localhost:3000 (kredencijali u .env)")
PY
