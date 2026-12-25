"""Zajedničke konstante i fabrika Spark taskova za DAG-ove sistema."""

import logging
import os
import time
from datetime import timedelta
from urllib.parse import quote

import requests
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import Variable, get_current_context, task

log = logging.getLogger(__name__)

JOBS_DIR = "/opt/airflow/files/jobs"

HDFS_BRONZE = "/data/bronze"
HDFS_SILVER = "/data/silver"
HDFS_GOLD = "/data/gold"

KAFKA_BOOTSTRAP = os.getenv("MTA_KAFKA_BOOTSTRAP", "broker1:9092,broker2:9092")
KAFKA_TOPICS = ("mta.trip_updates", "mta.alerts", "mta.stop_events", "mta.dlq")

SODA_RIDERSHIP = "https://data.ny.gov/resource/wujg-7c2s"
SODA_STATIONS = "https://data.ny.gov/resource/5f5g-n3cz"

# Driver Spark posla radi u Airflow worker kontejneru (client mode),
# pa executori moraju da mu se jave na njegovo ime u mreži asvsp.
SPARK_CONF = {
    "spark.driver.host": "airflow-worker",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.hadoop.fs.defaultFS": "hdfs://namenode:9000",
    "spark.hadoop.dfs.replication": "2",   # dva DataNode-a; podrazumevano za klijenta je 3
    "spark.sql.session.timeZone": "America/New_York",
    "spark.sql.parquet.compression.codec": "snappy",
}
BATCH_CONF = {
    **SPARK_CONF,
    "spark.sql.catalogImplementation": "hive",
    "spark.hadoop.hive.metastore.uris": "thrift://hive-metastore:9083",
    "spark.sql.warehouse.dir": "hdfs://namenode:9000/user/hive/warehouse",
    # Hive 4 Metastore traži noviji klijent od ugrađenog (videti airflow/Dockerfile).
    "spark.sql.hive.metastore.version": "4.1.0",
    "spark.sql.hive.metastore.jars": "path",
    "spark.sql.hive.metastore.jars.path": "file:///opt/hive-client/*.jar",
    "spark.sql.shuffle.partitions": "8",
    # SerialGC troši manje memorije od podrazumevanog G1 kod malih heap-ova.
    "spark.driver.extraJavaOptions": "-XX:+UseSerialGC",
    "spark.executor.extraJavaOptions": "-XX:+UseSerialGC",
}
# Streaming poslovi rade stalno, pa im je memorija svedena na minimum: jedno jezgro, dve
# particije stanja, mali heap koji se odmah vraća sistemu i bez Hive klijenta.
LEAN_JVM = ("-XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:MinHeapFreeRatio=10 "
            "-XX:MaxHeapFreeRatio=25 -XX:ReservedCodeCacheSize=96m -Xss512k")
STREAMING_CONF = {
    **SPARK_CONF,
    "spark.sql.catalogImplementation": "in-memory",
    "spark.driver.extraJavaOptions": LEAN_JVM,
    "spark.executor.extraJavaOptions": LEAN_JVM,
    "spark.sql.shuffle.partitions": "2",
    "spark.sql.streaming.minBatchesToRetain": "10",
    "spark.sql.streaming.maxBatchesToRetainInMemory": "1",
    "spark.ui.enabled": "false",
}

DEFAULT_ARGS = {
    "owner": "mta",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

# Mali batch poslovi (referentni podaci) ne traže resurse glavne obrade.
SMALL_CONF = {
    **BATCH_CONF,
    "spark.driver.extraJavaOptions": LEAN_JVM,
    "spark.executor.extraJavaOptions": LEAN_JVM,
    "spark.sql.shuffle.partitions": "2",
    "spark.ui.enabled": "false",
}


def spark_job(name: str, streaming: bool = False, small: bool = False, **kwargs) -> SparkSubmitOperator:
    """Spark posao /opt/airflow/files/jobs/<name>.py pokrenut preko spark-submit."""
    light = streaming or small
    params = dict(
        task_id=name,
        name=f"mta_{name}",
        application=f"{JOBS_DIR}/{name}.py",
        conn_id="SPARK_CONNECTION",
        conf=STREAMING_CONF if streaming else SMALL_CONF if small else BATCH_CONF,
        driver_memory="512m",
        executor_memory="512m" if light else "1g",
        # Jedan executor po poslu: 1 jezgro za streaming i male poslove, 2 jezgra za batch.
        executor_cores=1 if light else 2,
        total_executor_cores=1 if light else 2,
        verbose=False,
    )
    if not streaming:
        params["pool"] = "spark"
    params.update(kwargs)
    return SparkSubmitOperator(**params)


# --- Batch i tok ne rade istovremeno -------------------------------------------------
# Server ima 16 GB memorije, što nije dovoljno za batch poslove i tri streaming
# aplikacije zajedno. Zato svaki batch DAG prvo zaustavi obradu toka, a na kraju je
# vrati (teardown: i kada neki korak padne). Poruke za to vreme čekaju u Kafki, a
# obrada nastavlja od checkpoint-a.
AIRFLOW_API = "http://airflow-apiserver:8080"
STREAM_DAG = "streaming_jobs"
BATCH_DAGS = ("refresh_stations", "ingest_batch", "batch_pipeline")
RESUME_FLAG = "resume_stream"


def _airflow(method: str, path: str, body: dict | None = None) -> dict:
    token = requests.get(f"{AIRFLOW_API}/auth/token", timeout=30).json()["access_token"]
    response = requests.request(method, f"{AIRFLOW_API}/api/v2/dags/{path}", json=body, timeout=30,
                                headers={"Authorization": f"Bearer {token}"})
    response.raise_for_status()
    return response.json()


def _active_runs(dag_id: str) -> list[str]:
    runs = _airflow("GET", f"{dag_id}/dagRuns?order_by=-run_after&limit=10")["dag_runs"]
    return [r["dag_run_id"] for r in runs if r["state"] in ("running", "queued")]


@task
def pause_stream() -> None:
    """Zaustavlja streaming_jobs i pamti da ga treba vratiti."""
    if _airflow("GET", STREAM_DAG)["is_paused"]:
        log.info("Obrada toka nije uključena")
        return
    Variable.set(RESUME_FLAG, "yes")
    _airflow("PATCH", STREAM_DAG, {"is_paused": True})
    for run_id in _active_runs(STREAM_DAG):
        _airflow("PATCH", f"{STREAM_DAG}/dagRuns/{quote(run_id, safe='')}", {"state": "failed"})
    time.sleep(20)   # Spark aplikacije oslobađaju memoriju
    log.info("Obrada toka je zaustavljena")


@task
def resume_stream() -> None:
    """Vraća obradu toka, osim ako još radi neki drugi batch DAG (tada je vraća on)."""
    if Variable.get(RESUME_FLAG, default="no") != "yes":
        return
    own_run = get_current_context()["run_id"]
    others = [dag for dag in BATCH_DAGS if any(run != own_run for run in _active_runs(dag))]
    if others:
        log.info("Još radi: %s", ", ".join(others))
        return
    _airflow("PATCH", STREAM_DAG, {"is_paused": False})
    Variable.set(RESUME_FLAG, "no")
    log.info("Obrada toka je ponovo uključena")
