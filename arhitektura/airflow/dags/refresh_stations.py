"""DAG refresh_stations: nedeljno osvežavanje referentnog skupa stanica.

Preuzima MTA Subway Stations and Complexes u Bronze, a zatim osvežava
Silver tabele station i stop_complex_map i dimenziju dim_station u Gold zoni.
Obrada toka se za to vreme zaustavlja, a posle ponovnog pokretanja koristi nove stanice.
"""

from datetime import datetime, timezone

import requests
from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.sdk import dag, task

from mta_common import (DEFAULT_ARGS, HDFS_BRONZE, SODA_STATIONS, pause_stream, resume_stream,
                        spark_job)


@dag(
    dag_id="refresh_stations",
    description="Stations & Complexes -> Bronze -> Silver -> dim_station",
    schedule="@weekly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["batch", "ingest", "master-data"],
    doc_md=__doc__,
)
def refresh_stations():
    @task(retries=3)
    def download_stations() -> str:
        resp = requests.get(f"{SODA_STATIONS}.csv", params={"$limit": 5000}, timeout=120)
        resp.raise_for_status()
        rows = resp.text.count("\n") - 1
        if rows < 400:
            raise ValueError(f"Neočekivano mali broj stanica: {rows}")
        dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        path = f"{HDFS_BRONZE}/stations/dt={dt}/stations.csv"
        client = WebHDFSHook(webhdfs_conn_id="HDFS_CONNECTION").get_conn()
        client.write(path, data=resp.content, overwrite=True)
        return path

    pause, resume = pause_stream(), resume_stream()
    (
        pause
        >> download_stations()
        >> spark_job("bronze_to_silver_stations", small=True)
        >> spark_job("silver_to_gold_dimensions", small=True)
        >> resume.as_teardown(setups=pause)
    )


refresh_stations()
