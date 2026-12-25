"""DAG ingest_batch: preuzimanje MTA Subway Hourly Ridership u Bronze zonu.

Period se bira parametrima `od` i `do` (YYYY-MM). Podrazumevano su to četiri meseca
(septembar-decembar 2024, oko 9,5 miliona redova i 1 GB CSV-a). Za celu istoriju se
zadaje od=2020-01, do=2024-12, odnosno 60 meseci i oko 119 miliona redova.
Za svaki mesec se pravi zaseban task (dynamic task mapping). Mesec koji je već u
celosti preuzet se preskače, pa ponovljeno izvršavanje preuzima samo ono što nedostaje.
"""

import json
import logging
from datetime import datetime, timedelta, timezone

import requests
from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, dag, task

from mta_common import DEFAULT_ARGS, HDFS_BRONZE, SODA_RIDERSHIP, pause_stream, resume_stream

log = logging.getLogger(__name__)

PAGE_SIZE = 500_000
# Koordinate stanica (latitude, longitude, georeference) se ne preuzimaju, jer se
# ponavljaju u svakom redu, a već postoje u referentnom skupu stanica.
COLUMNS = ("transit_timestamp,transit_mode,station_complex_id,station_complex,borough,"
           "payment_method,fare_class_category,ridership,transfers")


def _month_filter(period: str) -> str:
    year, month = map(int, period.split("-"))
    next_year, next_month = (year + 1, 1) if month == 12 else (year, month + 1)
    return (
        f"transit_timestamp >= '{year}-{month:02d}-01T00:00:00' AND "
        f"transit_timestamp < '{next_year}-{next_month:02d}-01T00:00:00'"
    )


@dag(
    dag_id="ingest_batch",
    description="SODA API -> WebHDFS -> Bronze ridership/ (jedan task po mesecu)",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "od": Param("2024-09", type="string", pattern=r"^20(20|21|22|23|24)-(0[1-9]|1[0-2])$",
                    title="Prvi mesec (YYYY-MM)"),
        "do": Param("2024-12", type="string", pattern=r"^20(20|21|22|23|24)-(0[1-9]|1[0-2])$",
                    title="Poslednji mesec (YYYY-MM)"),
    },
    tags=["batch", "ingest", "bronze"],
    doc_md=__doc__,
)
def ingest_batch():
    @task
    def list_months(params: dict) -> list[str]:
        """Lista meseci između parametara `od` i `do`, uključujući oba."""
        months = [f"{y}-{m:02d}" for y in range(2020, 2025) for m in range(1, 13)]
        selected = [m for m in months if params["od"] <= m <= params["do"]]
        if not selected:
            raise ValueError(f"Prazan period: od {params['od']} do {params['do']}")
        return selected

    @task(max_active_tis_per_dag=4, retries=3, retry_delay=timedelta(minutes=2))
    def download_month(period: str) -> dict:
        """Preuzima jedan mesec po stranicama i upisuje CSV delove u Bronze."""
        where = _month_filter(period)
        expected = int(
            requests.get(
                f"{SODA_RIDERSHIP}.json",
                params={"$select": "count(*)", "$where": where},
                timeout=300,
            ).json()[0]["count"]
        )

        year, month = period.split("-")
        target = f"{HDFS_BRONZE}/ridership/year={year}/month={month}"
        client = WebHDFSHook(webhdfs_conn_id="HDFS_CONNECTION").get_conn()
        # _SUCCESS sadrži broj redova i upisuje se tek kada je mesec kompletan.
        marker = f"{target}/_SUCCESS"
        if client.status(marker, strict=False):
            with client.read(marker, encoding="utf-8") as reader:
                if reader.read().strip() == str(expected):
                    log.info("%s: već preuzet (%d redova)", period, expected)
                    return {"period": period, "rows": expected, "skipped": True}
        client.delete(target, recursive=True)
        client.makedirs(target)

        rows, part = 0, 0
        while rows < expected:
            params = {
                "$select": COLUMNS,
                "$where": where,
                "$order": ":id",
                "$limit": PAGE_SIZE,
                "$offset": rows,
            }
            with requests.get(f"{SODA_RIDERSHIP}.csv", params=params,
                              stream=True, timeout=900) as resp:
                resp.raise_for_status()
                lines = 0

                def chunks():
                    nonlocal lines
                    for chunk in resp.iter_content(chunk_size=1 << 20):
                        lines += chunk.count(b"\n")
                        yield chunk

                client.write(f"{target}/part-{part:04d}.csv", data=chunks(), overwrite=True)
            page_rows = max(lines - 1, 0)  # prvi red je zaglavlje
            if page_rows == 0:
                break
            rows += page_rows
            part += 1

        if rows != expected:
            raise ValueError(f"{period}: preuzeto {rows} redova, očekivano {expected}")
        client.write(marker, data=str(rows), overwrite=True, encoding="utf-8")
        log.info("%s: %d redova u %d delova", period, rows, part)
        return {"period": period, "rows": rows, "skipped": False}

    @task
    def validate_bronze(months: list[str], results: list[dict]) -> dict:
        """Proverava da su svi meseci preuzeti i upisuje manifest u Bronze."""
        results = sorted(results, key=lambda r: r["period"])
        missing = sorted(set(months) - {r["period"] for r in results})
        empty = [r["period"] for r in results if r["rows"] == 0]
        if missing or empty:
            raise ValueError(f"Nedostaju meseci: {missing}, prazni meseci: {empty}")

        manifest = {
            "dataset": "MTA Subway Hourly Ridership 2020-2024 (wujg-7c2s)",
            "months": len(results),
            "total_rows": sum(r["rows"] for r in results),
            "per_month": {r["period"]: r["rows"] for r in results},
            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        client = WebHDFSHook(webhdfs_conn_id="HDFS_CONNECTION").get_conn()
        client.write(f"{HDFS_BRONZE}/ridership/_manifest.json",
                     data=json.dumps(manifest, indent=2), overwrite=True,
                     encoding="utf-8")
        log.info("Bronze ridership: %d meseci, %d redova", manifest["months"], manifest["total_rows"])
        return {"months": manifest["months"], "total_rows": manifest["total_rows"]}

    trigger_batch_pipeline = TriggerDagRunOperator(
        task_id="trigger_batch_pipeline",
        trigger_dag_id="batch_pipeline",
        wait_for_completion=False,
    )

    pause, resume = pause_stream(), resume_stream()
    months = list_months()
    pause >> months
    (
        validate_bronze(months, download_month.expand(period=months))
        >> trigger_batch_pipeline
        >> resume.as_teardown(setups=pause)
    )


ingest_batch()
