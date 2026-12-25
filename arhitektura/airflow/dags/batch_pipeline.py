"""DAG batch_pipeline: Bronze -> Silver -> Gold, batch upiti B1-B10 i export u Citus.

Svaki korak je zaseban PySpark posao (files/jobs/<task_id>.py) pokrenut preko
spark-submit na Spark standalone klaster. Pool `spark` ograničava batch obradu
na 2 istovremena Spark posla. Obrada toka je zaustavljena dok traje batch.
"""

from datetime import datetime

from airflow.sdk import dag

from mta_common import DEFAULT_ARGS, pause_stream, resume_stream, spark_job


@dag(
    dag_id="batch_pipeline",
    description="Bronze -> Silver -> Gold -> B1-B10 -> Citus marts",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["batch", "spark", "silver", "gold"],
    doc_md=__doc__,
)
def batch_pipeline():
    bronze_to_silver_ridership = spark_job("bronze_to_silver_ridership")
    bronze_to_silver_stations = spark_job("bronze_to_silver_stations")
    silver_to_gold_dimensions = spark_job("silver_to_gold_dimensions")
    silver_to_gold_fact = spark_job("silver_to_gold_fact")
    gold_avg_station_hour = spark_job("gold_avg_station_hour")
    batch_queries = [spark_job(f"batch_q{i:02d}") for i in range(1, 11)]
    export_marts_to_citus = spark_job("export_marts_to_citus")

    pause, resume = pause_stream(), resume_stream()

    pause >> [bronze_to_silver_ridership, bronze_to_silver_stations] >> silver_to_gold_dimensions
    silver_to_gold_dimensions >> silver_to_gold_fact >> gold_avg_station_hour
    gold_avg_station_hour >> batch_queries
    batch_queries >> export_marts_to_citus >> resume.as_teardown(setups=pause)


batch_pipeline()
