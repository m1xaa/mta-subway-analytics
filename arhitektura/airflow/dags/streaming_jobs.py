"""DAG streaming_jobs: nadzor Spark Structured Streaming aplikacija.

DAG radi kontinuirano (@continuous, najviše jedno aktivno pokretanje).
Nakon što postoje Kafka teme i Gold tabela avg_station_hour, paralelno
pokreće tri streaming aplikacije koje rade dok se ne zaustave. Ako aplikacija
padne, Airflow je ponovo pokreće, a obrada se nastavlja od poslednjeg
checkpoint-a na HDFS-u (/checkpoints/<aplikacija>).
"""

from datetime import datetime, timedelta

from airflow.providers.apache.hdfs.sensors.web_hdfs import WebHdfsSensor
from airflow.sdk import dag, task

from mta_common import DEFAULT_ARGS, HDFS_GOLD, KAFKA_BOOTSTRAP, KAFKA_TOPICS, spark_job

STREAMING_APPS = ("stream_archive", "stream_enrich", "stream_queries")


@dag(
    dag_id="streaming_jobs",
    description="stream_archive, stream_enrich i stream_queries (Structured Streaming)",
    schedule="@continuous",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["stream", "spark", "kafka"],
    doc_md=__doc__,
)
def streaming_jobs():
    @task.sensor(poke_interval=30, timeout=6 * 3600, mode="reschedule")
    def wait_for_kafka_topics() -> bool:
        from confluent_kafka.admin import AdminClient

        metadata = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP}).list_topics(timeout=10)
        return all(topic in metadata.topics for topic in KAFKA_TOPICS)

    wait_for_avg_station_hour = WebHdfsSensor(
        task_id="wait_for_avg_station_hour",
        filepath=f"{HDFS_GOLD}/avg_station_hour",
        webhdfs_conn_id="HDFS_CONNECTION",
        poke_interval=60,
        timeout=24 * 3600,
        mode="reschedule",
    )

    apps = [
        spark_job(name, streaming=True, retries=10, retry_delay=timedelta(minutes=1))
        for name in STREAMING_APPS
    ]

    for sensor in (wait_for_kafka_topics(), wait_for_avg_station_hour):
        sensor >> apps


streaming_jobs()
