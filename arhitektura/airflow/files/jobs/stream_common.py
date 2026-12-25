"""Zajednička podešavanja i funkcije streaming aplikacija."""

import os
from datetime import datetime, timezone

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common import HDFS, table_path

KAFKA = os.getenv("MTA_KAFKA_BOOTSTRAP", "broker1:9092,broker2:9092")
CHECKPOINTS = f"{HDFS}/checkpoints"

TRIGGER = "30 seconds"
WATERMARK = "2 minutes"
DELAY_SEC = 120          # kašnjenje: voz stiže bar 2 minuta posle prve prognoze
MAX_DELAY_SEC = 7200     # veće vrednosti su greške u izvoru
ETA_CHANGE_SEC = 30      # manja pomeranja prognoze su šum


def read_topic(spark: SparkSession, topic: str, starting: str = "latest",
               max_offsets: int = 100_000) -> DataFrame:
    """Sirove poruke teme. startingOffsets važi samo za prvo pokretanje; posle toga
    se čitanje nastavlja od checkpoint-a. failOnDataLoss=false: ako je klaster bio
    ugašen duže od Kafka retencije (3 dana), čitanje kreće od najstarije poruke."""
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA)
        .option("subscribe", topic)
        .option("startingOffsets", starting)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
    )


def parse_json(messages: DataFrame, schema: str) -> DataFrame:
    return (
        messages.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
        .where("m IS NOT NULL")
        .select("m.*")
    )


def base_stop_id(column: str):
    """GTFS stop_id bez oznake smera: A15N -> A15."""
    return F.regexp_replace(F.col(column), "[NS]$", "")


def load_static(spark: SparkSession, table: str, columns: list[str]) -> DataFrame:
    """Mala Silver tabela učitana u memoriju, za stream-static join.

    Nedeljno osvežavanje stanica prepisuje fajlove tabele; kopija u memoriji
    ne zavisi od njih, a nova verzija se vidi posle ponovnog pokretanja.
    """
    source = spark.read.parquet(table_path(table)).select(*columns)
    return F.broadcast(spark.createDataFrame(source.collect(), source.schema))


def upsert(batch: DataFrame, table: str, key: list[str]) -> None:
    """Idempotentan upis mikro-batch-a u Citus (INSERT ... ON CONFLICT).

    Vreme upisa se šalje kao vrednost, jer Citus na distribuiranim tabelama ne
    dozvoljava now() u DO UPDATE delu. collect() vraća vremena bez zone (lokalna za
    proces), pa im se zona dodaje eksplicitno.
    """
    now = datetime.now(timezone.utc)
    rows = [
        (*(v.astimezone(timezone.utc) if isinstance(v, datetime) else v for v in row), now)
        for row in batch.collect()
    ]
    if not rows:
        return
    columns = [*batch.columns, "updated_at"]
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in columns if c not in key)
    sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s "
           f"ON CONFLICT ({', '.join(key)}) DO UPDATE SET {updates}")
    connection = psycopg2.connect(
        host="citus-coordinator", port=5432, dbname=os.environ["CITUS_DB"],
        user=os.environ["CITUS_USER"], password=os.environ["CITUS_PASSWORD"],
    )
    try:
        with connection, connection.cursor() as cursor:
            execute_values(cursor, sql, rows, page_size=1000)
    finally:
        connection.close()
