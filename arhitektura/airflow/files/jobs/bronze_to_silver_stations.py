"""Bronze stations (CSV) -> Silver station i stop_complex_map.

stop_complex_map povezuje GTFS stop_id (tok podataka) sa station_complex_id
(istorijski podaci). Jedan kompleks može imati više stop_id vrednosti.
"""

from pyspark.sql import functions as F

from common import BRONZE, session, write_table

BOROUGHS = {"M": "Manhattan", "Bk": "Brooklyn", "Bx": "Bronx", "Q": "Queens", "SI": "Staten Island"}

spark = session("mta_bronze_to_silver_stations")

raw = spark.read.option("header", True).csv(f"{BRONZE}/stations")
latest = raw.agg(F.max("dt")).first()[0]   # poslednje preuzimanje (dt=YYYY-MM-DD)
borough = F.create_map(*[F.lit(x) for pair in BOROUGHS.items() for x in pair])

station = (
    raw.where(F.col("dt") == latest)
    .select(
        F.col("complex_id").cast("int").alias("station_complex_id"),
        F.trim("display_name").alias("station_name"),
        F.coalesce(borough[F.trim("borough")], F.trim("borough")).alias("borough"),
        F.trim("daytime_routes").alias("routes"),
        F.trim("structure_type").alias("structure_type"),
        (F.col("ada").cast("int") > 0).alias("is_accessible"),
        F.col("latitude").cast("double").alias("latitude"),
        F.col("longitude").cast("double").alias("longitude"),
        F.trim("gtfs_stop_ids").alias("gtfs_stop_ids"),
    )
    .where("station_complex_id IS NOT NULL")
    .dropDuplicates(["station_complex_id"])
    .coalesce(1)
    .cache()
)

stop_map = (
    station.select(
        F.explode(F.split("gtfs_stop_ids", ";")).alias("stop_id"),
        "station_complex_id", "station_name", "borough",
    )
    .withColumn("stop_id", F.trim("stop_id"))
    .where("stop_id <> ''")
    .dropDuplicates(["stop_id"])
    .coalesce(1)
)

if write_table(station, "silver.station") < 400:
    raise RuntimeError("Neočekivano mali broj stanica")
write_table(stop_map, "silver.stop_complex_map")
print(f"Izvor: stations/dt={latest}")
spark.stop()
