"""Silver ridership_clean + dimenzije -> Gold fact_ridership_hourly.

Zrno je isto kao u Silver zoni (bez agregacije); opisi su zamenjeni ključevima.
"""

from pyspark.sql import functions as F

from common import session, write_table

spark = session("mta_silver_to_gold_fact")

ridership = spark.table("silver.ridership_clean")
fact = (
    ridership
    .join(F.broadcast(spark.table("gold.dim_payment_method")), "payment_method")
    .join(F.broadcast(spark.table("gold.dim_fare_class")),
          ridership.fare_class_category == F.col("fare_class"))
    .join(F.broadcast(spark.table("gold.dim_station").select("station_key")),
          ridership.station_complex_id == F.col("station_key"))
    .select(
        F.date_format("transit_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("transit_hour").alias("hour_key"),
        "station_key", "payment_method_key", "fare_class_key",
        "ridership", "transfers", "year", "month",
    )
)

rows = write_table(fact, "gold.fact_ridership_hourly", partition_by=("year", "month"))
expected = ridership.count()
if rows != expected:
    raise RuntimeError(f"Izgubljeni redovi pri spajanju sa dimenzijama: Silver {expected}, Gold {rows}")
spark.stop()
