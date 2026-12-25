"""Bronze ridership (CSV) -> Silver ridership_clean.

Tipizira kolone, zadržava samo metro (žičara nije deo metroa), izbacuje neispravne
redove i duplikate. Mali broj redova u izvoru ima negativan broj presedanja, a ispravan
broj putnika: oni se zadržavaju, a presedanja se postavljaju na 0. Zrno: stanica × sat × način plaćanja × tarifna kategorija.
"""

from pyspark.sql import Observation
from pyspark.sql import functions as F

from common import BRONZE, session, write_table

KEY = ["transit_date", "transit_hour", "station_complex_id", "payment_method", "fare_class_category"]
MODES = ("subway", "staten_island_railway")

spark = session("mta_bronze_to_silver_ridership")

# year i month su particije Bronze zone (year=2024/month=09).
raw = spark.read.option("header", True).csv(f"{BRONZE}/ridership")

# Datum i sat se uzimaju iz teksta, a ne iz timestamp-a: pri pomeranju sata
# (letnje računanje) jedan lokalni sat ne postoji i konverzija bi ga pomerila.
typed = raw.select(
    F.to_timestamp("transit_timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSS").alias("transit_timestamp"),
    F.to_date(F.substring("transit_timestamp", 1, 10)).alias("transit_date"),
    F.substring("transit_timestamp", 12, 2).try_cast("int").alias("transit_hour"),
    F.lower(F.trim("transit_mode")).alias("transit_mode"),
    F.col("station_complex_id").try_cast("int").alias("station_complex_id"),
    F.trim("station_complex").alias("station_complex"),
    F.trim("borough").alias("borough"),
    F.lower(F.trim("payment_method")).alias("payment_method"),
    F.trim("fare_class_category").alias("fare_class_category"),
    F.col("ridership").try_cast("double").cast("int").alias("ridership"),
    F.col("transfers").try_cast("double").cast("int").alias("transfers"),
    F.col("year").cast("int").alias("year"),
    F.col("month").cast("int").alias("month"),
)

is_metro = F.coalesce(F.col("transit_mode").isin(*MODES), F.lit(False))
is_valid = F.coalesce(
    F.col("transit_date").isNotNull()
    & F.col("transit_hour").between(0, 23)
    & F.col("station_complex_id").isNotNull()
    & F.col("payment_method").isNotNull()
    & F.col("fare_class_category").isNotNull()
    & (F.col("ridership") >= 0)
    & F.col("transfers").isNotNull(),
    F.lit(False),
)

quality = Observation("kvalitet")
clean = (
    typed.observe(
        quality,
        F.count(F.lit(1)).alias("ucitano"),
        F.count(F.when(~is_metro, 1)).alias("nije_metro"),
        F.count(F.when(is_metro & ~is_valid, 1)).alias("neispravno"),
        F.count(F.when(is_metro & is_valid & (F.col("transfers") < 0), 1)).alias("ispravljeno"),
    )
    .where(is_metro & is_valid)
    .withColumn("transfers", F.greatest("transfers", F.lit(0)))
    .dropDuplicates(KEY)
)

rows = write_table(clean, "silver.ridership_clean", partition_by=("year", "month"))
q = quality.get
print(f"Kvalitet: učitano {q['ucitano']}, nije metro {q['nije_metro']}, neispravno {q['neispravno']}, "
      f"duplikata {q['ucitano'] - q['nije_metro'] - q['neispravno'] - rows}, "
      f"ispravljenih negativnih presedanja {q['ispravljeno']}")
if rows == 0:
    raise RuntimeError("Silver ridership_clean je prazna")
spark.stop()
