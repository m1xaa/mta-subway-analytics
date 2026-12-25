"""Silver -> Gold dimenzije: dim_station, dim_date, dim_hour, dim_fare_class, dim_payment_method."""

from pyspark.sql import functions as F

from common import JUTARNJI_SPIC, VECERNJI_SPIC, session, write_table

spark = session("mta_silver_to_gold_dimensions")

# --- dim_station: jedinstven izvor podataka o stanicama za oba toka ---
write_table(
    spark.table("silver.station").select(
        F.col("station_complex_id").alias("station_key"),
        "station_name", "borough", "routes", "structure_type", "is_accessible", "latitude", "longitude",
    ).orderBy("station_key").coalesce(1),
    "gold.dim_station",
)

# --- dim_hour: sat i deo dana ---
hour = F.col("hour_key")
write_table(
    spark.range(24).select(F.col("id").cast("int").alias("hour_key"))
    .withColumn("hour_label", F.format_string("%02d:00", hour))
    .withColumn("day_part",
                F.when(hour.isin(*JUTARNJI_SPIC), "jutarnji špic")
                .when(hour.isin(*VECERNJI_SPIC), "večernji špic")
                .otherwise("van špica"))
    .withColumn("is_peak", hour.isin(*JUTARNJI_SPIC, *VECERNJI_SPIC))
    .coalesce(1),
    "gold.dim_hour",
)

if not spark.catalog.tableExists("silver.ridership_clean"):
    # Prvo osvežavanje stanica ide pre učitavanja istorije.
    print("silver.ridership_clean još ne postoji: ostale dimenzije pravi batch_pipeline")
    spark.stop()
    raise SystemExit(0)

ridership = spark.table("silver.ridership_clean")

# --- dim_date: svi dani u opsegu učitanih podataka ---
DAYS = ["ponedeljak", "utorak", "sreda", "četvrtak", "petak", "subota", "nedelja"]
date = F.col("full_date")
write_table(
    ridership.agg(F.min("transit_date").alias("od"), F.max("transit_date").alias("do"))
    .select(F.explode(F.sequence("od", "do")).alias("full_date"))
    .select(
        F.date_format(date, "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year(date).alias("year"),
        F.month(date).alias("month"),
        F.trunc(date, "month").alias("month_start"),
        (F.weekday(date) + 1).alias("day_of_week"),   # 1 = ponedeljak, 7 = nedelja
        F.element_at(F.array(*[F.lit(d) for d in DAYS]), F.weekday(date) + 1).alias("day_name"),
        (F.weekday(date) >= 5).alias("is_weekend"),
    ).coalesce(1),
    "gold.dim_date",
)


def small_dimension(source_column: str, table: str, key: str, name: str) -> None:
    """Dimenzija sa surogatnim ključem. Postojeći ključevi se ne menjaju, jer ih
    koristi činjenična tabela; nove vrednosti dobijaju sledeći slobodan broj."""
    keys = {}
    if spark.catalog.tableExists(table):
        keys = {r[name]: r[key] for r in spark.table(table).collect()}
    values = sorted(r[0] for r in ridership.select(source_column).distinct().collect())
    for value in values:
        if value not in keys:
            keys[value] = max(keys.values(), default=0) + 1
    rows = sorted((k, v) for v, k in keys.items())
    write_table(spark.createDataFrame(rows, f"{key} int, {name} string").coalesce(1), table)


small_dimension("payment_method", "gold.dim_payment_method", "payment_method_key", "payment_method")
small_dimension("fare_class_category", "gold.dim_fare_class", "fare_class_key", "fare_class")
spark.stop()
