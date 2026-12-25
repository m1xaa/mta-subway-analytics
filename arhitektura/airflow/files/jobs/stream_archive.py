"""stream_archive: trajna arhiva toka u Bronze zoni (gtfs_rt/<tema>/dt=/hour=).

Na 5 minuta upisuje sirove JSON poruke, tačno jednom (file sink + checkpoint).
"""

from pyspark.sql import functions as F

from common import BRONZE, session
from stream_common import CHECKPOINTS, read_topic

spark = session("mta_stream_archive", hive=False)

for topic, folder in (("mta.trip_updates", "trip_updates"), ("mta.alerts", "alerts")):
    (
        read_topic(spark, topic, starting="earliest")
        .select(
            F.col("value").cast("string").alias("value"),
            F.date_format("timestamp", "yyyy-MM-dd").alias("dt"),
            F.date_format("timestamp", "HH").alias("hour"),
        )
        .coalesce(1)                       # jedan fajl po upisu, umesto po Kafka particiji
        .writeStream.queryName(f"archive_{folder}")
        .format("text")
        .option("path", f"{BRONZE}/gtfs_rt/{folder}")
        .option("checkpointLocation", f"{CHECKPOINTS}/stream_archive/{folder}")
        .option("compression", "gzip")
        .partitionBy("dt", "hour")
        .trigger(processingTime="5 minutes")
        .start()
    )

spark.streams.awaitAnyTermination()
