"""stream_queries: pitanja S1-S5 nad mta.stop_events i mta.alerts -> Citus (šema realtime).

Svako pitanje je zaseban upit sa svojim checkpoint-om. S1, S2, S4 i S5 koriste
klizne prozore (korak 1 minut), a S3 session prozor.
"""

from pyspark.sql import functions as F

from common import session, table_path
from stream_common import (CHECKPOINTS, DELAY_SEC, ETA_CHANGE_SEC, MAX_DELAY_SEC, TRIGGER,
                           WATERMARK, base_stop_id, load_static, parse_json, read_topic, upsert)

EVENT_SCHEMA = ("trip_id string, route_id string, stop_id string, station_complex_id int, "
                "station_name string, borough string, event_time long, delay_sec int, "
                "eta_change_sec int")
ALERT_SCHEMA = ("alert_id string, feed_timestamp long, "
                "active_period array<struct<start: long, `end`: long>>, "
                "informed_entity array<struct<route_id: string, stop_id: string>>")

spark = session("mta_stream_queries", hive=False)


def stop_events():
    """Obogaćen tok. Bez checkpoint-a se čita cela tema, pa se rezultati za poslednja
    3 dana mogu ponovo izračunati brisanjem checkpoint-a jednog upita."""
    return (
        parse_json(read_topic(spark, "mta.stop_events", starting="earliest"), EVENT_SCHEMA)
        .withColumn("ts", F.timestamp_seconds("event_time"))
        .withWatermark("ts", WATERMARK)
    )


def delayed_events():
    return stop_events().where(F.col("delay_sec").between(DELAY_SEC, MAX_DELAY_SEC))


def start(result, name: str, write, mode: str = "update") -> None:
    (
        result.writeStream.queryName(name)
        .foreachBatch(write)
        .option("checkpointLocation", f"{CHECKPOINTS}/stream_queries/{name}")
        .outputMode(mode)
        .trigger(processingTime=TRIGGER)
        .start()
    )


WINDOW = [F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end")]

# --- S1: linije sa najvećim prosečnim brojem prijavljenih kašnjenja, poslednjih 15 min ---
s1 = (
    delayed_events()
    .groupBy(F.window("ts", "15 minutes", "1 minute").alias("w"), "route_id")
    .agg(F.count("*").cast("int").alias("delayed_events"),
         F.size(F.collect_set("trip_id")).alias("delayed_trips"),
         F.avg("delay_sec").alias("avg_delay_sec"),
         F.max("delay_sec").cast("double").alias("max_delay_sec"))
    .select("route_id", *WINDOW, "delayed_events",
            F.round(F.col("delayed_events") / 15, 2).alias("delays_per_min"),
            "delayed_trips", "avg_delay_sec", "max_delay_sec")
)
start(s1, "s1", lambda batch, _: upsert(
    batch, "realtime.s1_route_delays_15m", ["route_id", "window_start"]))

# --- S2: stanice sa najviše aktivnih servisnih obaveštenja, poslednjih 30 min ---
# Stream-static join sa stanicama. Planirani radovi koji još nisu počeli se ne broje.
stations = load_static(spark, "silver.stop_complex_map",
                       ["stop_id", "station_complex_id", "station_name", "borough"])
is_active = F.expr("""
    active_period IS NULL OR size(active_period) = 0 OR exists(active_period, p ->
        coalesce(p.start, 0) <= feed_timestamp AND (p.`end` IS NULL OR p.`end` > feed_timestamp))
""")
s2 = (
    parse_json(read_topic(spark, "mta.alerts"), ALERT_SCHEMA)
    .withColumn("ts", F.timestamp_seconds("feed_timestamp"))
    .withWatermark("ts", WATERMARK)
    .where(is_active)
    .select("ts", "alert_id", F.explode("informed_entity.stop_id").alias("stop_id"))
    .where("stop_id IS NOT NULL")
    .withColumn("stop_id", base_stop_id("stop_id"))
    .join(stations, "stop_id")
    .groupBy(F.window("ts", "30 minutes", "1 minute").alias("w"),
             "station_complex_id", "station_name", "borough")
    .agg(F.size(F.collect_set("alert_id")).alias("active_alerts"))
    .select(F.col("station_complex_id").alias("complex_id"), *WINDOW,
            "station_name", "borough", "active_alerts")
)
start(s2, "s2", lambda batch, _: upsert(
    batch, "realtime.s2_station_alerts_30m", ["complex_id", "window_start"]))

# --- S3: trajanje epizoda kašnjenja po liniji ---
# Epizoda je period u kom jedan voz neprekidno kasni; završava se kad 5 minuta nema
# novog kašnjenja. Session prozor ne podržava update režim, pa se upisuje kad se zatvori.
s3 = (
    delayed_events()
    .groupBy(F.session_window("ts", "5 minutes").alias("w"), "route_id", "trip_id")
    .agg(F.min("ts").alias("episode_start"), F.max("ts").alias("episode_end"),
         F.count("*").cast("int").alias("delayed_events"),
         F.max("delay_sec").cast("double").alias("max_delay_sec"))
    .select("route_id", "trip_id", "episode_start", "episode_end",
            (F.unix_timestamp("episode_end") - F.unix_timestamp("episode_start"))
            .cast("double").alias("duration_sec"),
            "delayed_events", "max_delay_sec")
    .where("duration_sec > 0")
)
start(s3, "s3", lambda batch, _: upsert(
    batch, "realtime.s3_delay_episodes", ["route_id", "trip_id", "episode_start"]), mode="append")

# --- S4: linije sa najviše promena očekivanog vremena dolaska, poslednjih 15 min ---
s4 = (
    stop_events().where(F.abs("eta_change_sec") >= ETA_CHANGE_SEC)
    .groupBy(F.window("ts", "15 minutes", "1 minute").alias("w"), "route_id")
    .agg(F.count("*").cast("int").alias("eta_changes"),
         F.size(F.collect_set("trip_id")).alias("trips"),
         F.avg(F.abs("eta_change_sec")).alias("avg_change_sec"))
    .select("route_id", *WINDOW, "eta_changes", "trips", "avg_change_sec")
)
start(s4, "s4", lambda batch, _: upsert(
    batch, "realtime.s4_route_eta_changes_15m", ["route_id", "window_start"]))

# --- S5: stanice sa najviše kašnjenja, ponderisano uobičajenom posećenošću ---
s5 = (
    delayed_events().where("station_complex_id IS NOT NULL")
    .groupBy(F.window("ts", "15 minutes", "1 minute").alias("w"),
             "station_complex_id", "station_name", "borough")
    .agg(F.count("*").cast("int").alias("delayed_events"),
         F.size(F.collect_set("trip_id")).alias("delayed_trips"),
         F.avg("delay_sec").alias("avg_delay_sec"))
    .select(F.col("station_complex_id").alias("complex_id"), *WINDOW,
            "station_name", "borough", "delayed_events", "delayed_trips", "avg_delay_sec")
)


def write_s5(batch, _):
    """Spajanje toka sa istorijom: broj vozova koji kasne × uobičajen broj putnika na
    toj stanici za isti dan u nedelji i sat (Gold tabela avg_station_hour)."""
    usual = batch.sparkSession.read.parquet(table_path("gold.avg_station_hour")).select(
        F.col("station_key").alias("complex_id"), "day_of_week", "hour_key", "avg_ridership")
    moment = F.col("window_end") - F.expr("INTERVAL 1 SECOND")
    result = (
        batch.withColumn("day_of_week", F.weekday(moment) + 1)
        .withColumn("hour_key", F.hour(moment))
        .join(F.broadcast(usual), ["complex_id", "day_of_week", "hour_key"], "left")
        .drop("day_of_week", "hour_key")
        .fillna(0.0, subset=["avg_ridership"])
        .withColumn("impact_score", F.round(F.col("delayed_trips") * F.col("avg_ridership")))
    )
    upsert(result, "realtime.s5_station_impact_15m", ["complex_id", "window_start"])


start(s5, "s5", write_s5)

spark.streams.awaitAnyTermination()
