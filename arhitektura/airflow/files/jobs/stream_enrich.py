"""stream_enrich: mta.trip_updates -> mta.stop_events.

Za svaku vožnju se u stanju čuva prva i poslednja prognoza dolaska po stanici.
Iz njih se izvodi kašnjenje (poslednja - prva prognoza) i promena prognoze, a zatim
se događaj spaja sa stanicom (stream-static join sa Silver tabelom stop_complex_map).
Polje arrival_delay koristi se tamo gde ga izvor popunjava (linija L).
"""

from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout

from common import session
from stream_common import CHECKPOINTS, KAFKA, TRIGGER, base_stop_id, load_static, read_topic

EVENT_SCHEMA = ("trip_id string, route_id string, stop_id string, event_time long, "
                "arrival_time long, delay_sec int, eta_change_sec int")

spark = session("mta_stream_enrich", hive=False)


def track_predictions(key, batches, state):
    """Poredi nove prognoze vožnje sa zapamćenim i vraća događaje po stanici."""
    import json

    import pandas as pd

    _, trip_id, route_id = key
    if state.hasTimedOut:          # vožnja sat vremena nema izmena: završena je
        state.remove()
        return

    known = json.loads(state.get[0]) if state.exists else {}   # stop_id -> [prva, poslednja]
    messages = pd.concat(list(batches)).sort_values("feed_timestamp")
    events = []
    for feed_timestamp, updates in zip(messages["feed_timestamp"], messages["updates"]):
        current = {}
        for update in json.loads(updates or "[]"):
            stop_id = update.get("stop_id")
            arrival = update.get("arrival_time") or update.get("departure_time")
            if not stop_id or not arrival:
                continue
            first, last = known.get(stop_id, (arrival, None))
            change = 0 if last is None else arrival - last
            reported = update.get("arrival_delay")
            delay = arrival - first if reported is None else reported
            if change or (last is None and delay):
                events.append((trip_id, route_id, stop_id, int(feed_timestamp),
                               int(arrival), int(delay), int(change)))
            current[stop_id] = (first, arrival)
        known = current            # prođene stanice nestaju iz poruke, pa i iz stanja

    state.update((json.dumps(known),))
    state.setTimeoutDuration(60 * 60 * 1000)
    if events:
        yield pd.DataFrame(events, columns=["trip_id", "route_id", "stop_id", "event_time",
                                            "arrival_time", "delay_sec", "eta_change_sec"])


value = F.col("value").cast("string")
trips = read_topic(spark, "mta.trip_updates", max_offsets=20_000).select(
    F.get_json_object(value, "$.start_date").alias("start_date"),
    F.get_json_object(value, "$.trip_id").alias("trip_id"),
    F.get_json_object(value, "$.route_id").alias("route_id"),
    F.get_json_object(value, "$.feed_timestamp").cast("long").alias("feed_timestamp"),
    F.get_json_object(value, "$.stop_time_updates").alias("updates"),
).where("trip_id IS NOT NULL AND route_id <> '' AND feed_timestamp IS NOT NULL")

events = trips.groupBy("start_date", "trip_id", "route_id").applyInPandasWithState(
    track_predictions,
    outputStructType=EVENT_SCHEMA,
    stateStructType="predictions string",
    outputMode="append",
    timeoutConf=GroupStateTimeout.ProcessingTimeTimeout,
)

stations = load_static(spark, "silver.stop_complex_map",
                       ["stop_id", "station_complex_id", "station_name", "borough"])
enriched = (
    events.withColumn("direction", F.regexp_extract("stop_id", "([NS])$", 1))
    .withColumn("stop_id", base_stop_id("stop_id"))
    .join(stations, "stop_id", "left")
)

(
    enriched.select(F.col("route_id").alias("key"), F.to_json(F.struct("*")).alias("value"))
    .writeStream.queryName("stream_enrich")
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("kafka.compression.type", "zstd")
    .option("topic", "mta.stop_events")
    .option("checkpointLocation", f"{CHECKPOINTS}/stream_enrich")
    .outputMode("append")
    .trigger(processingTime=TRIGGER)
    .start()
)
spark.streams.awaitAnyTermination()
