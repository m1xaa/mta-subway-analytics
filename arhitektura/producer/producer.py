"""GTFS-Realtime producer.

Na svakih POLL_INTERVAL sekundi čita osam MTA feedova sa prognozama dolaska
(trip updates) i feed servisnih obaveštenja, dekodira protobuf u JSON i u Kafku
šalje samo vožnje čije su se prognoze promenile od prethodnog čitanja.
Aktivna obaveštenja se šalju pri svakoj izmeni i ponovo na ALERT_REFRESH_SEC,
kako bi prozori u stream obradi uvek videli trenutno aktivna obaveštenja.
Poruke koje nije moguće dekodirati idu u temu mta.dlq.
"""

import base64
import hashlib
import json
import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import Producer
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

BASE_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"
TRIP_FEEDS = {
    "1234567S": "nyct%2Fgtfs",
    "ACE": "nyct%2Fgtfs-ace",
    "BDFM": "nyct%2Fgtfs-bdfm",
    "G": "nyct%2Fgtfs-g",
    "JZ": "nyct%2Fgtfs-jz",
    "NQRW": "nyct%2Fgtfs-nqrw",
    "L": "nyct%2Fgtfs-l",
    "SIR": "nyct%2Fgtfs-si",
}
ALERTS_FEED = "camsys%2Fsubway-alerts"

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "broker1:9092,broker2:9092")
TOPIC_TRIPS = os.getenv("TOPIC_TRIP_UPDATES", "mta.trip_updates")
TOPIC_ALERTS = os.getenv("TOPIC_ALERTS", "mta.alerts")
TOPIC_DLQ = os.getenv("TOPIC_DLQ", "mta.dlq")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SEC", "30"))
ALERT_REFRESH_SEC = int(os.getenv("ALERT_REFRESH_SEC", "300"))
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT_SEC", "15"))
CACHE_TTL_CYCLES = 20  # vožnja koja se ne pojavi 20 ciklusa briše se iz keša
HEARTBEAT = Path("/tmp/heartbeat")

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("gtfs-rt-producer")

running = True


def _stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def text_of(translated) -> str | None:
    """Vraća engleski prevod (ili prvi dostupni) iz TranslatedString polja."""
    if not translated.translation:
        return None
    for t in translated.translation:
        if t.language in ("en", ""):
            return t.text
    return translated.translation[0].text


def fetch(session: requests.Session, path: str) -> bytes:
    resp = session.get(BASE_URL + path, timeout=HTTP_TIMEOUT)
    resp.raise_for_status()
    return resp.content


def decode(payload: bytes) -> gtfs_realtime_pb2.FeedMessage:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(payload)
    return feed


def send_dlq(producer: Producer, feed_name: str, payload: bytes, error: str) -> None:
    record = {
        "feed": feed_name,
        "error": error,
        "size_bytes": len(payload),
        "payload_b64": base64.b64encode(payload[:200_000]).decode("ascii"),
        "produced_at": now_iso(),
    }
    producer.produce(TOPIC_DLQ, key=feed_name, value=json.dumps(record))


def trip_record(feed_name: str, feed_ts: int, entity) -> dict:
    tu = entity.trip_update
    stops = []
    for stu in tu.stop_time_update:
        stops.append({
            "stop_id": stu.stop_id,
            "arrival_time": (stu.arrival.time or None) if stu.HasField("arrival") else None,
            "arrival_delay": stu.arrival.delay
            if stu.HasField("arrival") and stu.arrival.HasField("delay") else None,
            "departure_time": (stu.departure.time or None) if stu.HasField("departure") else None,
        })
    return {
        "feed": feed_name,
        "feed_timestamp": feed_ts,
        "entity_id": entity.id,
        "trip_id": tu.trip.trip_id,
        "route_id": tu.trip.route_id,
        "start_date": tu.trip.start_date,
        "trip_timestamp": tu.timestamp or None,
        "stop_time_updates": stops,
        "produced_at": now_iso(),
    }


def alert_record(feed_ts: int, entity) -> dict:
    a = entity.alert
    return {
        "alert_id": entity.id,
        "feed_timestamp": feed_ts,
        "active_period": [
            {"start": p.start or None, "end": p.end or None} for p in a.active_period
        ],
        "informed_entity": [
            {
                "agency_id": ie.agency_id or None,
                "route_id": ie.route_id or None,
                "stop_id": ie.stop_id or None,
            }
            for ie in a.informed_entity
        ],
        "cause": gtfs_realtime_pb2.Alert.Cause.Name(a.cause),
        "effect": gtfs_realtime_pb2.Alert.Effect.Name(a.effect),
        "header_text": text_of(a.header_text),
        "description_text": text_of(a.description_text),
        "produced_at": now_iso(),
    }


def signature(record: dict, keys: tuple[str, ...]) -> str:
    body = json.dumps({k: record[k] for k in keys}, sort_keys=True)
    return hashlib.sha1(body.encode()).hexdigest()


def main() -> None:
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "client.id": "gtfs-rt-producer",
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 200,
    })
    session = requests.Session()
    session.headers["User-Agent"] = "mta-gtfs-rt-producer/1.0"

    trip_cache: dict[tuple[str, str], tuple[str, int]] = {}
    alert_cache: dict[str, tuple[str, float]] = {}
    cycle = 0
    log.info("Producer pokrenut: bootstrap=%s, interval=%ss", BOOTSTRAP, POLL_INTERVAL)

    while running:
        started = time.monotonic()
        cycle += 1
        sent_trips = sent_alerts = errors = 0

        for feed_name, path in TRIP_FEEDS.items():
            try:
                payload = fetch(session, path)
            except requests.RequestException as exc:
                errors += 1
                log.warning("Feed %s nije dostupan: %s", feed_name, exc)
                continue
            try:
                feed = decode(payload)
            except DecodeError as exc:
                errors += 1
                send_dlq(producer, feed_name, payload, f"DecodeError: {exc}")
                continue

            feed_ts = feed.header.timestamp
            for entity in feed.entity:
                if not entity.HasField("trip_update"):
                    continue
                rec = trip_record(feed_name, feed_ts, entity)
                key = (rec["start_date"], rec["trip_id"])
                sig = signature(rec, ("route_id", "stop_time_updates"))
                cached = trip_cache.get(key)
                trip_cache[key] = (sig, cycle)
                if cached and cached[0] == sig:
                    continue
                producer.produce(TOPIC_TRIPS, key=rec["route_id"] or feed_name,
                                 value=json.dumps(rec))
                sent_trips += 1
            producer.poll(0)

        try:
            payload = fetch(session, ALERTS_FEED)
            feed = decode(payload)
            feed_ts = feed.header.timestamp
            now = time.time()
            for entity in feed.entity:
                if not entity.HasField("alert"):
                    continue
                rec = alert_record(feed_ts, entity)
                sig = signature(rec, ("active_period", "informed_entity", "cause",
                                      "effect", "header_text", "description_text"))
                cached = alert_cache.get(entity.id)
                if cached and cached[0] == sig and now - cached[1] < ALERT_REFRESH_SEC:
                    continue
                alert_cache[entity.id] = (sig, now)
                producer.produce(TOPIC_ALERTS, key=entity.id, value=json.dumps(rec))
                sent_alerts += 1
            active_ids = {e.id for e in feed.entity}
            for alert_id in list(alert_cache):
                if alert_id not in active_ids:
                    del alert_cache[alert_id]
        except requests.RequestException as exc:
            errors += 1
            log.warning("Feed obaveštenja nije dostupan: %s", exc)
        except DecodeError as exc:
            errors += 1
            send_dlq(producer, "alerts", payload, f"DecodeError: {exc}")

        for key in [k for k, (_, seen) in trip_cache.items() if cycle - seen > CACHE_TTL_CYCLES]:
            del trip_cache[key]

        producer.flush(10)
        HEARTBEAT.touch()
        log.info("Ciklus %d: poslato %d vožnji, %d obaveštenja, grešaka %d (%.1fs)",
                 cycle, sent_trips, sent_alerts, errors, time.monotonic() - started)

        remaining = POLL_INTERVAL - (time.monotonic() - started)
        while running and remaining > 0:
            time.sleep(min(1.0, remaining))
            remaining -= 1.0

    producer.flush(10)
    log.info("Producer zaustavljen.")


if __name__ == "__main__":
    main()
