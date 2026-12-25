"""Podešava Metabase: administratorski nalog, veza sa Citus-om i dve table.

Skripta je idempotentna: postojeća pitanja i table se osvežavaju po nazivu.
Koristi samo standardnu biblioteku i Metabase REST API.
"""

import json
import os
import urllib.error
import urllib.request

URL = os.getenv("METABASE_URL", "http://metabase:3000")
EMAIL, PASSWORD = os.environ["METABASE_ADMIN_EMAIL"], os.environ["METABASE_ADMIN_PASSWORD"]
session_id = None


def api(method: str, path: str, body=None):
    request = urllib.request.Request(
        f"{URL}/api/{path}", method=method,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json",
                 **({"X-Metabase-Session": session_id} if session_id else {})})
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            text = response.read()
            return json.loads(text) if text else None
    except urllib.error.HTTPError as error:
        raise SystemExit(f"{method} {path}: HTTP {error.code} {error.read().decode()[:500]}")


# --- Nalog -------------------------------------------------------------------
properties = api("GET", "session/properties")
if not properties["has-user-setup"]:
    api("POST", "setup", {
        "token": properties["setup-token"],
        "user": {"first_name": "MTA", "last_name": "Admin", "email": EMAIL,
                 "password": PASSWORD, "site_name": "MTA Analytics"},
        "prefs": {"site_name": "MTA Analytics", "site_locale": "en", "allow_tracking": False},
    })
session_id = api("POST", "session", {"username": EMAIL, "password": PASSWORD})["id"]

# --- Izvor podataka: Citus ------------------------------------------------------
DATABASE = "Citus"
details = {"host": "citus-coordinator", "port": 5432, "dbname": os.environ["CITUS_DB"],
           "user": os.environ["CITUS_USER"], "password": os.environ["CITUS_PASSWORD"],
           "schema-filters-type": "inclusion", "schema-filters-patterns": "realtime,marts"}
database = next((d for d in api("GET", "database")["data"] if d["name"] == DATABASE), None)
payload = {"name": DATABASE, "engine": "postgres", "details": details}
if database:
    database_id = database["id"]
    api("PUT", f"database/{database_id}", payload)
else:
    database_id = api("POST", "database", payload)["id"]
api("POST", f"database/{database_id}/sync_schema")

# --- Pitanja ---------------------------------------------------------------------
# Prozor koji se upravo završava: pokriva poslednjih 15 (S2: 30) minuta. Noviji prozori
# su tek počeli i sadrže samo deo podataka.
CURRENT = ("window_end = (SELECT max(window_end) FROM {t} "
           "WHERE window_end <= date_trunc('minute', now()) + interval '1 minute')")


def current(table: str) -> str:
    return CURRENT.format(t=table)


def chart(x, y, **extra):
    return {"graph.dimensions": x if isinstance(x, list) else [x],
            "graph.metrics": y if isinstance(y, list) else [y],
            "graph.show_values": len(y) == 1 if isinstance(y, list) else True, **extra}


S1, S2, S3, S4, S5 = ("realtime.s1_route_delays_15m", "realtime.s2_station_alerts_30m",
                      "realtime.s3_delay_episodes", "realtime.s4_route_eta_changes_15m",
                      "realtime.s5_station_impact_15m")

# (naziv, prikaz, SQL, podešavanja prikaza, (kolona, red, širina, visina))
OPERATIONS = [
    ("Poslednji upis podataka", "scalar",
     f"SELECT to_char(max(updated_at) AT TIME ZONE 'America/New_York', 'DD.MM.YYYY HH24:MI:SS') "
     f"AS \"Poslednji upis (Njujork)\" FROM {S1}", {}, (0, 0, 8, 3)),
    ("Vozova koji kasne, poslednjih 15 min", "scalar",
     f'SELECT coalesce(sum(delayed_trips), 0) AS "Vozova koji kasne" FROM {S1} WHERE {current(S1)}',
     {}, (8, 0, 8, 3)),
    ("Stanica sa aktivnim obaveštenjem, poslednjih 30 min", "scalar",
     f'SELECT count(*) AS "Stanica sa obaveštenjem" FROM {S2} WHERE {current(S2)}',
     {}, (16, 0, 8, 3)),
    ("S5: Stanice gde kašnjenje pogađa najviše putnika (15 min)", "table",
     f'SELECT station_name AS "Stanica", impact_score AS "Uticaj", delayed_trips AS "Vozova kasni", '
     f'round(avg_ridership::numeric) AS "Putnika na sat", '
     f'round((avg_delay_sec / 60)::numeric, 1) AS "Kašnjenje (min)" '
     f"FROM {S5} WHERE {current(S5)} ORDER BY impact_score DESC LIMIT 10", {}, (0, 3, 15, 8)),
    ("S1: Prijavljena kašnjenja po minutu, po liniji (15 min)", "bar",
     f'SELECT route_id AS "Linija", delays_per_min AS "Kašnjenja po minutu" '
     f"FROM {S1} WHERE {current(S1)} ORDER BY delays_per_min DESC LIMIT 15",
     chart("Linija", "Kašnjenja po minutu"), (15, 3, 9, 8)),
    ("S2: Stanice sa najviše aktivnih obaveštenja (30 min)", "row",
     f'SELECT station_name AS "Stanica", active_alerts AS "Aktivnih obaveštenja" '
     f"FROM {S2} WHERE {current(S2)} ORDER BY active_alerts DESC, station_name LIMIT 10",
     chart("Stanica", "Aktivnih obaveštenja"), (0, 11, 12, 8)),
    ("S4: Promene očekivanog dolaska po liniji (15 min)", "bar",
     f'SELECT route_id AS "Linija", eta_changes AS "Promena prognoze" '
     f"FROM {S4} WHERE {current(S4)} ORDER BY eta_changes DESC LIMIT 15",
     chart("Linija", "Promena prognoze"), (12, 11, 12, 8)),
    ("S3: Prosečno trajanje epizode kašnjenja po liniji (24 h)", "bar",
     f'SELECT route_id AS "Linija", round((avg(duration_sec) / 60)::numeric, 1) AS "Prosek (min)" '
     f"FROM {S3} WHERE episode_end >= now() - interval '24 hours' "
     f'GROUP BY route_id ORDER BY 2 DESC',
     chart("Linija", "Prosek (min)"), (0, 19, 12, 8)),
    ("Kašnjenja u poslednja 2 sata", "line",
     f'SELECT window_end AS "Vreme", sum(delayed_trips) AS "Vozova koji kasne" FROM {S1} '
     f"WHERE window_end BETWEEN now() - interval '2 hours' AND now() + interval '1 minute' "
     f"GROUP BY window_end ORDER BY window_end",
     chart("Vreme", "Vozova koji kasne", **{"graph.show_values": False}), (12, 19, 12, 8)),
]

PLANNING = [
    ("B1: Prosečan broj putnika po satu", "line",
     'SELECT hour_label AS "Sat", avg_riders_weekday AS "Radni dan", avg_riders_weekend AS "Vikend" '
     "FROM marts.mart_b01 ORDER BY hour_key",
     chart("Sat", ["Radni dan", "Vikend"], **{"graph.x_axis.scale": "ordinal"}), (0, 0, 14, 8)),
    ("B2: Ukupan broj putnika po opštini", "bar",
     'SELECT borough AS "Opština", total_riders AS "Putnika" FROM marts.mart_b02 ORDER BY borough_rank',
     chart("Opština", "Putnika"), (14, 0, 10, 8)),
    ("B3: Vožnje po tarifnoj kategoriji", "row",
     'SELECT fare_class AS "Tarifa", total_rides AS "Vožnji" FROM marts.mart_b03 ORDER BY fare_rank',
     chart("Tarifa", "Vožnji"), (0, 8, 12, 8)),
    ("B6: Mesečne OMNY i MetroCard vožnje", "bar",
     "SELECT to_char(month_start, 'YYYY-MM') AS \"Mesec\", payment_method AS \"Način plaćanja\", "
     'rides AS "Vožnji" FROM marts.mart_b06 ORDER BY month_start, payment_method',
     chart(["Mesec", "Način plaćanja"], ["Vožnji"], **{"graph.x_axis.scale": "ordinal"}),
     (12, 8, 12, 8)),
    ("B6: Mesečna promena u procentima", "table",
     "SELECT to_char(month_start, 'YYYY-MM') AS \"Mesec\", payment_method AS \"Način plaćanja\", "
     'rides AS "Vožnji", change_pct AS "Promena %", share_pct AS "Udeo %" '
     "FROM marts.mart_b06 WHERE previous_rides IS NOT NULL ORDER BY month_start, payment_method",
     {}, (0, 16, 10, 7)),
    ("B4: Tri najprometnije stanice radnim danima, po opštini", "table",
     'SELECT borough AS "Opština", rank_in_borough AS "Rang", station_name AS "Stanica", '
     'avg_weekday_riders AS "Putnika dnevno" FROM marts.mart_b04 WHERE rank_in_borough <= 3 '
     "ORDER BY borough, rank_in_borough", {}, (10, 16, 14, 7)),
    ("B5: Najveća razlika jutarnjeg i večernjeg špica", "row",
     'SELECT station_name AS "Stanica", avg_morning_peak AS "Jutro 07-10h", '
     'avg_evening_peak AS "Veče 16-19h" FROM marts.mart_b05 ORDER BY difference_rank LIMIT 8',
     chart("Stanica", ["Jutro 07-10h", "Veče 16-19h"]), (0, 23, 12, 9)),
    ("B7: Stanice sa najvećim udelom presedanja", "row",
     'SELECT station_name AS "Stanica", transfer_share_pct AS "Udeo presedanja %" '
     "FROM marts.mart_b07 ORDER BY share_rank LIMIT 12",
     chart("Stanica", "Udeo presedanja %"), (12, 23, 12, 9)),
    ("B8: Najveći rast i pad u poslednjem mesecu", "table",
     'SELECT station_name AS "Stanica", borough AS "Opština", previous_riders_per_day AS "Ranije dnevno", '
     'riders_per_day AS "Sada dnevno", change_pct AS "Promena %" FROM marts.mart_b08 '
     "WHERE month_start = (SELECT max(month_start) FROM marts.mart_b08) "
     "AND (growth_rank <= 5 OR decline_rank <= 5) ORDER BY change_pct DESC", {}, (0, 32, 12, 8)),
    ("B9: Posećenost i pokretni tromesečni prosek", "line",
     "SELECT to_char(month_start, 'YYYY-MM') AS \"Mesec\", riders_per_day AS \"Putnika dnevno\", "
     'moving_avg_3m AS "Tromesečni prosek" FROM marts.mart_b09 '
     "WHERE station_name = {{stanica}} ORDER BY month_start",
     chart("Mesec", ["Putnika dnevno", "Tromesečni prosek"], **{"graph.x_axis.scale": "ordinal"}),
     (12, 32, 12, 8)),
    ("B10: Najveća odstupanja od uobičajene posećenosti", "table",
     'SELECT station_name AS "Stanica", full_date AS "Datum", day_name AS "Dan", hour_key AS "Sat", '
     'riders AS "Putnika", usual_riders AS "Uobičajeno", difference AS "Razlika", z_score AS "z" '
     "FROM marts.mart_b10 ORDER BY anomaly_rank LIMIT 15", {}, (0, 40, 24, 9)),
]

DEFAULT_STATION = "Times Sq-42 St/Port Authority Bus Terminal (1,2,3,7,A,C,E,N,Q,R,W,S)"
STATION_LIST = ("Lista stanica", "table",
                "SELECT DISTINCT station_name FROM marts.mart_b09 ORDER BY station_name", {}, None)


def ensure_collection(name: str) -> int:
    found = next((c for c in api("GET", "collection")
                  if c["name"] == name and not c.get("archived")), None)
    return found["id"] if found else api("POST", "collection", {"name": name})["id"]


def ensure_card(existing: dict, collection_id: int, spec) -> int:
    name, display, sql, settings, _ = spec
    native = {"query": sql}
    if "{{stanica}}" in sql:
        native["template-tags"] = {"stanica": {
            "id": "stanica", "name": "stanica", "display-name": "Stanica", "type": "text",
            "required": True, "default": DEFAULT_STATION}}
    body = {"name": name, "display": display, "collection_id": collection_id,
            "visualization_settings": settings,
            "dataset_query": {"type": "native", "database": database_id, "native": native}}
    if name in existing:
        api("PUT", f"card/{existing[name]}", body)
        return existing[name]
    return api("POST", "card", body)["id"]


def build_dashboard(collection: str, title: str, description: str, specs, station_filter=False) -> None:
    collection_id = ensure_collection(collection)
    items = api("GET", f"collection/{collection_id}/items?limit=200")["data"]
    cards = {i["name"]: i["id"] for i in items if i["model"] == "card"}
    dashboards = {i["name"]: i["id"] for i in items if i["model"] == "dashboard"}

    parameters = []
    if station_filter:
        list_id = ensure_card(cards, collection_id, STATION_LIST)
        parameters = [{
            "id": "stanica", "slug": "stanica", "name": "Stanica (B9)", "type": "string/=",
            "sectionId": "string", "isMultiSelect": False, "default": [DEFAULT_STATION],
            "values_query_type": "search", "values_source_type": "card",
            "values_source_config": {"card_id": list_id, "value_field":
                                     ["field", "station_name", {"base-type": "type/Text"}]}}]

    dashcards = []
    for number, spec in enumerate(specs, start=1):
        card_id = ensure_card(cards, collection_id, spec)
        col, row, width, height = spec[4]
        mapping = [{"parameter_id": "stanica", "card_id": card_id,
                    "target": ["variable", ["template-tag", "stanica"]]}] if "{{stanica}}" in spec[2] else []
        dashcards.append({"id": -number, "card_id": card_id, "col": col, "row": row,
                          "size_x": width, "size_y": height, "parameter_mappings": mapping,
                          "visualization_settings": {}})

    dashboard_id = dashboards.get(title) or api(
        "POST", "dashboard", {"name": title, "collection_id": collection_id})["id"]
    api("PUT", f"dashboard/{dashboard_id}", {
        "name": title, "description": description, "width": "full",
        "parameters": parameters, "dashcards": dashcards})
    print(f"{title}: /dashboard/{dashboard_id} ({len(dashcards)} prikaza)")


build_dashboard("Operativni nadzor", "Operativna tabla (S1-S5)",
                "Stanje saobraćaja u poslednjih 15-30 minuta. Automatsko osvežavanje: #refresh=60 u adresi.",
                OPERATIONS)
build_dashboard("Planiranje", "Planerska tabla (B1-B10)",
                "Istorijska posećenost metroa. Podaci se osvežavaju posle svakog batch_pipeline izvršavanja.",
                PLANNING, station_filter=True)
