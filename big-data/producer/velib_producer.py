"""
Producteur Kafka : interroge le flux GBFS de Vélib' chaque minute (topic `stations`)
et l'API Open-Meteo toutes les 10 minutes (topic `weather`).

Un message = l'état d'UNE station à UN instant (clé Kafka = station_id).
"""
import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

BASE = "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole"
STATUS_URL = f"{BASE}/station_status.json"
INFO_URL = f"{BASE}/station_information.json"
WEATHER_URL = (
    "https://api.open-meteo.com/v1/forecast"
    "?latitude=48.8566&longitude=2.3522"
    "&current=temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,weather_code"
)

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))
WEATHER_POLL_SECONDS = int(os.getenv("WEATHER_POLL_SECONDS", "600"))
INFO_REFRESH_SECONDS = 3600  # les infos statiques (nom, capacité) changent rarement


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def get_json(url: str):
    r = requests.get(url, timeout=20)
    r.raise_for_status()
    return r.json()


def make_producer() -> KafkaProducer:
    while True:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
        except Exception as e:  # Kafka pas encore prêt
            print(f"[producer] Kafka indisponible ({e}), nouvel essai dans 5 s", flush=True)
            time.sleep(5)


def load_station_info() -> dict:
    data = get_json(INFO_URL)["data"]["stations"]
    return {str(s["station_id"]): s for s in data}


def build_messages(status_list: list, info: dict, ts: str) -> list:
    msgs = []
    for s in status_list:
        sid = str(s["station_id"])
        meta = info.get(sid, {})
        types = {}
        for t in s.get("num_bikes_available_types", []):
            types.update(t)
        msgs.append(
            {
                "station_id": sid,
                "station_code": s.get("stationCode"),
                "name": meta.get("name"),
                "lat": meta.get("lat"),
                "lon": meta.get("lon"),
                "capacity": meta.get("capacity"),
                "num_bikes_available": s.get("num_bikes_available"),
                "num_docks_available": s.get("num_docks_available"),
                "mechanical": types.get("mechanical"),
                "ebike": types.get("ebike"),
                "is_renting": s.get("is_renting"),
                "is_returning": s.get("is_returning"),
                "last_reported": s.get("last_reported"),
                "ingest_ts": ts,
            }
        )
    return msgs


def main():
    producer = make_producer()
    info, info_loaded_at = {}, 0.0
    last_weather = 0.0
    print(f"[producer] démarré, Kafka={BOOTSTRAP}", flush=True)

    while True:
        loop_start = time.time()
        ts = now_iso()
        try:
            if not info or loop_start - info_loaded_at > INFO_REFRESH_SECONDS:
                info = load_station_info()
                info_loaded_at = loop_start
                print(f"[producer] {len(info)} stations (infos statiques)", flush=True)

            status = get_json(STATUS_URL)["data"]["stations"]
            msgs = build_messages(status, info, ts)
            for m in msgs:
                producer.send("stations", key=m["station_id"], value=m)
            print(f"[producer] {ts} -> {len(msgs)} messages dans `stations`", flush=True)

            if loop_start - last_weather > WEATHER_POLL_SECONDS:
                cur = get_json(WEATHER_URL)["current"]
                weather = {
                    "observed_at": cur.get("time"),
                    "temperature_c": cur.get("temperature_2m"),
                    "humidity_pct": cur.get("relative_humidity_2m"),
                    "precipitation_mm": cur.get("precipitation"),
                    "wind_kmh": cur.get("wind_speed_10m"),
                    "weather_code": cur.get("weather_code"),
                    "ingest_ts": ts,
                }
                producer.send("weather", key="paris", value=weather)
                last_weather = loop_start
                print(f"[producer] météo -> {weather}", flush=True)

            producer.flush()
        except Exception as e:
            # On ne s'arrête jamais : un trou de collecte = données perdues pour toujours.
            print(f"[producer] ERREUR: {e}", flush=True)

        time.sleep(max(1, POLL_SECONDS - (time.time() - loop_start)))


if __name__ == "__main__":
    main()
