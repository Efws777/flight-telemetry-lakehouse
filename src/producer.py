import json
import random
import time
import urllib.error
import urllib.request
from pathlib import Path

from confluent_kafka import Producer

#Config Constants
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-events"
OPENSKY_URL = (
    "https://opensky-network.org/api/states/all"
    "?lamin=34.0&lomin=-82.0&lamax=37.0&lomax=-76.0"
)
POLL_SECONDS = 30          # 1 credit/call -> ~120 credits/hr (cap is 400/day anon)
POISON_PILL_RATE = 0.05    # 5% bad payloads for DLQ testing (bump to 0.2 to force one)
SAMPLE_FILE = Path(__file__).resolve().parent.parent / "data" / "sample_states.json"
USE_SAMPLE_FILE = False     # Flip to False once offline testing works


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}")
        return

    key = msg.key().decode("utf-8") if msg.key() else "None"
    print(f"[OK] key={key} -> {msg.topic()}[{msg.partition()}] @ offset {msg.offset()}")


def load_sample(path: Path) -> tuple[int | None, list]:
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    return data.get("time"), data.get("states") or []


def fetch_from_opensky(url: str) -> tuple[int | None, list]:
    req = urllib.request.Request(
        url, headers={"User-Agent": "flight-telemetry-lakehouse/0.1"}
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        return data.get("time"), data.get("states") or []
    except urllib.error.HTTPError as e:
        if e.code == 429:
            raw_retry = e.headers.get("X-Rate-Limit-Retry-After-Seconds") if e.headers else None
            try:
                retry_after = int(raw_retry)
            except (TypeError, ValueError):
                retry_after = 60
            print(f"[WARN] Rate limited (429). Sleeping {retry_after}s...")
            time.sleep(retry_after)
        else:
            print(f"[ERROR] OpenSky HTTP {e.code}: {e.reason}")
        return None, []
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
        print(f"[ERROR] Fetch failed: {e}")
        return None, []


def state_to_dict(row: list, snapshot_time: int | None) -> dict:
    return {
        "snapshot_time": snapshot_time,
        "icao24": row[0],
        "callsign": row[1],         # keep raw trailing spaces for consumer.py to trim
        "origin_country": row[2],
        "time_position": row[3],
        "last_contact": row[4],
        "longitude": row[5],
        "latitude": row[6],
        "baro_altitude": row[7],
        "on_ground": row[8],
        "velocity": row[9],
        "true_track": row[10],
        "vertical_rate": row[11],
        "sensors": row[12],
        "geo_altitude": row[13],
        "squawk": row[14],
        "spi": row[15],
        "position_source": row[16],
        "category": row[17] if len(row) > 17 else None,
    }


def maybe_inject_poison_pill(event: dict) -> str:
    roll = random.random()
    if roll < POISON_PILL_RATE / 2:
        return "{bad json"  # fails JSON parsing in consumer.py
    if roll < POISON_PILL_RATE:
        corrupted = dict(event)
        corrupted["latitude"] = 999.0  # valid JSON, fails coordinate bounds check
        return json.dumps(corrupted)
    return json.dumps(event)


def main() -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    try:
        while True:
            if USE_SAMPLE_FILE:
                snapshot_time, states = load_sample(SAMPLE_FILE)
            else:
                snapshot_time, states = fetch_from_opensky(OPENSKY_URL)

            if not states:
                print("[INFO] No aircraft returned; skipping cycle.")
            else:
                sent = 0
                for row in states:
                    if not row or len(row) < 17 or not row[0]:
                        continue  # skip truncated row or missing partition key

                    event = state_to_dict(row, snapshot_time)
                    key = str(event["icao24"]).encode("utf-8")
                    value = maybe_inject_poison_pill(event).encode("utf-8")

                    try:
                        producer.produce(
                            topic=TOPIC,
                            key=key,
                            value=value,
                            callback=delivery_report,
                        )
                    except BufferError:
                        producer.poll(1.0)
                        producer.produce(
                            topic=TOPIC,
                            key=key,
                            value=value,
                            callback=delivery_report,
                        )

                    sent += 1
                    producer.poll(0)

                print(f"[INFO] Queued {sent} aircraft states (snapshot_time={snapshot_time}).")

            if USE_SAMPLE_FILE:
                break

            time.sleep(POLL_SECONDS)
    except KeyboardInterrupt:
        print("\n[INFO] Shutting down producer...")
    finally:
        remaining = producer.flush(timeout=10)
        print(f"[INFO] Flush complete ({remaining} message(s) still queued).")


if __name__ == "__main__":
    main()
    