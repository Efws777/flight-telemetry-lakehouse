import json
import math
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError, Producer

BOOTSTRAP_SERVERS = "localhost:9092"
SOURCE_TOPIC = "raw-events"
DLQ_TOPIC = "raw-events-dlq"
GROUP_ID = "flight-validator"


def validate_and_clean(raw_value: bytes | None) -> tuple[dict | None, str | None]:
    if raw_value is None:
        return None, "null_payload"

    try:
        text = raw_value.decode("utf-8")
    except UnicodeDecodeError:
        return None, "invalid_utf8"

    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return None, "invalid_json"

    if not isinstance(payload, dict):
        return None, "expected_json_object"

    icao24 = payload.get("icao24")
    if not isinstance(icao24, str) or not icao24.strip():
        return None, "missing_icao24"

    lat = payload.get("latitude")
    if lat is not None:
        if (
            isinstance(lat, bool)
            or not isinstance(lat, (int, float))
            or not math.isfinite(lat)
            or not (-90.0 <= lat <= 90.0)
        ):
            return None, f"invalid_latitude:{lat}"

    lon = payload.get("longitude")
    if lon is not None:
        if (
            isinstance(lon, bool)
            or not isinstance(lon, (int, float))
            or not math.isfinite(lon)
            or not (-180.0 <= lon <= 180.0)
        ):
            return None, f"invalid_longitude:{lon}"

    cleaned = dict(payload)
    cleaned["icao24"] = icao24.strip()

    callsign = payload.get("callsign")
    if isinstance(callsign, str):
        cleaned["callsign"] = callsign.strip() or None  # blank spaces -> None

    return cleaned, None


def send_to_dlq(dlq_producer: Producer, msg, reason: str) -> bool:
    delivered = False

    def on_delivery(err, dlq_msg) -> None:
        nonlocal delivered
        if err is not None:
            print(f"[ERROR] DLQ delivery failed: {err}")
            return
        delivered = True
        print(
            f"[DLQ] reason={reason} "
            f"(from {msg.topic()}[{msg.partition()}]@{msg.offset()}) "
            f"-> {dlq_msg.topic()}[{dlq_msg.partition()}]@{dlq_msg.offset()}"
        )

    raw_text = (
        msg.value().decode("utf-8", errors="replace")
        if msg.value() is not None
        else None
    )
    envelope = {
        "error_reason": reason,
        "source_topic": msg.topic(),
        "source_partition": msg.partition(),
        "source_offset": msg.offset(),
        "key": msg.key().decode("utf-8", errors="replace") if msg.key() else None,
        "raw_value": raw_text,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }

    dlq_producer.produce(
        topic=DLQ_TOPIC,
        key=msg.key(),
        value=json.dumps(envelope).encode("utf-8"),
        callback=on_delivery,
    )
    remaining = dlq_producer.flush(timeout=5)
    return remaining == 0 and delivered


def main() -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    dlq_producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    consumer.subscribe([SOURCE_TOPIC])

    valid_count = 0
    dlq_count = 0
    print(f"[INFO] Listening on '{SOURCE_TOPIC}' as group '{GROUP_ID}'...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"[ERROR] Consumer error: {msg.error()}")
                continue

            cleaned, reason = validate_and_clean(msg.value())
            if reason is not None:
                if not send_to_dlq(dlq_producer, msg, reason):
                    print("[ERROR] Stopping before commit so failed DLQ record is not skipped.")
                    break
                dlq_count += 1
            else:
                valid_count += 1
                print(
                    f"[VALID] {msg.topic()}[{msg.partition()}]@{msg.offset()} "
                    f"icao24={cleaned['icao24']} callsign={cleaned['callsign']!r} "
                    f"lat={cleaned['latitude']} lon={cleaned['longitude']} "
                    f"alt={cleaned['baro_altitude']}"
                )

            consumer.commit(message=msg, asynchronous=False)
    except KeyboardInterrupt:
        print("\n[INFO] Shutting down consumer...")
    finally:
        dlq_producer.flush(timeout=10)
        consumer.close()
        print(f"[INFO] Processed valid={valid_count}, dlq={dlq_count}.")


if __name__ == "__main__":
    main()
    