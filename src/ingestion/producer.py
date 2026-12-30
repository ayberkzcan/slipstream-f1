import json
import os
import time
from pathlib import Path
import pandas as pd
from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
REPLAY_SPEED = float(os.getenv("REPLAY_SPEED", "10"))
TOPIC = "f1-telemetry"
DATA_PATH = Path(os.getenv("DATA_PATH", "data/raw/demo_telemetry.parquet"))


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")

def _clean(val):
    if pd.isna(val):
        return None
    return val.item() if hasattr(val, "item") else val

def stream_telemetry():
    if not DATA_PATH.exists():
        raise FileNotFoundError(f"Telemetry file not found: {DATA_PATH}")

    df = pd.read_parquet(DATA_PATH)
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})

    print(f"Streaming {len(df):,} rows from {DATA_PATH.name} to '{TOPIC}' at {REPLAY_SPEED}x speed...")

    race_start_time = df["SessionTime"].iloc[0]
    wall_start_time = time.monotonic()

    for idx, row in enumerate(df.itertuples(index=False), start=1):
        # Pace messages relative to race start to prevent timing drift
        target_elapsed = (row.SessionTime - race_start_time) / REPLAY_SPEED
        actual_elapsed = time.monotonic() - wall_start_time
        if target_elapsed > actual_elapsed:
            time.sleep(target_elapsed - actual_elapsed)

        payload = {
            "session_time": _clean(row.SessionTime),
            "driver": _clean(row.Driver),
            "speed": _clean(row.Speed),
            "rpm": _clean(row.RPM),
            "gear": _clean(row.nGear),
            "throttle": _clean(row.Throttle),
            "brake": bool(row.Brake) if pd.notna(row.Brake) else None,
            "drs": _clean(row.DRS),
            "x": _clean(row.X),
            "y": _clean(row.Y),
            "z": _clean(row.Z),
        }

        while True:
            try:
                producer.produce(
                    topic=TOPIC,
                    key=str(row.Driver).encode("utf-8"),
                    value=json.dumps(payload, allow_nan=False).encode("utf-8"),
                    callback=delivery_report,
                )
                break
            except BufferError:
                producer.poll(0.1)

        producer.poll(0)

        if idx % 100 == 0:
            print(f"Sent {idx:,}/{len(df):,} | t={row.SessionTime:.1f}s | {row.Driver} @ {row.Speed} km/h (G{row.nGear})")

    producer.flush()
    print("Stream finished.")


if __name__ == "__main__":
    stream_telemetry()