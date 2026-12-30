from pathlib import Path
import numpy as np
import pandas as pd

RAW_DIR = Path("data/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_PATH = RAW_DIR / "demo_telemetry.parquet"

DRIVERS = ["VER", "HAM", "NOR", "LEC", "PIA", "RUS", "SAI", "ALO", "PER", "STR"]


def generate_demo_race(duration_sec: int = 180, hz: int = 5):
    rng = np.random.default_rng(42)
    times = np.arange(0, duration_sec, 1 / hz)
    frames = []

    for idx, drv in enumerate(DRIVERS):
        # Slightly different pace and starting grid offset per driver
        lap_time = 85.0 + idx * 0.4 + rng.normal(0, 0.1)
        angle = 2 * np.pi * (times / lap_time) - (idx * 0.08)

        # Closed circuit coordinates
        x = 1000 * np.cos(angle) + 250 * np.cos(2 * angle)
        y = 600 * np.sin(angle) + 150 * np.sin(3 * angle)
        z = 20 * np.sin(angle)

        # Realistic speed, gear, RPM, throttle, brake, and DRS correlations
        speed = np.clip(220 + 95 * np.cos(2 * angle) + rng.normal(0, 3, len(times)), 80, 330)
        gear = np.clip((speed // 40).astype(int), 1, 8)
        rpm = np.clip(7500 + (speed % 40) * 110 + rng.normal(0, 150, len(times)), 6000, 12500)
        throttle = np.where(np.gradient(speed) >= -0.5, 100.0, 0.0)
        brake = throttle == 0.0
        drs = np.where((speed > 280) & (throttle == 100.0), 12, 0)

        frames.append(pd.DataFrame({
            "SessionTime": times,
            "Speed": speed.round(1),
            "RPM": rpm.round(0).astype(int),
            "nGear": gear,
            "Throttle": throttle,
            "Brake": brake,
            "DRS": drs,
            "X": x.round(1),
            "Y": y.round(1),
            "Z": z.round(1),
            "Driver": drv,
        }))

    full_df = pd.concat(frames, ignore_index=True)
    full_df = full_df.sort_values("SessionTime").reset_index(drop=True)
    full_df.to_parquet(OUTPUT_PATH, index=False)
    print(f"Demo data generated -> {OUTPUT_PATH} | Total rows: {len(full_df):,}")


if __name__ == "__main__":
    generate_demo_race()