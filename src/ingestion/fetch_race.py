import os
from pathlib import Path
import fastf1
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

YEAR = int(os.getenv("F1_YEAR", "2024"))
RACE = os.getenv("F1_RACE", "Silverstone")

CACHE_DIR = Path("data/cache")
RAW_DIR = Path("data/raw")
CACHE_DIR.mkdir(parents=True, exist_ok=True)
RAW_DIR.mkdir(parents=True, exist_ok=True)

OUTPUT_PATH = RAW_DIR / f"{YEAR}_{RACE.lower().replace(' ', '_')}_telemetry.parquet"


def fetch_and_save():
    if OUTPUT_PATH.exists():
        print(f"Cache hit: {OUTPUT_PATH} already exists, skipping download.")
        return

    fastf1.Cache.enable_cache(str(CACHE_DIR))
    session = fastf1.get_session(YEAR, RACE, "R")
    session.load(telemetry=True, laps=True, weather=False, messages=False)

    frames = []
    for drv_num in session.drivers:
        drv_laps = session.laps.pick_drivers(drv_num)
        if drv_laps.empty:
            continue
        drv_code = drv_laps["Driver"].iloc[0]
        tel = drv_laps.get_telemetry()[
            ["SessionTime", "Speed", "RPM", "nGear", "Throttle", "Brake", "DRS", "X", "Y", "Z"]
        ].copy()
        tel["Driver"] = drv_code
        frames.append(tel)

    if not frames:
        raise RuntimeError(f"No telemetry data loaded for {YEAR} {RACE}.")

    full_df = pd.concat(frames, ignore_index=True)
    full_df["SessionTime"] = full_df["SessionTime"].dt.total_seconds()
    full_df = full_df.sort_values("SessionTime").reset_index(drop=True)
    full_df.to_parquet(OUTPUT_PATH, index=False)

    print(f"Completed -> {OUTPUT_PATH} | Total rows: {len(full_df):,}")


if __name__ == "__main__":
    fetch_and_save()