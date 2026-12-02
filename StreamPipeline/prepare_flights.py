"""
Data prep for the stream pipeline (run once on your laptop, BEFORE producer.py).

Turns the historical flights_sample.csv into flights_today.json: one day of flights,
already in the JSON format the Spark job expects, sorted in the order they "happen".
producer.py then only has to read this file and send it, like the lab producer does
with game_data_split1.json.
"""
import json
from datetime import date

import pandas as pd

from pathlib import Path

BASE = Path(__file__).parent                    # the folder this script is in
CSV_PATH = BASE / "flights_sample.csv"          # input: historical flights (laptop)
JSON_PATH = BASE / "flights_today.json"         # output: read by producer.py
SIMULATE_TODAY = True                           # rewrite the flight date to today's date

# Column names in flights_sample.csv
COL = {
    "date": "flight_date",
    "airline": "airline_code",
    "flight_no": "flight_number",
    "origin": "origin",
    "dest": "dest",
    "sched_dep": "sched_dep_time",   # scheduled departure, hhmm (always present)
    "dep_delay": "dep_delay",        # minutes (negative = early), empty for cancelled flights
    "cancelled": "cancelled",        # 0/1
}


def hhmm_to_minutes(v):
    """Departure time hhmm -> minutes after midnight"""
    v = int(v) % 2400
    return (v // 100) * 60 + v % 100


def prepare(df):
    # 1. Drop rows we cannot use: no scheduled time (no event time) or no airline (nothing to join on).
    df = df.dropna(subset=[COL["sched_dep"], COL["airline"]]).copy()

    # 2. Keep ONE day: the busiest day in the file, so the scoreboard has the most to show.
    df[COL["date"]] = pd.to_datetime(df[COL["date"]]).dt.date
    day = df[COL["date"]].value_counts().idxmax()
    df = df[df[COL["date"]] == day].copy()

    # 3. Work out WHEN each flight should be sent ("emit_min", minutes after midnight):
    #    the moment it actually leaves = scheduled time + delay (early flights count as on schedule).
    #    Cancelled flights never leave, so they are sent at their scheduled time.
    df["sched_min"] = df[COL["sched_dep"]].map(hhmm_to_minutes)
    delay = df[COL["dep_delay"]].fillna(0).clip(lower=0)
    cancelled = df[COL["cancelled"]].fillna(0).astype(int)
    df["emit_min"] = df["sched_min"] + delay.where(cancelled == 0, 0)

    # 4. Sort by that moment, so the producer can send the file top to bottom.
    df = df.sort_values("emit_min")

    # 5. Build one JSON record per flight, matching flightSchema in the Spark notebook.
    out_date = date.today() if SIMULATE_TODAY else day
    records = []
    for r in df.to_dict("records"):
        sched_min = int(r["sched_min"])
        dd = r[COL["dep_delay"]]
        records.append({
            "emit_min": float(r["emit_min"]),           # used by the producer only (removed before sending)
            "airline_code": str(r[COL["airline"]]),     # only the CODE: Spark looks up the name (real join)
            "flight_no": str(r[COL["flight_no"]]),
            "origin": str(r[COL["origin"]]),
            "dest": str(r[COL["dest"]]),
            # event time = SCHEDULED departure, as text Spark can parse with to_timestamp
            "event_time": f"{out_date} {sched_min // 60:02d}:{sched_min % 60:02d}:00",
            "dep_delay": None if pd.isna(dd) else float(dd),
            "cancelled": int(0 if pd.isna(r[COL["cancelled"]]) else r[COL["cancelled"]]),
        })
    return day, records


if __name__ == '__main__':
    day, records = prepare(pd.read_csv(CSV_PATH))
    with open(JSON_PATH, "w") as f:
        json.dump(records, f)   # a JSON list, same shape as the lab's game_data_split*.json files
    print(f"Wrote {len(records)} flights of {day} to {JSON_PATH}")
