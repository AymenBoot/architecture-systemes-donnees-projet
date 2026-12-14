"""Replay curated/raw measures into Kafka topic meteo.measures.

Key = station_id (order preserved per station). --speed N means one
simulated hour is emitted every N seconds. --defects re-injects a
small share of faulty events (source=injected) for the demo scene 2.
Event schema: event_id, station_id, variable, valeur, unite,
event_ts (historical measurement time), emitted_at (real wall-clock
send time, stamped just before producer.send), source. UTC ISO-8601.
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from meteo_common import ROOT  # noqa: E402


def iter_events(df, defects=0.0, seed=42):
    import numpy as np
    rng = np.random.default_rng(seed)
    for r in df.itertuples():
        ev = {
            "event_id": r.event_id, "station_id": r.station_id,
            "variable": r.variable,
            "valeur": None if pd.isna(r.valeur) else float(r.valeur),
            "unite": r.unite,
            "event_ts": pd.Timestamp(r.event_ts).strftime("%Y-%m-%dT%H:%M:%SZ"),
            # Placeholder only: main() overwrites emitted_at at the real
            # send instant (after any pacing sleep), see below.
            "emitted_at": None,
            "source": "replay"}
        if defects and rng.random() < defects:
            kind = rng.choice(["out_of_range", "unknown_station", "late"])
            ev["source"] = "injected"
            if kind == "out_of_range":
                ev["valeur"] = 999.0
            elif kind == "unknown_station":
                ev["station_id"] = "XXX-S99"
            else:  # event older than the 3h watermark
                ev["event_ts"] = (pd.Timestamp(r.event_ts)
                                  - pd.Timedelta(hours=6)).strftime(
                                      "%Y-%m-%dT%H:%M:%SZ")
                ev["event_id"] = ev["event_id"] + ":late"
        yield ev


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input", default=str(
        ROOT / "1_brut" / "mesures_stations.csv.gz"))
    ap.add_argument("--from", dest="start", default=None,
                    help="event_ts >= (ISO date)")
    ap.add_argument("--to", dest="end", default=None,
                    help="event_ts < (ISO date)")
    ap.add_argument("--speed", type=float, default=2.0,
                    help="seconds per simulated hour")
    ap.add_argument("--defects", type=float, default=0.0,
                    help="share of injected faulty events, e.g. 0.02")
    ap.add_argument("--limit", type=int, default=None)
    ap.add_argument("--bootstrap",
                    default=os.environ.get("KAFKA_BOOTSTRAP",
                                           "localhost:9092"))
    ap.add_argument("--topic", default="meteo.measures")
    ap.add_argument("--dry-run", action="store_true",
                    help="print events instead of sending to Kafka")
    args = ap.parse_args()

    df = pd.read_csv(args.input, parse_dates=["event_ts"])
    if args.start:
        df = df[df["event_ts"] >= pd.Timestamp(args.start, tz="UTC")]
    if args.end:
        df = df[df["event_ts"] < pd.Timestamp(args.end, tz="UTC")]
    df = df.sort_values("event_ts")
    if args.limit:
        df = df.head(args.limit)
    print(f"{len(df)} events to replay, speed={args.speed}s/sim-hour")

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap,
            key_serializer=lambda k: k.encode(),
            value_serializer=lambda v: json.dumps(v).encode())
    sent, current_hour = 0, None
    for ev in iter_events(df, defects=args.defects):
        hour = ev["event_ts"][:13]
        if current_hour is not None and hour != current_hour and args.speed:
            time.sleep(args.speed)
        current_hour = hour
        # Latency contract: emitted_at = wall-clock instant just before
        # producer.send(), NEVER the historical event_ts and never a
        # timestamp taken before the pacing sleep. Spark computes
        # latency = processed_at - emitted_at.
        ev["emitted_at"] = datetime.now(timezone.utc).isoformat(
            timespec="microseconds").replace("+00:00", "Z")
        if producer:
            producer.send(args.topic, key=ev["station_id"], value=ev)
        else:
            print(json.dumps(ev))
        sent += 1
        if sent % 1000 == 0:
            print(f"sent={sent}")
    if producer:
        producer.flush(); producer.close()
    print(f"done: {sent} events -> {args.topic}")


if __name__ == "__main__":
    main()
