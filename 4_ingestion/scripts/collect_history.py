"""Collect hourly weather archive from Open-Meteo (CC BY 4.0).

Source: https://archive-api.open-meteo.com/v1/archive
Attribution: Weather data by Open-Meteo.com, licence CC BY 4.0.
Raw JSON is saved untouched under 1_brut/archive/{CODE}.json.
"""
import argparse
import json
import sys
import time
from datetime import date, timedelta
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from meteo_common import ROOT, VARIABLES, load_cities

API = "https://archive-api.open-meteo.com/v1/archive"
HOURLY = ",".join(v[0] for v in VARIABLES.values())


def default_range():
    # Archive lags a few days; stay safely behind it. 12 months window.
    end = date.today() - timedelta(days=7)
    start = end - timedelta(days=364)
    return start.isoformat(), end.isoformat()


def fetch_city(city, start, end, timeout=60):
    params = {
        "latitude": city["latitude"], "longitude": city["longitude"],
        "start_date": start, "end_date": end,
        "hourly": HOURLY, "timezone": "UTC",
    }
    r = requests.get(API, params=params, timeout=timeout)
    r.raise_for_status()
    return r.json()


def main():
    d_start, d_end = default_range()
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--start", default=d_start)
    ap.add_argument("--end", default=d_end)
    ap.add_argument("--cities", default="",
                    help="comma-separated codes, default: all 8")
    ap.add_argument("--out", default=str(ROOT / "1_brut" / "archive"))
    ap.add_argument("--overwrite", action="store_true",
                    help="allow replacing existing raw files")
    ap.add_argument("--pause", type=float, default=1.0,
                    help="seconds between API calls")
    args = ap.parse_args()

    cities = load_cities()
    if args.cities:
        wanted = {c.strip().upper() for c in args.cities.split(",")}
        cities = [c for c in cities if c["code"] in wanted]
        if not cities:
            ap.error(f"no city matches {args.cities!r}")
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    for i, city in enumerate(cities):
        dest = out / f"{city['code']}.json"
        if dest.exists() and not args.overwrite:
            print(f"[skip] {dest} exists (use --overwrite to replace)")
            continue
        data = fetch_city(city, args.start, args.end)
        hours = len(data.get("hourly", {}).get("time", []))
        dest.write_text(json.dumps(data), encoding="utf-8")
        print(f"[ok] {city['code']} {city['nom']}: {hours} hours "
              f"{args.start}..{args.end} -> {dest}")
        if i < len(cities) - 1:
            time.sleep(args.pause)


if __name__ == "__main__":
    main()
