"""Generate 3 simulated stations per city from the real archive series.

Station value = city value + fixed station bias + gaussian noise.
Defects are injected at documented rates (fixed seed, reproducible):
missing ~1%, out-of-range ~0.5%, duplicates ~0.5%, late ~0.2%,
unknown station ~0.3%. A journal JSON records the real injected counts.
Outputs in 1_brut/: stations.csv, type_mesure.csv, seuil.csv,
mesures_stations.csv.gz, defects_journal.json
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from meteo_common import ROOT, THRESHOLDS, VARIABLES, load_cities, reference_period

SEED = 42
NOISE = {"temperature": 0.4, "humidite": 2.0, "precipitation": 0.1, "vent": 1.5}
BIAS = {"temperature": 0.8, "humidite": 3.0, "precipitation": 0.0, "vent": 2.0}
RATES = {"missing": 0.010, "out_of_range": 0.005, "duplicate": 0.005,
         "late": 0.002, "unknown_station": 0.003}


def reference_frames(cities):
    stations = []
    for c in cities:
        for i in (1, 2, 3):
            stations.append({
                "station_id": f"{c['code']}-S0{i}", "ville_code": c["code"],
                "nom": f"Station {c['nom']} {i}", "statut": "actif",
                "date_installation": "2024-01-01"})
    types = [{"type_mesure_id": i + 1, "code": code,
              "libelle": code, "unite": v[1],
              "min_plausible": v[2], "max_plausible": v[3]}
             for i, (code, v) in enumerate(VARIABLES.items())]
    type_id = {t["code"]: t["type_mesure_id"] for t in types}
    seuils, sid = [], 1
    for code, levels in THRESHOLDS.items():
        for niveau, valeur in levels.items():
            seuils.append({"seuil_id": sid, "type_mesure_id": type_id[code],
                           "variable": code, "niveau": niveau,
                           "valeur_seuil": valeur})
            sid += 1
    return (pd.DataFrame(stations), pd.DataFrame(types),
            pd.DataFrame(seuils))


def city_long_frame(city, archive_dir, days=None):
    path = Path(archive_dir) / f"{city['code']}.json"
    if not path.exists():
        raise SystemExit(f"missing {path} - run collect_history.py first")
    hourly = json.loads(path.read_text(encoding="utf-8"))["hourly"]
    df = pd.DataFrame(hourly)
    df["time"] = pd.to_datetime(df["time"], utc=True)
    if not days:
        # Default = fixed reference period (config/project.yaml), even if a
        # wider archive was collected. --days keeps the quick-test behaviour.
        start, end = reference_period()
        df = df[(df["time"] >= pd.Timestamp(start, tz="UTC"))
                & (df["time"] < pd.Timestamp(end, tz="UTC")
                   + pd.Timedelta(days=1))]
    if days:
        df = df[df["time"] < df["time"].min() + pd.Timedelta(days=days)]
    frames = []
    for code, (api_name, unit, _, _) in VARIABLES.items():
        frames.append(pd.DataFrame({
            "ville_code": city["code"], "variable": code, "unite": unit,
            "event_ts": df["time"], "city_value": df[api_name]}))
    return pd.concat(frames, ignore_index=True)


def generate(cities, archive_dir, days=None, seed=SEED, defects=True):
    rng = np.random.default_rng(seed)
    stations, types, seuils = reference_frames(cities)
    parts = []
    for city in cities:
        base = city_long_frame(city, archive_dir, days)
        for i in (1, 2, 3):
            d = base.copy()
            d["station_id"] = f"{city['code']}-S0{i}"
            bias = d["variable"].map(BIAS) * (i - 2)      # -bias, 0, +bias
            noise = np.array([rng.normal(0, NOISE[v]) for v in d["variable"]])
            d["valeur"] = (d["city_value"] + bias + noise).round(2)
            # Physical floors for rain / humidity / wind.
            d.loc[d["variable"].isin(["precipitation", "vent", "humidite"]),
                  "valeur"] = d.loc[d["variable"].isin(
                      ["precipitation", "vent", "humidite"]), "valeur"].clip(lower=0)
            d.loc[d["variable"] == "humidite", "valeur"] = \
                d.loc[d["variable"] == "humidite", "valeur"].clip(upper=100)
            parts.append(d)
    df = pd.concat(parts, ignore_index=True)
    df["event_id"] = (df["station_id"] + ":" + df["variable"] + ":"
                      + df["event_ts"].dt.strftime("%Y-%m-%dT%H:%M:%SZ"))
    df["emitted_at"] = df["event_ts"]
    df["source"] = "replay"
    journal = {"seed": seed, "rates_target": RATES, "injected": {},
               "rows_before_defects": int(len(df))}
    if defects and len(df):
        n = len(df)
        idx = rng.permutation(n)
        pos = 0
        def take(rate):
            nonlocal pos
            k = int(round(rate * n))
            sel, pos = idx[pos:pos + k], pos + k
            return sel
        sel = take(RATES["missing"]); df.loc[sel, "valeur"] = np.nan
        journal["injected"]["missing"] = int(len(sel))
        sel = take(RATES["out_of_range"]); df.loc[sel, "valeur"] = 999.0
        journal["injected"]["out_of_range"] = int(len(sel))
        sel = take(RATES["late"])
        df.loc[sel, "emitted_at"] = df.loc[sel, "event_ts"] + pd.Timedelta(hours=6)
        df.loc[sel, "source"] = "injected"
        journal["injected"]["late"] = int(len(sel))
        sel = take(RATES["unknown_station"])
        df.loc[sel, "station_id"] = "XXX-S99"
        df.loc[sel, "source"] = "injected"
        journal["injected"]["unknown_station"] = int(len(sel))
        sel = take(RATES["duplicate"])
        df = pd.concat([df, df.iloc[sel]], ignore_index=True)
        journal["injected"]["duplicate"] = int(len(sel))
    df = df.sort_values(["event_ts", "station_id", "variable"]).reset_index(drop=True)
    journal["rows_total"] = int(len(df))
    cols = ["event_id", "station_id", "ville_code", "variable", "valeur",
            "unite", "event_ts", "emitted_at", "source"]
    return stations, types, seuils, df[cols], journal


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--days", type=int, default=None,
                    help="limit to first N days (quick test mode)")
    ap.add_argument("--cities", default="", help="comma-separated codes")
    ap.add_argument("--seed", type=int, default=SEED)
    ap.add_argument("--no-defects", action="store_true")
    ap.add_argument("--archive", default=str(ROOT / "1_brut" / "archive"))
    ap.add_argument("--out", default=str(ROOT / "1_brut"))
    args = ap.parse_args()
    cities = load_cities()
    if args.cities:
        wanted = {c.strip().upper() for c in args.cities.split(",")}
        cities = [c for c in cities if c["code"] in wanted]
    stations, types, seuils, mesures, journal = generate(
        cities, args.archive, days=args.days, seed=args.seed,
        defects=not args.no_defects)
    out = Path(args.out); out.mkdir(parents=True, exist_ok=True)
    stations.to_csv(out / "stations.csv", index=False)
    types.to_csv(out / "type_mesure.csv", index=False)
    seuils.to_csv(out / "seuil.csv", index=False)
    mesures.to_csv(out / "mesures_stations.csv.gz", index=False,
                   compression="gzip")
    (out / "defects_journal.json").write_text(
        json.dumps(journal, indent=2), encoding="utf-8")
    print(f"stations={len(stations)} mesures={len(mesures)} "
          f"injected={journal['injected']} -> {out}")


if __name__ == "__main__":
    main()
