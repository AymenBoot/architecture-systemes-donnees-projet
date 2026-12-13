"""Validate raw station measures into curated + rejected layers.

Outputs (idempotent: same input -> same outputs, files overwritten):
  4_ingestion/4_curated/mesures_curated.csv.gz  (+ niveau_alerte)
  4_ingestion/3_rejected/mesures_rejected.csv.gz (+ reason)
  4_ingestion/logs/quality_journal.json
  4_ingestion/logs/cleaning_journal.json
Reconciliation: rows_read = rows_accepted + rows_rejected.
A missing value is rejected, never replaced by zero.
"""
import argparse
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from meteo_common import ROOT, alert_level, validate_event


def build(mesures_path, stations_path):
    df = pd.read_csv(mesures_path, parse_dates=["event_ts", "emitted_at"])
    known = set(pd.read_csv(stations_path)["station_id"])
    reasons, seen = [], set()
    for row in df.itertuples(index=False):
        r = row._asdict()
        if r["event_id"] in seen:
            reasons.append("duplicate")
            continue
        seen.add(r["event_id"])
        reasons.append(validate_event(r, known_stations=known))
    df["reason"] = reasons
    rejected = df[df["reason"].notna()].copy()
    curated = df[df["reason"].isna()].drop(columns=["reason"]).copy()
    curated["niveau_alerte"] = [alert_level(v, x) for v, x in
                                zip(curated["variable"], curated["valeur"])]
    by_reason = rejected["reason"].value_counts().to_dict()
    quality = {
        "rows_read": int(len(df)),
        "rows_accepted": int(len(curated)),
        "rows_rejected": int(len(rejected)),
        "rejection_rate_pct": round(100 * len(rejected) / max(len(df), 1), 3),
        "rejected_by_reason": {k: int(v) for k, v in by_reason.items()},
        "alerts_in_curated": int(curated["niveau_alerte"].notna().sum()),
        "reconciliation_ok": len(df) == len(curated) + len(rejected),
    }
    cleaning = {
        "rule": "missing/out-of-range/unknown/late/duplicate -> rejected "
                "with reason; nothing imputed",
        "before_after_sample": {
            "rejected_head": rejected.head(5).astype(str).to_dict("records")},
        **quality,
    }
    return curated, rejected, quality, cleaning


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mesures",
                    default=str(ROOT / "1_brut" / "mesures_stations.csv.gz"))
    ap.add_argument("--stations", default=str(ROOT / "1_brut" / "stations.csv"))
    ap.add_argument("--curated-dir",
                    default=str(ROOT / "4_ingestion" / "4_curated"))
    ap.add_argument("--rejected-dir",
                    default=str(ROOT / "4_ingestion" / "3_rejected"))
    ap.add_argument("--logs-dir", default=str(ROOT / "4_ingestion" / "logs"))
    args = ap.parse_args()
    curated, rejected, quality, cleaning = build(args.mesures, args.stations)
    for d in (args.curated_dir, args.rejected_dir, args.logs_dir):
        Path(d).mkdir(parents=True, exist_ok=True)
    curated.to_csv(Path(args.curated_dir) / "mesures_curated.csv.gz",
                   index=False, compression="gzip")
    rejected.to_csv(Path(args.rejected_dir) / "mesures_rejected.csv.gz",
                    index=False, compression="gzip")
    Path(args.logs_dir, "quality_journal.json").write_text(
        json.dumps(quality, indent=2), encoding="utf-8")
    Path(args.logs_dir, "cleaning_journal.json").write_text(
        json.dumps(cleaning, indent=2, default=str), encoding="utf-8")
    print(json.dumps(quality, indent=2))


if __name__ == "__main__":
    main()
