"""Export curated measures to Parquet (3_warehouse/lake/) and, if
duckdb is installed, cross-check row counts CSV vs Parquet."""
import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]
                       / "4_ingestion" / "scripts"))
from meteo_common import ROOT  # noqa: E402


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--curated", default=str(
        ROOT / "4_ingestion" / "4_curated" / "mesures_curated.csv.gz"))
    ap.add_argument("--out", default=str(
        ROOT / "3_warehouse" / "lake" / "fact_mesure.parquet"))
    args = ap.parse_args()
    df = pd.read_csv(args.curated, parse_dates=["event_ts", "emitted_at"])
    out = Path(args.out); out.parent.mkdir(parents=True, exist_ok=True)
    try:
        df.to_parquet(out, index=False)
    except ImportError:
        print("pyarrow missing: pip install pyarrow, then rerun.")
        raise SystemExit(2)
    print(f"parquet rows={len(df)} -> {out} ({out.stat().st_size} bytes)")
    try:
        import duckdb
        n = duckdb.sql(
            f"SELECT COUNT(*) FROM '{out.as_posix()}'").fetchall()[0][0]
        print(f"duckdb count={n} match={n == len(df)}")
    except ImportError:
        print("duckdb not installed: count check skipped.")


if __name__ == "__main__":
    main()
