"""FastAPI backend for the premium React dashboard (Veille Météo Maroc).

Reads PostgreSQL mart views read-only (analyst_demo / mart_reader,
password from .env only), MongoDB rs0 summary, and the published
Parquet dataset via DuckDB for history (see ADR-007). No fabricated data.

Run (from project root, CMD):
    python -m pip install -r requirements.txt
    python -m uvicorn 7_delivery.web.api:app --port 8000
Then open http://localhost:8000
"""
import os
import sys
from decimal import Decimal
from pathlib import Path

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "4_ingestion" / "scripts"))
from meteo_common import THRESHOLDS, VARIABLES, load_cities, load_dotenv  # noqa: E402

load_dotenv()

FRONTEND = Path(__file__).resolve().parent / "frontend"
app = FastAPI(title="Veille Météo Maroc — API")


def clean(value):
    if isinstance(value, Decimal):
        return float(value)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def rows(cursor):
    cols = [d[0] for d in cursor.description]
    return [{c: clean(v) for c, v in zip(cols, r)} for r in cursor.fetchall()]


def pg_query(sql, params=None):
    """Try analyst_demo (read-only) first, then postgres. Raise if both fail."""
    import psycopg2
    # Passwords come from the environment / .env only. No hardcoded
    # fallback: an account without a configured password is skipped.
    attempts = []
    if os.environ.get("DASH_PASSWORD"):
        attempts.append((os.environ.get("DASH_USER", "analyst_demo"),
                         os.environ["DASH_PASSWORD"]))
    if os.environ.get("PGPASSWORD"):
        attempts.append((os.environ.get("PGUSER", "postgres"),
                         os.environ["PGPASSWORD"]))
    if not attempts:
        raise RuntimeError(
            "DASH_PASSWORD/PGPASSWORD absents: les definir dans .env")
    last_error = None
    for user, password in attempts:
        try:
            conn = psycopg2.connect(
                host=os.environ.get("PGHOST", "localhost"),
                port=os.environ.get("PGPORT", "5434"),
                dbname=os.environ.get("PGDATABASE", "projet_bakkour"),
                user=user, password=password, connect_timeout=3)
            try:
                with conn.cursor() as cur:
                    cur.execute(sql, params or ())
                    return rows(cur), user
            finally:
                conn.close()
        except Exception as exc:  # try next account / CSV fallback
            last_error = exc
    raise last_error


def csv_fallback():
    """Curated CSV fallback: same shapes as the mart views."""
    import pandas as pd
    path = ROOT / "4_ingestion" / "4_curated" / "mesures_curated.csv.gz"
    if not path.exists():
        return None
    df = pd.read_csv(path, parse_dates=["event_ts"])
    names = {c["code"]: c["nom"] for c in load_cities()}
    df["ville"] = df["ville_code"].map(names)
    df["window_start"] = df["event_ts"].dt.floor("h")
    meteo = (df.groupby(["ville", "variable", "window_start"])["valeur"]
             .agg(moyenne="mean", val_min="min", val_max="max",
                  nb_mesures="count").reset_index())
    last = meteo["window_start"].max()
    meteo = meteo[meteo.window_start >= last - pd.Timedelta(hours=24)]
    alertes = (df[df.niveau_alerte.notna()]
               .sort_values("event_ts", ascending=False).head(500)
               .rename(columns={"niveau_alerte": "niveau",
                                "event_ts": "declenchee_a"}))
    rej = ROOT / "4_ingestion" / "3_rejected" / "mesures_rejected.csv.gz"
    nb_rej = len(pd.read_csv(rej)) if rej.exists() else 0
    sante = [{"nb_rejetees": nb_rej, "nb_lues": len(df) + nb_rej,
              "latence_moy_s": None, "derniere_maj": str(last)}]
    def rec(frame, cols):
        return [{c: clean(r[c]) for c in cols if c in frame.columns}
                for _, r in frame.iterrows()]
    return {
        "meteo": rec(meteo, ["ville", "variable", "window_start",
                             "moyenne", "val_min", "val_max", "nb_mesures"]),
        "alertes": rec(alertes, ["ville", "station_id", "variable", "niveau",
                                 "valeur", "unite", "declenchee_a"]),
        "sante": sante, "metrics": [], "source": "CSV curated (PostgreSQL injoignable)",
    }


def load_all():
    try:
        meteo, user = pg_query(
            "SELECT ville, variable, window_start, moyenne, val_min, "
            "val_max, nb_mesures FROM mart.v_meteo_24h ORDER BY window_start")
        alertes, _ = pg_query(
            "SELECT ville, station_id, variable, niveau, valeur, unite, "
            "declenchee_a FROM mart.v_alertes ORDER BY declenchee_a DESC LIMIT 500")
        sante, _ = pg_query("SELECT * FROM mart.v_qualite_pipeline")
        metrics, _ = pg_query(
            "SELECT query_name, batch_id, processed_at, nb_lues, nb_valides, "
            "nb_rejetees, latence_moy_s, "
            "COALESCE(to_jsonb(pipeline_metrics)->>'latence_p95_s', NULL) "
            "::numeric AS latence_p95_s FROM mart.pipeline_metrics "
            "ORDER BY processed_at DESC LIMIT 20")
        return {"meteo": meteo, "alertes": alertes, "sante": sante,
                "metrics": metrics,
                "source": f"PostgreSQL mart · accès {user} (lecture seule)"}
    except Exception:
        data = csv_fallback()
        if data is None:
            return {"meteo": [], "alertes": [], "sante": [], "metrics": [],
                    "source": "aucune donnée (lancer le pipeline)"}
        return data


@app.get("/api/meta")
def meta():
    return {
        "cities": load_cities(),
        "variables": {k: {"unit": v[1], "thresholds": THRESHOLDS.get(k, {})}
                      for k, v in VARIABLES.items()},
    }


@app.get("/api/dashboard")
def dashboard(variable: str = Query("temperature")):
    data = load_all()
    meteo = [r for r in data["meteo"] if r["variable"] == variable]
    latest_ts = max((r["window_start"] for r in meteo), default=None)
    latest = [r for r in meteo if r["window_start"] == latest_ts]
    sante = data["sante"][0] if data["sante"] else {}
    nb_lues = float(sante.get("nb_lues") or 0)
    nb_rej = float(sante.get("nb_rejetees") or 0)
    metrics = data["metrics"]
    latency = None
    if metrics and metrics[0].get("latence_moy_s") is not None:
        latency = float(metrics[0]["latence_moy_s"])
    elif sante.get("latence_moy_s") is not None:
        latency = float(sante["latence_moy_s"])
    top = max(latest, key=lambda r: float(r["moyenne"]), default=None)
    return {
        "source": data["source"], "variable": variable,
        "unit": VARIABLES.get(variable, ("", ""))[1],
        "thresholds": THRESHOLDS.get(variable, {}),
        "series": meteo, "latest": latest,
        "window": {"from": min((r["window_start"] for r in meteo), default=None),
                   "to": latest_ts},
        "kpi": {
            "mean_now": (sum(float(r["moyenne"]) for r in latest) / len(latest)
                         if latest else None),
            "top_city": top["ville"] if top else None,
            "top_value": float(top["moyenne"]) if top else None,
            "rejection_rate_pct": (100 * nb_rej / nb_lues if nb_lues else 0),
            "nb_rejetees": int(nb_rej), "nb_lues": int(nb_lues),
            "latency_last_batch_s": latency,
            "latency_p95_last_batch_s": (
                float(metrics[0]["latence_p95_s"])
                if metrics and metrics[0].get("latence_p95_s") is not None
                else None),
            "last_spark_at": metrics[0]["processed_at"] if metrics else None,
        },
    }


@app.get("/api/alerts")
def alerts():
    data = load_all()
    return {"source": data["source"], "alertes": data["alertes"]}


@app.get("/api/health")
def health():
    data = load_all()
    return {"source": data["source"],
            "sante": data["sante"][0] if data["sante"] else {},
            "metrics": data["metrics"]}


@app.get("/api/mongo-summary")
def mongo_summary():
    """Real MongoDB read for the dashboard (stations_meta + alertes_log).

    Graceful fallback: if MongoDB is unreachable, return available=false
    with the reason instead of failing the whole dashboard. The alerts
    table itself still comes from the published PostgreSQL mart view.
    """
    try:
        from pymongo import MongoClient
        uri = os.environ.get(
            "MONGO_URI",
            "mongodb://localhost:27018,localhost:27019,27020/?replicaSet=rs0")
        db = MongoClient(uri, serverSelectionTimeoutMS=2500)["meteo"]
        stations = db["stations_meta"].count_documents({})
        alerts_total = db["alertes_log"].count_documents({})
        by_level = {d["_id"]: d["n"] for d in db["alertes_log"].aggregate(
            [{"$group": {"_id": "$niveau", "n": {"$sum": 1}}}])}
        by_city = [{"ville": d["_id"], "n": d["n"]}
                   for d in db["alertes_log"].aggregate(
                       [{"$group": {"_id": "$ville", "n": {"$sum": 1}}},
                        {"$sort": {"n": -1}}])]
        return {"available": True, "source": "MongoDB rs0 (meteo)",
                "stations_meta": stations, "alertes_log": alerts_total,
                "alertes_par_niveau": by_level,
                "alertes_par_ville": by_city}
    except Exception as exc:
        return {"available": False, "source": "MongoDB rs0 injoignable",
                "error": str(exc)[:300], "stations_meta": None,
                "alertes_log": None, "alertes_par_niveau": {},
                "alertes_par_ville": []}


@app.get("/api/history")
def history(variable: str = Query("temperature")):
    parquet = ROOT / "3_warehouse" / "lake" / "fact_mesure.parquet"
    if not parquet.exists():
        return {"rows": [], "error": "Parquet absent : lancer 3_warehouse/export_parquet.py"}
    try:
        import duckdb
        con = duckdb.connect()
        cur = con.execute(
            "SELECT ville_code, date_trunc('month', event_ts) AS mois, "
            "avg(valeur) AS moyenne, count(*) AS nb "
            "FROM read_parquet(?) WHERE variable = ? "
            "GROUP BY 1, 2 ORDER BY 2, 1",
            [parquet.as_posix(), variable])
        names = {c["code"]: c["nom"] for c in load_cities()}
        out = [{"ville": names.get(r[0], r[0]), "mois": clean(r[1]),
                "moyenne": clean(r[2]), "nb": r[3]} for r in cur.fetchall()]
        return {"rows": out, "unit": VARIABLES.get(variable, ("", ""))[1],
                "thresholds": THRESHOLDS.get(variable, {})}
    except Exception as exc:
        return {"rows": [], "error": f"DuckDB : {exc}"}


@app.get("/")
def index():
    return FileResponse(FRONTEND / "index.html")


app.mount("/static", StaticFiles(directory=FRONTEND), name="static")
