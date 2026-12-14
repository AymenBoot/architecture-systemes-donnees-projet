"""Load reference data + curated measures into PostgreSQL (upserts).

Order: schemas -> ville -> station -> type_mesure -> seuil -> mesure
-> alerte -> dimensions -> fact -> mart aggregates -> rejection stats.
Connection from env: DATABASE_URL or PGHOST/PGPORT/PGDATABASE/PGUSER/
PGPASSWORD (required, from .env; host/port default to localhost:5434).
Idempotent: rerunning gives the same counts.
"""
import argparse
import json
import os
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]
                       / "4_ingestion" / "scripts"))
from meteo_common import ROOT, alert_level, load_cities, load_dotenv  # noqa: E402

load_dotenv()


def connect():
    import psycopg2
    url = os.environ.get("DATABASE_URL")
    if url:
        return psycopg2.connect(url)
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5434"),
        dbname=os.environ.get("PGDATABASE", "projet_bakkour"),
        user=os.environ.get("PGUSER", "postgres"),
        password=os.environ["PGPASSWORD"])  # required: set it in .env


def apply_schemas(cur, sql_dir):
    for name in ("01_source.sql", "02_analytics.sql", "03_mart.sql",
                 "04_roles.sql"):
        cur.execute((Path(sql_dir) / name).read_text(encoding="utf-8"))


def upsert(cur, sql, rows):
    from psycopg2.extras import execute_values
    if rows:
        execute_values(cur, sql, rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--curated", default=str(
        ROOT / "4_ingestion" / "4_curated" / "mesures_curated.csv.gz"))
    ap.add_argument("--rejected", default=str(
        ROOT / "4_ingestion" / "3_rejected" / "mesures_rejected.csv.gz"))
    ap.add_argument("--brut", default=str(ROOT / "1_brut"))
    ap.add_argument("--sql-dir", default=str(ROOT / "3_warehouse" / "sql"))
    args = ap.parse_args()
    brut = Path(args.brut)
    cities = load_cities()
    ville_id = {c["code"]: i + 1 for i, c in enumerate(cities)}
    stations = pd.read_csv(brut / "stations.csv")
    types = pd.read_csv(brut / "type_mesure.csv")
    seuils = pd.read_csv(brut / "seuil.csv")
    curated = pd.read_csv(args.curated, parse_dates=["event_ts"])
    type_id = dict(zip(types["code"], types["type_mesure_id"]))

    conn = connect()
    with conn, conn.cursor() as cur:
        apply_schemas(cur, args.sql_dir)
        upsert(cur, """INSERT INTO source.ville VALUES %s
                       ON CONFLICT (ville_id) DO UPDATE SET
                       code=EXCLUDED.code, nom=EXCLUDED.nom,
                       region=EXCLUDED.region, latitude=EXCLUDED.latitude,
                       longitude=EXCLUDED.longitude""",
               [(ville_id[c["code"]], c["code"], c["nom"], c["region"],
                 c["latitude"], c["longitude"]) for c in cities])
        upsert(cur, """INSERT INTO source.station VALUES %s
                       ON CONFLICT (station_id) DO UPDATE SET
                       ville_id=EXCLUDED.ville_id, nom=EXCLUDED.nom,
                       statut=EXCLUDED.statut""",
               [(r.station_id, ville_id[r.ville_code], r.nom, r.statut,
                 r.date_installation) for r in stations.itertuples()])
        upsert(cur, """INSERT INTO source.type_mesure VALUES %s
                       ON CONFLICT (type_mesure_id) DO NOTHING""",
               [tuple(r) for r in types.itertuples(index=False)])
        upsert(cur, """INSERT INTO source.seuil
                       (seuil_id, type_mesure_id, niveau, valeur_seuil)
                       VALUES %s ON CONFLICT (seuil_id) DO NOTHING""",
               [(r.seuil_id, r.type_mesure_id, r.niveau, r.valeur_seuil)
                for r in seuils.itertuples()])
        upsert(cur, """INSERT INTO source.mesure VALUES %s
                       ON CONFLICT (event_id) DO NOTHING""",
               [(r.event_id, r.station_id, int(type_id[r.variable]),
                 r.event_ts, float(r.valeur), r.source)
                for r in curated.itertuples()])
        # Alertes historiques : seuil le plus haut depasse.
        seuil_id = {(r.variable, r.niveau): r.seuil_id
                    for r in seuils.itertuples()}
        alerts = []
        for r in curated.itertuples():
            niveau = alert_level(r.variable, r.valeur)
            if niveau:
                alerts.append((f"{r.event_id}:{niveau}", r.event_id,
                               int(seuil_id[(r.variable, niveau)]),
                               r.event_ts))
        upsert(cur, """INSERT INTO source.alerte VALUES %s
                       ON CONFLICT (alerte_id) DO NOTHING""", alerts)
        # Dimensions puis faits.
        dates = pd.DatetimeIndex(curated["event_ts"].dt.normalize().unique())
        upsert(cur, """INSERT INTO analytics.dim_date VALUES %s
                       ON CONFLICT (date_key) DO NOTHING""",
               [(int(d.strftime("%Y%m%d")), d.date(), d.year, d.month,
                 (d.month - 1) // 3 + 1) for d in dates])
        upsert(cur, """INSERT INTO analytics.dim_heure VALUES %s
                       ON CONFLICT DO NOTHING""", [(h,) for h in range(24)])
        city_name = {c["code"]: c["nom"] for c in cities}
        city_region = {c["code"]: c["region"] for c in cities}
        upsert(cur, """INSERT INTO analytics.dim_station
                       (station_id, ville, region, statut) VALUES %s
                       ON CONFLICT (station_id) DO NOTHING""",
               [(r.station_id, city_name[r.ville_code],
                 city_region[r.ville_code], r.statut)
                for r in stations.itertuples()])
        upsert(cur, """INSERT INTO analytics.dim_type_mesure
                       (code, libelle, unite) VALUES %s
                       ON CONFLICT (code) DO NOTHING""",
               [(r.code, r.libelle, r.unite) for r in types.itertuples()])
        cur.execute("SELECT station_id, station_key FROM analytics.dim_station")
        station_key = dict(cur.fetchall())
        cur.execute("SELECT code, type_mesure_key FROM analytics.dim_type_mesure")
        type_key = dict(cur.fetchall())
        upsert(cur, """INSERT INTO analytics.fact_mesure VALUES %s
                       ON CONFLICT (event_id) DO NOTHING""",
               [(r.event_id, int(r.event_ts.strftime("%Y%m%d")),
                 int(r.event_ts.hour), station_key[r.station_id],
                 type_key[r.variable], float(r.valeur),
                 None if pd.isna(r.niveau_alerte) else r.niveau_alerte)
                for r in curated.itertuples()])
        # Mart : agregats ville / variable / heure.
        agg = (curated.assign(ville=curated["ville_code"].map(city_name),
                              window_start=curated["event_ts"].dt.floor("h"))
               .groupby(["ville", "variable", "window_start"])["valeur"]
               .agg(["mean", "min", "max", "count"]).reset_index())
        now = pd.Timestamp.now(tz="UTC")
        upsert(cur, """INSERT INTO mart.meteo_ville_heure VALUES %s
                       ON CONFLICT (ville, variable, window_start)
                       DO UPDATE SET moyenne=EXCLUDED.moyenne,
                       val_min=EXCLUDED.val_min, val_max=EXCLUDED.val_max,
                       nb_mesures=EXCLUDED.nb_mesures,
                       processed_at=EXCLUDED.processed_at""",
               [(r.ville, r.variable, r.window_start, round(r.mean, 2),
                 r.min, r.max, int(r.count), now) for r in agg.itertuples()])
        # Statistiques de rejet par station et par jour (Q4).
        if Path(args.rejected).exists():
            rej = pd.read_csv(args.rejected, parse_dates=["event_ts"])
            read = pd.concat([curated[["station_id", "event_ts"]],
                              rej[["station_id", "event_ts"]]])
            stats = (read.assign(jour=read["event_ts"].dt.date)
                     .groupby(["station_id", "jour"]).size()
                     .rename("nb_lues").reset_index())
            rstats = (rej.assign(jour=rej["event_ts"].dt.date)
                      .groupby(["station_id", "jour"]).size()
                      .rename("nb_rejetees").reset_index())
            stats = stats.merge(rstats, how="left").fillna({"nb_rejetees": 0})
            upsert(cur, """INSERT INTO mart.rejets_station_jour VALUES %s
                           ON CONFLICT (station_id, jour) DO UPDATE SET
                           nb_lues=EXCLUDED.nb_lues,
                           nb_rejetees=EXCLUDED.nb_rejetees""",
                   [(r.station_id, r.jour, int(r.nb_lues),
                     int(r.nb_rejetees)) for r in stats.itertuples()])
        cur.execute("SELECT (SELECT COUNT(*) FROM source.mesure),"
                    "(SELECT COUNT(*) FROM source.alerte),"
                    "(SELECT COUNT(*) FROM analytics.fact_mesure),"
                    "(SELECT COUNT(*) FROM mart.meteo_ville_heure)")
        m, a, f, mart = cur.fetchone()
    print(json.dumps({"source.mesure": m, "source.alerte": a,
                      "analytics.fact_mesure": f,
                      "mart.meteo_ville_heure": mart}, indent=2))


if __name__ == "__main__":
    main()
