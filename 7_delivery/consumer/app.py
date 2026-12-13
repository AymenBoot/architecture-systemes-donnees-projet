"""Streamlit dashboard: real-time weather watch, 8 Moroccan cities.

Reads mart views from PostgreSQL; if the database is unreachable,
falls back to the curated CSV so the demo still shows real data.
Run: streamlit run 7_delivery/consumer/app.py
"""
import os
import sys
from pathlib import Path

import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "4_ingestion" / "scripts"))
from meteo_common import VARIABLES, load_cities  # noqa: E402

st.set_page_config(page_title="Veille meteo - 8 villes", layout="wide")
st.title("Veille meteo temps reel - 8 villes marocaines")
st.caption("Source : archive Open-Meteo (CC BY 4.0) + stations simulees. "
           "Horodatages UTC. Rafraichissement automatique toutes les 10 s "
           "pendant le replay (bouton Rerun).")


def pg_query(sql):
    import psycopg2
    url = os.environ.get("DATABASE_URL")
    conn = psycopg2.connect(url) if url else psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5434"),
        dbname=os.environ.get("PGDATABASE", "projet_bakkour"),
        user=os.environ.get("PGUSER", "postgres"),
        password=os.environ.get("PGPASSWORD", "change_me"),
        connect_timeout=3)
    try:
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


@st.cache_data(ttl=10)
def load_data():
    try:
        meteo = pg_query("SELECT * FROM mart.v_meteo_24h "
                         "ORDER BY window_start")
        alertes = pg_query("SELECT * FROM mart.v_alertes "
                           "ORDER BY declenchee_a DESC LIMIT 50")
        sante = pg_query("SELECT * FROM mart.v_qualite_pipeline")
        return meteo, alertes, sante, "PostgreSQL (vues mart)"
    except Exception:
        path = ROOT / "4_ingestion" / "4_curated" / "mesures_curated.csv.gz"
        if not path.exists():
            return None, None, None, "aucune donnee (lancer le pipeline)"
        df = pd.read_csv(path, parse_dates=["event_ts"])
        city_name = {c["code"]: c["nom"] for c in load_cities()}
        df["ville"] = df["ville_code"].map(city_name)
        df["window_start"] = df["event_ts"].dt.floor("h")
        meteo = (df.groupby(["ville", "variable", "window_start"])["valeur"]
                 .agg(moyenne="mean", val_min="min", val_max="max",
                      nb_mesures="count").reset_index())
        last = meteo["window_start"].max()
        meteo = meteo[meteo["window_start"] >= last - pd.Timedelta(hours=24)]
        alertes = (df[df["niveau_alerte"].notna()]
                   .sort_values("event_ts", ascending=False).head(50)
                   .rename(columns={"niveau_alerte": "niveau",
                                    "event_ts": "declenchee_a"}))
        rej_path = (ROOT / "4_ingestion" / "3_rejected"
                    / "mesures_rejected.csv.gz")
        nb_rej = len(pd.read_csv(rej_path)) if rej_path.exists() else 0
        sante = pd.DataFrame([{"nb_rejetees": nb_rej,
                               "nb_lues": len(df) + nb_rej,
                               "latence_moy_s": None,
                               "derniere_maj": last}])
        return meteo, alertes, sante, "CSV curated (PostgreSQL injoignable)"


meteo, alertes, sante, source = load_data()
st.info(f"Source affichee : {source}")
if meteo is None or meteo.empty:
    st.warning("Pas encore de donnees. Lancer : collect_history -> "
               "generate_stations -> build_curated -> load_postgres.")
    st.stop()

villes = sorted(meteo["ville"].dropna().unique())
sel_villes = st.multiselect("Villes", villes, default=villes)
variable = st.selectbox("Variable", list(VARIABLES),
                        format_func=lambda v: f"{v} ({VARIABLES[v][1]})")
unit = VARIABLES[variable][1]
view = meteo[(meteo["ville"].isin(sel_villes))
             & (meteo["variable"] == variable)]
st.subheader(f"{variable} ({unit}) - moyenne par ville et par heure, "
             f"dernieres 24 h de donnees")
if view.empty:
    st.write("Aucune mesure pour ce filtre.")
else:
    pivot = view.pivot_table(index="window_start", columns="ville",
                             values="moyenne")
    st.line_chart(pivot)
    st.caption(f"Periode : {view['window_start'].min()} -> "
               f"{view['window_start'].max()} (UTC)")

st.subheader("Alertes recentes (seuil depasse)")
if alertes is None or alertes.empty:
    st.write("Aucune alerte sur la periode chargee.")
else:
    cols = [c for c in ["ville", "station_id", "variable", "niveau",
                        "valeur", "unite", "declenchee_a"]
            if c in alertes.columns]
    st.dataframe(alertes[cols], use_container_width=True)

st.subheader("Sante du pipeline")
row = sante.iloc[0]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Messages lus", int(row.get("nb_lues") or 0))
c2.metric("Rejetes", int(row.get("nb_rejetees") or 0))
lat = row.get("latence_moy_s")
c3.metric("Latence moyenne (s)", "-" if pd.isna(lat) else round(float(lat), 1))
c4.metric("Derniere mise a jour", str(row.get("derniere_maj")))
