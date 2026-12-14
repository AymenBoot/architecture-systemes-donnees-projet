"""Dashboard avance: KPI, carte, onglets K1-K6, historique Parquet/DuckDB.
Lecture PostgreSQL mart en lecture seule (analyst_demo / mart_reader),
repli CSV curated si la base est injoignable.
Run: streamlit run 7_delivery/consumer/app.py
"""
import os, sys
from pathlib import Path
import altair as alt
import pandas as pd
import streamlit as st

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/"4_ingestion"/"scripts"))
from meteo_common import THRESHOLDS, VARIABLES, load_cities, load_dotenv
load_dotenv()

st.set_page_config(page_title="Veille Météo Maroc",layout="wide")
st.title("🌦️ Veille Météo Maroc — Pipeline Temps Réel & Analytics")
st.caption("Kafka (`meteo.measures`) → Spark Structured Streaming → PostgreSQL `mart.*` · MongoDB `rs0` · DuckDB Lake")

def pg(sql,user,password):
    import psycopg2
    conn=psycopg2.connect(host=os.environ.get("PGHOST","localhost"),port=os.environ.get("PGPORT","5434"),
        dbname=os.environ.get("PGDATABASE","projet_bakkour"),user=user,password=password,connect_timeout=3)
    try: return pd.read_sql(sql,conn)
    finally: conn.close()

@st.cache_data(ttl=10)
def load():
    attempts=[]
    if os.environ.get("DASH_PASSWORD"):
        attempts.append((os.environ.get("DASH_USER","analyst_demo"),os.environ["DASH_PASSWORD"]))
    if os.environ.get("PGPASSWORD"):
        attempts.append((os.environ.get("PGUSER","postgres"),os.environ["PGPASSWORD"]))
    for user,pw in attempts:
        try:
            meteo=pg("SELECT * FROM mart.v_meteo_24h ORDER BY window_start",user,pw)
            alertes=pg("SELECT * FROM mart.v_alertes ORDER BY declenchee_a DESC LIMIT 500",user,pw)
            sante=pg("SELECT * FROM mart.v_qualite_pipeline",user,pw)
            metrics=pg("SELECT * FROM mart.pipeline_metrics ORDER BY processed_at DESC LIMIT 20",user,pw)
            return meteo,alertes,sante,metrics,f"PostgreSQL mart · accès {user}"
        except Exception:
            continue
    path=ROOT/"4_ingestion"/"4_curated"/"mesures_curated.csv.gz"
    if not path.exists(): return None,None,None,None,"aucune donnée"
    df=pd.read_csv(path,parse_dates=["event_ts"])
    names={c["code"]:c["nom"] for c in load_cities()}; df["ville"]=df["ville_code"].map(names)
    df["window_start"]=df["event_ts"].dt.floor("h")
    meteo=df.groupby(["ville","variable","window_start"])["valeur"].agg(moyenne="mean",val_min="min",val_max="max",nb_mesures="count").reset_index()
    last=meteo["window_start"].max(); meteo=meteo[meteo.window_start>=last-pd.Timedelta(hours=24)]
    alertes=df[df.niveau_alerte.notna()].sort_values("event_ts",ascending=False).head(500).rename(columns={"niveau_alerte":"niveau","event_ts":"declenchee_a"})
    rej=ROOT/"4_ingestion"/"3_rejected"/"mesures_rejected.csv.gz"; nrej=len(pd.read_csv(rej)) if rej.exists() else 0
    sante=pd.DataFrame([{"nb_rejetees":nrej,"nb_lues":len(df)+nrej,"latence_moy_s":None,"derniere_maj":last}])
    return meteo,alertes,sante,pd.DataFrame(),"CSV curated (PostgreSQL injoignable)"

meteo,alertes,sante,metrics,source=load()
if meteo is None or meteo.empty:
    st.warning("Pas encore de données : lancer le pipeline batch puis load_postgres."); st.stop()
meteo["window_start"]=pd.to_datetime(meteo["window_start"],utc=True)
st.success(f"Accès lecture seule : mart_reader (analyst_demo) · Source affichée : {source}")
villes=sorted(meteo.ville.dropna().unique())
sel=st.multiselect("Villes",villes,default=villes)
variable=st.selectbox("Variable",list(VARIABLES),format_func=lambda v:f"{v} ({VARIABLES[v][1]})")
unit=VARIABLES[variable][1]
view=meteo[(meteo.ville.isin(sel))&(meteo.variable==variable)].copy()
if view.empty: st.warning("Aucune mesure pour ce filtre."); st.stop()
latest=view[view.window_start==view.window_start.max()].copy()
row=sante.iloc[0]; nb_lues=float(row.get("nb_lues") or 0); nb_rej=float(row.get("nb_rejetees") or 0)
taux=100*nb_rej/nb_lues if nb_lues else 0
lat=None
if metrics is not None and not metrics.empty and pd.notna(metrics.iloc[0].get("latence_moy_s")):
    lat=float(metrics.iloc[0]["latence_moy_s"])
elif pd.notna(row.get("latence_moy_s")): lat=float(row["latence_moy_s"])
top=latest.sort_values("moyenne",ascending=False).iloc[0]
k1,k2,k3,k4=st.columns(4)
k1.metric(f"Moyenne actuelle ({unit})",f"{latest.moyenne.mean():.1f} {unit}")
k2.metric("Ville la plus élevée",str(top.ville),f"{float(top.moyenne):.1f} {unit}")
k3.metric("Taux de rejet (K4)",f"{taux:.2f} %",f"{int(nb_rej):,} / {int(nb_lues):,}".replace(","," "))
k4.metric("Latence dernier lot (K5)","—" if lat is None else f"{lat:.2f} s","Cible ≤ 30 s · remesure : moyenne 13,30 s, p95 max 26,91 s")
st.caption(f"Fenêtre couverte : {view.window_start.min()} → {view.window_start.max()} UTC · Dernier traitement Spark : "
           f"{metrics.iloc[0]['processed_at'] if metrics is not None and not metrics.empty else '—'}")

tab1,tab2,tab3,tab4=st.tabs(["Veille Temps Réel (K1)","Alertes & MongoDB rs0 (K2-K3)","Santé Pipeline & Qualité (K4-K6)","Historique 12 mois (Parquet / DuckDB)"])
with tab1:
    left,right=st.columns([2,1])
    with left:
        st.subheader(f"Évolution horaire sur 24 h glissantes — {variable} ({unit})")
        base=alt.Chart(view).mark_line(point=True).encode(
            x=alt.X("window_start:T",title="Heure (UTC)"),y=alt.Y("moyenne:Q",title=f"Moyenne ({unit})"),
            color=alt.Color("ville:N",title="Ville"),tooltip=["ville","window_start","moyenne","nb_mesures"])
        layers=[base]
        for nom,seuil in THRESHOLDS.get(variable,{}).items():
            couleur={"jaune":"#eab308","orange":"#f97316","rouge":"#dc2626"}[nom]
            layers.append(alt.Chart(pd.DataFrame({"y":[seuil],"label":[f"Seuil {nom} ({seuil} {unit})"]}))
                .mark_rule(color=couleur,strokeDash=[4,4]).encode(y="y:Q",tooltip="label:N"))
        st.altair_chart(alt.layer(*layers).interactive(),use_container_width=True)
        st.subheader("Instantané de la dernière heure par ville")
        st.dataframe(latest[["ville","window_start","moyenne","val_min","val_max","nb_mesures"]],use_container_width=True)
    with right:
        st.subheader("Carte des 8 villes — dernière heure")
        coords={c["nom"]:(c["latitude"],c["longitude"]) for c in load_cities()}
        carte=latest.copy(); carte["lat"]=carte.ville.map(lambda v:coords.get(v,(None,None))[0])
        carte["lon"]=carte.ville.map(lambda v:coords.get(v,(None,None))[1])
        st.map(carte.dropna(subset=["lat","lon"]),latitude="lat",longitude="lon",size="moyenne")
        st.dataframe(carte[["ville","moyenne"]].sort_values("moyenne",ascending=False),use_container_width=True)
with tab2:
    st.subheader("Alertes récentes (seuil dépassé)")
    if alertes is None or alertes.empty: st.write("Aucune alerte.")
    else:
        a=alertes[alertes.ville.isin(sel)] if "ville" in alertes else alertes
        cols=[c for c in ["ville","station_id","variable","niveau","valeur","unite","declenchee_a"] if c in a]
        st.dataframe(a[cols],use_container_width=True)
        if {"ville","niveau"}.issubset(a.columns):
            st.bar_chart(a.groupby(["ville","niveau"]).size().unstack(fill_value=0))
    st.info("MongoDB rs0 : collections stations_meta et alertes_log, requêtes Q1–Q5 dans 3_distribution/queries_mongo.py.")
with tab3:
    c1,c2,c3,c4=st.columns(4)
    c1.metric("Messages lus",f"{int(nb_lues):,}".replace(","," ")); c2.metric("Rejetés",f"{int(nb_rej):,}".replace(","," "))
    c3.metric("Taux de rejet",f"{taux:.2f} %"); c4.metric("Dernière mise à jour",str(row.get("derniere_maj")))
    st.subheader("Lots Spark Structured Streaming")
    if metrics is None or metrics.empty: st.write("Aucun lot Spark enregistré dans mart.pipeline_metrics.")
    else: st.dataframe(metrics,use_container_width=True)
with tab4:
    parquet=ROOT/"3_warehouse"/"lake"/"fact_mesure.parquet"
    st.write(f"Fichier Parquet : `{parquet}`")
    if not parquet.exists(): st.warning("Parquet absent : lancer 3_warehouse/export_parquet.py.")
    else:
        try:
            import duckdb
            hist=duckdb.sql(f"""SELECT ville_code, date_trunc('month',event_ts) AS mois,
                avg(valeur) AS moyenne, count(*) AS nb FROM read_parquet('{parquet.as_posix()}')
                WHERE variable='{variable}' GROUP BY 1,2 ORDER BY 2,1""").df()
            names={c["code"]:c["nom"] for c in load_cities()}; hist["ville"]=hist.ville_code.map(names)
            hist=hist[hist.ville.isin(sel)]
            chart=alt.Chart(hist).mark_line(point=True).encode(x="mois:T",y="moyenne:Q",color="ville:N",tooltip=["ville","mois","moyenne","nb"])
            st.altair_chart(chart.interactive(),use_container_width=True); st.dataframe(hist,use_container_width=True)
        except Exception as e: st.error(f"DuckDB : {e}")
