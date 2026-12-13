# Dashboard React + FastAPI (premium)

Interface principale : KPI, carte Leaflet des 8 villes, onglets K1–K6,
seuils jaune/orange/rouge, alertes, santé pipeline, historique DuckDB/Parquet.
Le dashboard Streamlit (`7_delivery/consumer/app.py`) reste le backup.

## Lancer (CMD, depuis la racine du projet)

```cmd
python -m pip install fastapi uvicorn
docker compose up -d
python -m uvicorn 7_delivery.web.api:app --port 8000
```

Ouvrir http://localhost:8000

Aucun Node.js requis : React/Chart.js/Leaflet sont chargés par CDN,
donc une connexion internet est nécessaire pour l'affichage.
Lecture PostgreSQL en lecture seule (`analyst_demo` / `mart_reader`,
voir `3_warehouse/sql/06_analyst_demo.sql`), repli `postgres`,
puis repli CSV curated. Arrêt : Ctrl+C.
