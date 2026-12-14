# Dashboard React + FastAPI

Interface principale : KPI, carte Leaflet des 8 villes, onglets K1–K6,
seuils jaune/orange/rouge, alertes (vue mart PostgreSQL + résumé réel
MongoDB rs0 via `/api/mongo-summary`), santé pipeline avec latence
moyenne et p95, historique DuckDB/Parquet (exception documentée dans
`docs/decisions/ADR-007_consommateur_vues_publiees_parquet.md`).
Le dashboard Streamlit (`7_delivery/consumer/app.py`) reste le backup.

## Lancer (Windows CMD, depuis la racine du projet)
```cmd
python -m pip install -r requirements.txt
docker compose up -d
python 3_warehouse\setup_analyst_demo.py
python -m uvicorn 7_delivery.web.api:app --port 8000
```
Linux/macOS : `python3`, chemins avec `/`.

Ouvrir http://localhost:8000 — arrêt : Ctrl+C.

## Hors ligne / secrets
- Aucun Node.js et aucun CDN : React, ReactDOM, Babel, Chart.js et
  Leaflet sont vendorisés dans `frontend/vendor/` (versions et
  licences dans `frontend/vendor/VERSIONS.md`), police système.
  Seules les tuiles OpenStreetMap demandent internet ; sans elles, un
  message s'affiche et les cercles/classement restent valides.
  Plan B démo : captures/vidéo préparées + Streamlit.
- Lecture PostgreSQL en lecture seule (`analyst_demo` / `mart_reader`) ;
  mot de passe uniquement depuis `.env` (`DASH_PASSWORD`), défini/roté
  par `3_warehouse/setup_analyst_demo.py`. Repli `postgres` seulement
  si `PGPASSWORD` est défini, puis repli CSV curated.
