# ADR-007 — Consommateur : vues mart publiées, exception Parquet historique

## Règle
Le consommateur (dashboard React/FastAPI et Streamlit de secours) lit
les **vues publiées** du schéma PostgreSQL `mart`
(`v_meteo_24h`, `v_alertes`, `v_qualite_pipeline`) avec le compte
lecture seule `analyst_demo` (rôle `mart_reader`). Il ne lit ni
`source`, ni `analytics`.

## Exception documentée : historique 12 mois
L'onglet Historique lit directement le jeu **publié**
`3_warehouse/lake/fact_mesure.parquet` via DuckDB (`/api/history`).
Justification : l'agrégation mensuelle 12 mois n'existe pas encore en
vue mart, et le Parquet est le produit publié du lac (écrit par
`export_parquet.py`, jamais modifié par le dashboard, lecture seule).

## Limites
- Couplage au schéma du fichier Parquet (colonnes `ville_code`,
  `variable`, `event_ts`, `valeur`) : tout changement doit être versionné.
- Pas de contrôle d'accès fin sur le fichier, contrairement au rôle
  `mart_reader` ; acceptable en local, pas en production.
- Cohérence : l'historique peut être plus ancien que le mart si
  `export_parquet.py` n'a pas été relancé après un chargement.

## Migration cible
Créer une vue `mart.v_historique_mensuel` (ou une table mart alimentée
par le batch), faire lire `/api/history` dessus, et garder Parquet/DuckDB
pour l'analyse ad hoc. L'ADR sera alors clos.
