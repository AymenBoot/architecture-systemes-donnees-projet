# Checklist — Pipeline météo temps réel

Équipe : Mostapha Mekaddem (contact), Ayman El Khaldi, Haitam Gmira,
Siraj Eddine Lahriki, Mohammed Ahakam.

## Pistes
- [ ] 1 · Données et qualité : collecte, stations, journaux, tables source
- [ ] 2 · MongoDB et distribution : collections, rs0, panne, CP/AP, sharding
- [ ] 3 · Entrepôt : étoile, Parquet, DuckDB, KPI, dictionnaire, lignage
- [ ] 4 · Streaming : producteur Kafka, Spark, fenêtres, watermark, latence
- [ ] 5 · Orchestration et livraison : dépôt, Airflow, dashboard, démo, rapport

## Jalons
- [x] J1 (code) : dépôt Git + structure + docker-compose (lancement chez les 5 membres à confirmer)
- [ ] J1 : fiche envoyée à l'enseignant
- [ ] J2 : archive collectée, stations générées, premier message Kafka, rs0 démarré
- [ ] J4 : données en bases, 5 requêtes SQL + 5 MongoDB
- [ ] J5 : panne MongoDB documentée (3 captures)
- [ ] J9 : intégration — replay → dashboard, un KPI de bout en bout
- [ ] J12 : démonstration 3 scènes + README testé par un autre membre
- [ ] J15 : dépôt propre, rendu (rapport final le 17 décembre 2026)
