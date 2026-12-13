# Real-Time Data Pipeline and Analytics Dashboard

Veille météo temps réel de 8 villes marocaines : Tanger, Tétouan, Rabat,
Casablanca, Fès, Marrakech, Agadir, Oujda.

Module « Architecture des systèmes de données » · EST Tétouan · Bachelor IDBI

Équipe : Mostapha Mekaddem (contact), Ayman El Khaldi, Haitam Gmira,
Siraj Eddine Lahriki, Mohammed Ahakam.

## Architecture

Archive météo (Open-Meteo) + stations simulées → ingestion batch
(raw → staging → curated / rejected) et flux Kafka `meteo.measures`
→ Spark Structured Streaming → PostgreSQL (source / analytics / mart),
MongoDB replica set `rs0`, Parquet + DuckDB → dashboard Streamlit.
Orchestration batch : Airflow.

## Structure

```text
config/          cities.yaml (8 villes)
1_brut/          Données brutes, jamais modifiées
2_propre/        Données nettoyées
3_distribution/  MongoDB, replica set, panne, choix CP/AP
3_warehouse/     Entrepôt en étoile (sql/) et Parquet (lake/)
4_ingestion/     1_raw, 2_staging, 3_rejected, 4_curated, logs, scripts
5_processing/    Spark Streaming, batch, checkpoints, notebooks
dags/            DAGs Airflow
7_delivery/      Dashboard (consumer/), démonstration (demo/), rapport
docs/            Checklist, dictionnaire, lignage, décisions (decisions/)
rapport/         Rapport final
```

## Environnement

Prérequis : Docker Desktop démarré, Python 3.

```bash
cp .env.example .env
docker compose up -d            # PostgreSQL + MongoDB rs0
docker compose ps
docker compose --profile streaming up -d kafka   # Kafka, quand on en a besoin
```

- PostgreSQL : `localhost:5434`, base `projet_bakkour`
- MongoDB replica set `rs0` : `localhost:27018`, `localhost:27019`, `localhost:27020`
  - Compass : `mongodb://localhost:27018,localhost:27019,localhost:27020/?replicaSet=rs0`
- Kafka : `localhost:9092`, topic `meteo.measures`

Arrêt sans supprimer les données : `docker compose stop`
(ne jamais utiliser `docker compose down -v`).

## Avancement

- [x] Sujet et équipe définis, cadrage rédigé
- [ ] Fiche projet envoyée à l'enseignant
- [ ] Collecte archive 12 mois, 8 villes, dans `1_brut/`
- [ ] 24 stations simulées + défauts injectés documentés
- [ ] 6 tables PostgreSQL + 2 collections MongoDB, journaux qualité/nettoyage
- [ ] Replica set + panne avant/pendant/après
- [ ] Entrepôt en étoile, Parquet, DuckDB
- [ ] Kafka → Spark Streaming → mart, latence mesurée
- [ ] DAG Airflow + quality gate
- [ ] Dashboard + démonstration en 3 scènes
- [ ] Rapport final (dépôt 17 décembre 2026)
