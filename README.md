# Real-Time Data Pipeline and Analytics Dashboard

Veille meteo temps reel de 8 villes marocaines : Tanger, Tetouan, Rabat,
Casablanca, Fes, Marrakech, Agadir, Oujda.

Module "Architecture des systemes de donnees" - EST Tetouan - Bachelor IDBI
Equipe : Mostapha Mekaddem (contact), Ayman El Khaldi, Haitam Gmira,
Siraj Eddine Lahriki, Mohammed Ahakam.

Source meteo : Open-Meteo archive API (CC BY 4.0, "Weather data by
Open-Meteo.com"). Stations : simulees par l'equipe (graine fixe).

## Architecture
Archive Open-Meteo + stations simulees
-> ingestion batch (raw -> curated / rejected avec raison)
-> PostgreSQL (source / analytics etoile / mart) + MongoDB replica set rs0
-> Parquet + DuckDB ; flux Kafka `meteo.measures` -> Spark Structured
Streaming -> mart + alertes ; orchestration Airflow ; dashboard Streamlit.

## Prerequis
- Docker Desktop demarre ("Engine running")
- Python 3.12, pip
- NE JAMAIS lancer tout en meme temps sur un portable fragile :
  profils un par un, `docker compose stop` pour arreter,
  jamais `docker compose down -v` (supprime les donnees).

## Installation (Windows CMD, depuis la racine du projet)
```cmd
copy .env.example .env
python -m pip install -r requirements.txt
docker compose up -d
docker compose ps
```
PostgreSQL : localhost:5434, base projet_bakkour.
MongoDB rs0 : localhost:27018, 27019, 27020
(Compass : mongodb://localhost:27018,localhost:27019,localhost:27020/?replicaSet=rs0)

## Ordre d'execution exact
```cmd
python 4_ingestion\scripts\collect_history.py
python 4_ingestion\scripts\generate_stations.py
python 4_ingestion\scripts\build_curated.py
python 3_warehouse\load_postgres.py
python 3_warehouse\export_parquet.py
python 3_distribution\setup_mongo.py
python 3_distribution\queries_mongo.py
python -m pytest tests -q
streamlit run 7_delivery\consumer\app.py
```
Test rapide (1 ville, 3 jours) :
```cmd
python 4_ingestion\scripts\collect_history.py --cities TET --start 2026-11-01 --end 2026-11-03 --overwrite
python 4_ingestion\scripts\generate_stations.py --cities TET --days 3
python 4_ingestion\scripts\build_curated.py
```
Resultat verifie sur cet echantillon : 868 mesures lues,
846 acceptees, 22 rejetees (9 missing, 4 out_of_range, 4 duplicates,
3 unknown_station, 2 late), reconciliation OK.
Ordre de grandeur complet (8 villes, 12 mois) : ~840 000 mesures,
24 stations, ~2,5 % de rejets injectes.

## Streaming (profil separe, quand le batch est pret)
```cmd
docker compose --profile streaming up -d kafka
python 4_ingestion\scripts\producer_replay.py --dry-run --limit 3 --speed 0
```
Puis job Spark : voir 5_processing/stream/README.md
(connecteur Kafka a aligner sur les versions Spark/Scala installees).

## Airflow
DAG `dags/meteo_batch_workflow.py` (compatible Airflow 2.10.5),
quotidien 06:00 UTC, catchup=False, quality_gate bloquant.
Definir METEO_PROJECT_ROOT vers ce dossier dans l'environnement Airflow.

## Structure
```text
config/cities.yaml        8 villes
1_brut/                   archive brute + CSV generes (hors Git)
2_propre/                 donnees nettoyees
3_distribution/           MongoDB : setup, requetes, choix CP/AP
3_warehouse/sql/          schemas source/analytics/mart, roles, 5 requetes
3_warehouse/lake/         export Parquet (hors Git)
4_ingestion/scripts/      collecte, generation, curation, producteur Kafka
4_ingestion/3_rejected/   rejets avec raison (hors Git)
4_ingestion/4_curated/    mesures validees (hors Git)
4_ingestion/logs/         journaux qualite/nettoyage (hors Git)
5_processing/stream/      job Spark Structured Streaming
dags/                     DAG Airflow
7_delivery/consumer/      dashboard Streamlit
7_delivery/demo/          demonstration en 3 scenes
docs/                     dictionnaire, lignage, ADR, checklist
tests/                    tests unitaires validation/seuils/defauts
rapport/                  rapport final (redige par l'equipe)
```

## Verification
- `4_ingestion/logs/quality_journal.json` : read = accepted + rejected
- SQL : `SELECT COUNT(*) FROM source.mesure;` puis les 5 requetes de
  `3_warehouse/sql/05_queries.sql`
- MongoDB : `stations_meta` = 24 documents, index station_id/declenchee_a
- Role mart_reader : SELECT mart OK, SELECT analytics refuse
