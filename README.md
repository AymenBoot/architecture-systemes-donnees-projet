# Real-Time Data Pipeline and Analytics Dashboard

## Veille météo temps réel de 8 villes marocaines

Pipeline de données batch et streaming qui collecte, contrôle, stocke et
visualise des mesures météo pour **Tanger, Tétouan, Rabat, Casablanca, Fès,
Marrakech, Agadir et Oujda**.

**Module :** Architecture des systèmes de données  
**Établissement :** École Supérieure de Technologie de Tétouan — Bachelor IDBI  
**Encadrant :** Pr. Issam Bakkour  
**Équipe :** Mostapha Mekaddem (contact), Ayman El Khaldi, Haitam Gmira,
Siraj Eddine Lahriki, Mohammed Ahakam

---

## Aperçu

Le projet combine deux modes de traitement :

- **Batch :** historique météo Open-Meteo sur 12 mois, génération de
  24 stations simulées, contrôle qualité, chargement PostgreSQL/MongoDB et
  export Parquet interrogé avec DuckDB.
- **Streaming :** replay d'événements dans Kafka, traitement Spark Structured
  Streaming, validation, déduplication, agrégations horaires et métriques de
  latence.
- **Orchestration :** DAG Airflow quotidien avec porte qualité bloquante.
- **Restitution :** dashboard professionnel **React + FastAPI** avec KPI,
  courbe 24 h, carte interactive des 8 villes, alertes, santé du pipeline et
  historique 12 mois. Un dashboard Streamlit est conservé comme solution de
  secours.

## Architecture

```mermaid
flowchart LR
    OM[Open-Meteo Archive] --> ING[Ingestion batch]
    ST[24 stations simulées] --> ING
    ING --> CUR[Curated]
    ING --> REJ[Rejected + raison]
    CUR --> PG[(PostgreSQL)]
    CUR --> MG[(MongoDB rs0)]
    CUR --> PQ[Parquet / DuckDB]
    ST --> K[Kafka meteo.measures]
    K --> SP[Spark Structured Streaming]
    SP --> PG
    SP --> MG
    AF[Airflow] -. orchestre .-> ING
    PG --> API[FastAPI lecture seule]
    PQ --> API
    API --> UI[Dashboard React]
```

### Choix techniques

| Besoin | Technologie | Rôle |
|---|---|---|
| Historique météo | Open-Meteo Archive | Données horaires réelles, attribution CC BY 4.0 |
| Ingestion et qualité | Python, pandas | Collecte, génération, validation, réconciliation |
| Entrepôt analytique | PostgreSQL 16 | Schémas `source`, `analytics` en étoile et `mart` |
| Documents et alertes | MongoDB 7, replica set `rs0` | Métadonnées stations, journal d'alertes, agrégations |
| Lakehouse léger | Parquet + DuckDB | Historique 12 mois et requêtes analytiques locales |
| Streaming | Kafka + Spark Structured Streaming | Événements, watermark, déduplication, fenêtres horaires |
| Orchestration | Airflow 2.10.5 | DAG batch quotidien et `quality_gate` bloquant |
| Dashboard | React + FastAPI + Leaflet + Chart.js | KPI, carte, alertes, santé pipeline, historique |
| Sécurité dashboard | Rôle `mart_reader` / compte `analyst_demo` | Accès en lecture seule au schéma `mart` |

## Résultats vérifiés

Exécution complète validée localement le 13 décembre 2026 :

| Indicateur | Résultat |
|---|---:|
| Villes | 8 |
| Stations simulées | 24 |
| Historique collecté | 8 760 heures par ville |
| Mesures générées | 845 165 |
| Mesures acceptées | 824 140 |
| Mesures rejetées | 21 025 |
| Taux de rejet | 2,49 % |
| Alertes détectées | 5 577 |
| Lignes du mart horaire | 280 318 |
| Événements Kafka rejoués | 5 000 |
| Batch Spark : lus / valides / rejetés | 4 976 / 4 802 / 174 |
| Tâches Airflow réussies | 8 / 8 |

> La latence du lot Spark de démonstration est d'environ 512 s parce qu'il
> rejoue des événements historiques. Elle ne représente pas la latence d'un
> capteur temps réel.

## Prérequis

- Docker Desktop démarré
- Python 3.12 et `pip`
- Git
- Une connexion internet pour Open-Meteo et les bibliothèques du dashboard
  chargées par CDN

## Installation

Depuis la racine du projet, sous Windows CMD :

```cmd
copy .env.example .env
python -m pip install -r requirements.txt
python -m pip install fastapi uvicorn
docker compose up -d
docker compose ps
```

Services locaux :

| Service | Adresse |
|---|---|
| PostgreSQL | `localhost:5434`, base `projet_bakkour` |
| MongoDB `rs0` | `localhost:27018`, `27019`, `27020` |
| Kafka, profil streaming | `localhost:9092` |
| Dashboard React/FastAPI | http://localhost:8000 |
| Dashboard Streamlit de secours | http://localhost:8501 |

Connexion MongoDB Compass :

```text
mongodb://localhost:27018,localhost:27019,localhost:27020/?replicaSet=rs0
```

## Exécution du pipeline batch

```cmd
python 4_ingestion\scripts\collect_history.py
python 4_ingestion\scripts\generate_stations.py
python 4_ingestion\scripts\build_curated.py
python 3_warehouse\load_postgres.py
python 3_warehouse\export_parquet.py
python 3_distribution\setup_mongo.py
python 3_distribution\queries_mongo.py
python -m pytest tests -q
```

Le contrôle qualité sépare les mesures valides des rejets motivés :
valeur manquante, valeur hors plage, doublon, station inconnue et événement
en retard. Le journal vérifie toujours :

```text
mesures lues = mesures acceptées + mesures rejetées
```

### Test rapide

```cmd
python 4_ingestion\scripts\collect_history.py --cities TET --start 2026-11-01 --end 2026-11-03 --overwrite
python 4_ingestion\scripts\generate_stations.py --cities TET --days 3
python 4_ingestion\scripts\build_curated.py
```

Résultat de référence : 868 mesures lues, 846 acceptées, 22 rejetées et
réconciliation validée.

## Dashboard professionnel

Créer le compte local de démonstration en lecture seule, puis lancer
l'API et l'interface :

```cmd
docker exec -i bakkour-postgres psql -U postgres -d projet_bakkour < 3_warehouse\sql\06_analyst_demo.sql
python -m uvicorn 7_delivery.web.api:app --port 8000
```

Ouvrir ensuite **http://localhost:8000**.

Le dashboard comprend :

- KPI : moyenne actuelle, ville la plus élevée, taux de rejet K4 et latence K5 ;
- filtres par variable et par ville ;
- courbe des dernières 24 heures avec seuils jaune, orange et rouge ;
- carte OpenStreetMap/Leaflet des 8 villes ;
- classement et instantané de la dernière heure ;
- alertes et vues MongoDB ;
- santé du pipeline et lots Spark ;
- historique mensuel Parquet/DuckDB sur 12 mois.

Solution de secours :

```cmd
streamlit run 7_delivery\consumer\app.py
```

## Streaming Kafka et Spark

Démarrer Kafka uniquement lorsque le batch est prêt :

```cmd
docker compose --profile streaming up -d kafka
python 4_ingestion\scripts\producer_replay.py --limit 5000 --speed 0 --defects 0.02
```

Le lancement du job Spark Structured Streaming est documenté dans
[`5_processing/stream/README.md`](5_processing/stream/README.md).

## Orchestration Airflow

Le DAG [`dags/meteo_batch_workflow.py`](dags/meteo_batch_workflow.py) est
compatible avec Airflow 2.10.5. Il s'exécute chaque jour à 06:00 UTC avec
`catchup=False` :

```text
extract → validate → transform → load_warehouse → export_parquet
        → quality_gate → publish → stream_healthcheck
```

La variable `METEO_PROJECT_ROOT` doit pointer vers la racine du projet dans
l'environnement Airflow. La tâche `quality_gate` bloque la publication si la
réconciliation qualité échoue.

## Structure du dépôt

```text
config/                    Configuration des 8 villes
1_brut/                    Données brutes générées, hors Git
2_propre/                  Données nettoyées
3_distribution/            MongoDB : connexion, setup et requêtes
3_warehouse/               PostgreSQL, SQL, Parquet et DuckDB
4_ingestion/               Collecte, génération, curation et producteur Kafka
5_processing/stream/       Spark Structured Streaming
dags/                      DAG Airflow
7_delivery/web/            Dashboard React + FastAPI
7_delivery/consumer/       Dashboard Streamlit de secours
7_delivery/demo/           Scénario de démonstration
docs/                      Dictionnaire, lignage, ADR et checklists
tests/                     Tests unitaires
rapport/                   Rapport final rédigé par l'équipe
```

## Questions métier couvertes

1. Température moyenne par ville et par heure sur 24 heures.
2. Nombre d'alertes par ville et par jour sur 12 mois.
3. Dépassements de vent par ville et par mois.
4. Pourcentage de mesures rejetées par station et par jour.
5. Latence moyenne entre émission et disponibilité dans le dashboard.

## Arrêt propre

```cmd
docker compose --profile streaming stop
```

Ne pas utiliser `docker compose down -v` : cette commande supprimerait les
volumes et donc les données locales.

## Sources et attribution

- Données météo historiques : [Open-Meteo](https://open-meteo.com/),
  licence CC BY 4.0 — « Weather data by Open-Meteo.com ».
- Fond cartographique : © OpenStreetMap contributors.
- Les stations, leurs biais de mesure et les défauts injectés sont simulés
  par l'équipe avec une graine fixe pour rendre les résultats reproductibles.
