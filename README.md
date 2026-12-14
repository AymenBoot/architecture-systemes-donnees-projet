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
    subgraph BATCH["Batch — quotidien / rejeu historique"]
        OM["Open-Meteo Archive<br/>8 villes × 1 h, période figée"] --> ING["Ingestion + génération<br/>24 stations simulées"]
        ING --> QC{"Contrôle qualité<br/>réconciliation"}
        QC -->|valides| CUR["Curated"]
        QC -->|rejets + raison| REJ["Rejected"]
    end
    subgraph STREAM["Streaming — événements"]
        PROD["Producteur replay<br/>--speed 2, emitted_at réel"] -->|"meteo.measures, clé station_id"| K[("Kafka 3.9")]
        K --> SP["Spark Structured Streaming<br/>trigger 10 s, watermark 3 h, dédup event_id"]
    end
    CUR --> PG[("PostgreSQL 16<br/>source / analytics / mart")]
    CUR --> MG[("MongoDB 7 rs0<br/>stations_meta, alertes_log")]
    CUR --> PQ["Parquet publié<br/>DuckDB, historique 12 mois"]
    SP -->|"upserts mart + métriques moyenne/p95"| PG
    SP -->|"alertes, writeConcern majority"| MG
    PG -->|"vues mart, analyst_demo lecture seule"| API["FastAPI"]
    MG -->|"résumé /api/mongo-summary"| API
    PQ -->|"exception ADR-007"| API
    API --> UI["Dashboard React vendorisé<br/>tuiles OSM = seul besoin internet"]
    subgraph CONTROL["Plan de contrôle"]
        AF["Airflow 2.10.5 Docker<br/>DAG 06:00 UTC, quality_gate"] -. orchestre .-> ING
        AF -.-> QC
        SEC["Sécurité : .env hors Git<br/>mart_reader lecture seule"] -.-> API
        LIN["Lignage + ADR<br/>docs/lineage.md, docs/decisions/"] -.-> QC
    end
```

### Choix techniques

| Besoin | Technologie | Rôle |
|---|---|---|
| Historique météo | Open-Meteo Archive | Données horaires réelles, attribution CC BY 4.0 |
| Ingestion et qualité | Python, pandas | Collecte, génération, validation, réconciliation |
| Entrepôt analytique | PostgreSQL 16 | Schémas `source`, `analytics` en étoile et `mart` |
| Documents et alertes | MongoDB 7, replica set `rs0` | Métadonnées stations, journal d'alertes, agrégations |
| Lakehouse léger | Parquet + DuckDB | Historique 12 mois et requêtes analytiques locales |
| Streaming | Kafka 3.9.0 + Spark 3.5.3 (Docker, Java 17 image) | Événements, trigger 10 s, watermark 3 h, déduplication, fenêtres horaires |
| Orchestration | Airflow 2.10.5 (guide : Airflow 3, voir ADR-006) | DAG batch quotidien et `quality_gate` bloquant |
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
| Lignes du mart horaire (période figée) | 280 318 |
| Lignes du mart au total (avec 3 hors période) | 280 321 |
| Événements Kafka rejoués | 5 000 |
| Batch Spark : lus / valides / rejetés | 4 976 / 4 802 / 174 |
| Tâches Airflow réussies | 8 / 8 |

### Lecture des chiffres (écarts expliqués, pas masqués)

- **5 000 envoyés → 4 976 lus :** Spark déduplique sur
  `(event_id, event_ts)` *avant* validation et métriques ; 24 doublons
  ont été retirés. Contrôle : 4 802 valides + 174 rejetés = 4 976.
- **Mart 280 318 au lieu de 280 320 :** le théorique est
  8 villes × 4 variables × 8 760 h = 280 320. Le mart est un
  `GROUP BY` sur les mesures valides : une combinaison
  ville × variable × heure sans aucune mesure valide (3 stations
  rejetées cette heure-là) ne produit pas de ligne. Diagnostic
  exécuté le 2026-12-13 sur la base de démonstration
  (`3_warehouse/sql/07_diagnostic_mart.sql`) : les 2 combinaisons
  absentes sont **Rabat / precipitation / 2026-01-02 10:00 UTC** et
  **Casablanca / humidite / 2026-06-13 03:00 UTC**. La table contient
  en plus **3 lignes hors période figée** (restes de tests), soit
  280 318 + 3 = **280 321 lignes au total**.
- **Latence remesurée : 13,30 s en moyenne pondérée, p95 max
  26,91 s.** Protocole exécuté sur le PC de démonstration dans la nuit
  du 2026-12-13 au 2026-12-14 : Spark démarré d'abord, producteur
  tranche 2026-08-01, `--speed 2 --defects 0.02 --limit 5000`.
  Résultat : 20 micro-batches (batch_id 6 à 25), 4 765 événements lus
  après déduplication, 4 623 valides et 142 rejetés. La cible ≤ 30 s
  est donc atteinte en moyenne pondérée et en p95 maximum. L'ancien
  chiffre de 512,24 s correspondait à un lot unique traité après un
  démarrage tardif de Spark et n'est plus le résultat de référence.
  Reprise checkpoint et idempotence également validées : arrêt de
  Spark, émission de 960 événements d'octobre pendant l'arrêt,
  redémarrage depuis le checkpoint (dernier batch 25 → 29), puis
  rejeu exact des 960 événements sans changement des comptes
  `source.mesure` (824 280), mart (280 321) ni des lots de métriques
  (26). Protocole détaillé :
  [`docs/streaming-test-protocol.md`](docs/streaming-test-protocol.md).
- **Période figée :** 2025-12-07 → 2026-12-06 dans
  `config/project.yaml` ; collecte et génération la lisent par défaut
  pour reproduire ces comptes (`--start/--end/--days` restent possibles
  pour un test, mais changent alors les chiffres).

## Prérequis

Environnement de référence **testé sous Windows CMD** ; équivalents
Linux/macOS indiqués quand ils diffèrent (chemins `/` au lieu de `\`,
`python3`, `cp` au lieu de `copy`, `export VAR=...` au lieu de
`set VAR=...`).

| Composant | Version de référence |
|---|---|
| Python | 3.12 (dépendances : `requirements.txt`, versions exactes dans `requirements.lock.txt`) |
| Docker Desktop / Compose | démarré, « Engine running » |
| PostgreSQL | 16 (image `postgres:16`, port hôte 5434) |
| MongoDB | 7 (image `mongo:7`, replica set `rs0`, ports 27018–27020) |
| Kafka | 3.9.0 (image `apache/kafka:3.9.0`, profil `streaming`, port 9092) |
| Spark | 3.5.3 via image Docker `apache/spark:3.5.3` (Java 17 dans l'image ; Java local seulement si lancement hors Docker) |
| Airflow | 2.10.5 en Docker (pas d'installation native Windows ; écart avec le guide Airflow 3 : ADR-006) |
| Git | pour cloner/pousser |

Internet : nécessaire pour collecter Open-Meteo et pour les tuiles
OpenStreetMap de la carte. Le dashboard lui-même est vendorisé
(aucun CDN) ; hors ligne, les cercles et le classement restent valides.

## Installation

Depuis la racine du projet, sous Windows CMD :

```cmd
copy .env.example .env
python -m pip install -r requirements.txt
docker compose up -d
docker compose ps
```

Linux/macOS : `cp .env.example .env`, `python3 -m pip install -r
requirements.txt`, mêmes commandes Docker.

Puis **éditer `.env`** : remplacer chaque `<...>` par une valeur locale.
Si la base PostgreSQL locale existe déjà, garder son mot de passe
actuel dans `POSTGRES_PASSWORD`/`PGPASSWORD` (le volume ne change pas
de mot de passe tout seul). Aucun mot de passe réel dans Git.

Services locaux :

| Service | Adresse / lancement |
|---|---|
| PostgreSQL 16 | `localhost:5434`, base `projet_bakkour` |
| MongoDB `rs0` | `localhost:27018`, `27019`, `27020` |
| Kafka 3.9.0 (profil `streaming`) | `localhost:9092` (interne Docker : `kafka:29092`) |
| Spark 3.5.3 | conteneur éphémère, commande dans `5_processing/stream/README.md` |
| Airflow 2.10.5 | http://localhost:8081 (stack Docker existante, voir section Airflow) |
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
python 3_warehouse\setup_analyst_demo.py
python -m uvicorn 7_delivery.web.api:app --port 8000
```

`setup_analyst_demo.py` crée/rote le compte `analyst_demo` depuis
`ANALYST_DEMO_PASSWORD` dans `.env` (jamais affiché, jamais dans Git).
Rotation obligatoire : un ancien mot de passe de démonstration a été
committé dans l'historique Git ; le retirer du fichier actuel ne suffit
pas, seul le changement effectif en base le neutralise.

Ouvrir ensuite **http://localhost:8000**.

Le dashboard comprend :

- KPI : moyenne actuelle, ville la plus élevée, taux de rejet K4 et latence K5 ;
- filtres par variable et par ville ;
- courbe des dernières 24 heures avec seuils jaune, orange et rouge ;
- carte OpenStreetMap/Leaflet des 8 villes ;
- classement et instantané de la dernière heure ;
- alertes (vue mart PostgreSQL) et résumé réel MongoDB rs0 ;
- santé du pipeline et lots Spark ;
- historique mensuel Parquet/DuckDB sur 12 mois.

Solution de secours :

```cmd
streamlit run 7_delivery\consumer\app.py
```

## Streaming Kafka et Spark

Ordre correct pour une latence honnête : **Spark d'abord, producteur
ensuite** (protocole complet, reprise checkpoint et requêtes de
métriques moyenne/p95 : `docs/streaming-test-protocol.md`).

```cmd
docker compose --profile streaming up -d kafka
```

Terminal A : lancer Spark (commande Docker complète dans
`5_processing/stream/README.md`, `--starting-offsets latest`).
Terminal B, une fois Spark prêt :

```cmd
python 4_ingestion\scripts\producer_replay.py --speed 2 --defects 0.02 --limit 5000
```

Trigger 10 s, watermark 3 h, déduplication `(event_id, event_ts)`,
checkpoint `5_processing/checkpoints/meteo-stream`. Reprise : Ctrl+C,
relancer la même commande sans supprimer le checkpoint.

## Orchestration Airflow

Airflow **2.10.5** est conservé alors que le guide vise Airflow 3 :
décision, risques et chemin de migration (`airflow.sdk`) dans
[`docs/decisions/ADR-006_airflow_2_10_5_vs_3.md`](docs/decisions/ADR-006_airflow_2_10_5_vs_3.md).
Airflow ne s'installe pas nativement sous Windows : il tourne dans la
stack Docker existante `C:\Users\Vymen\Documents\airflow`
(webserver http://localhost:8081, login local de cette stack).

Le DAG [`dags/meteo_batch_workflow.py`](dags/meteo_batch_workflow.py)
s'exécute chaque jour à 06:00 UTC avec `catchup=False` :

```text
extract → validate → transform → load_warehouse → export_parquet
        → quality_gate → publish → stream_healthcheck
```

`quality_gate` (retries=0) bloque la publication si la réconciliation
qualité échoue. L'override fusionné
`docs/airflow-override-merged.yaml` monte ce projet en
`/opt/airflow/meteo` (`METEO_PROJECT_ROOT=/opt/airflow/meteo`) tout en
conservant le montage Tanger Med existant ; PostgreSQL du projet est
joint via `host.docker.internal:5434`.

Lancement exact (Windows CMD, bases du projet déjà démarrées) :

```cmd
copy docs\airflow-override-merged.yaml C:\Users\Vymen\Documents\airflow\docker-compose.override.yaml
copy dags\meteo_batch_workflow.py C:\Users\Vymen\Documents\airflow\dags\
docker compose --project-directory C:\Users\Vymen\Documents\airflow up -d
docker compose --project-directory C:\Users\Vymen\Documents\airflow ps
docker compose --project-directory C:\Users\Vymen\Documents\airflow exec airflow-scheduler airflow dags unpause meteo_batch_workflow
docker compose --project-directory C:\Users\Vymen\Documents\airflow exec airflow-scheduler airflow dags trigger meteo_batch_workflow
```

Suivi d'un run (remplacer l'identifiant par celui affiché au trigger) :

```cmd
docker compose --project-directory C:\Users\Vymen\Documents\airflow exec airflow-scheduler airflow tasks states-for-dag-run meteo_batch_workflow manual__2026-12-13T11:08:22+00:00
```

Test sans scheduler (équivalent WSL/conteneur) :

```cmd
docker compose --project-directory C:\Users\Vymen\Documents\airflow exec airflow-scheduler airflow dags test meteo_batch_workflow 2026-12-13T06:00:00+00:00
```

Arrêt : `docker compose --project-directory
C:\Users\Vymen\Documents\airflow stop`. Ne pas lancer Airflow en
même temps que Spark/`mon-cluster` sur le portable de démonstration.

## Structure du dépôt

```text
config/                    8 villes + période figée (project.yaml)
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
docs/                      Dictionnaire, lignage, ADR, protocole streaming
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

## Limites

Assumées explicitement plutôt que découvertes par le jury :

- **Airflow 2.10.5, pas Airflow 3** comme le guide : choix documenté
  (ADR-006), migration `airflow.sdk` différée après la soutenance.
- **Latence streaming mesurée en replay** : 13,30 s en moyenne
  pondérée et 26,91 s de p95 maximum sur 20 micro-batches, cible
  ≤ 30 s atteinte dans les conditions du protocole. Cela reste une
  mesure locale sur historique rejoué, pas une garantie de latence
  avec des capteurs réels ni sous charge de production.
- **Streaming de démonstration** : replay d'historique, pas de capteurs
  réels ; un seul broker Kafka, réplication 1, Spark en conteneur
  unique sur un portable. Aucune prétention de haute disponibilité.
- **Stations et défauts simulés** : biais/bruit/défauts injectés à taux
  fixes (graine 42). Les taux de rejet et alertes décrivent ce modèle,
  pas un réseau de stations réel.
- **Déploiement local mono-nœud** : Docker Compose sur une machine,
  volumes locaux, pas de sauvegarde/restauration testée, pas de
  supervision externe, pas de TLS ni d'authentification du dashboard.
- **Secrets locaux** : mots de passe dans `.env` hors Git ; l'ancien
  mot de passe `analyst_demo` présent dans l'historique Git doit être
  roté en base (`setup_analyst_demo.py`), l'historique ne s'efface pas.
- **Carte dépendante d'internet** pour les tuiles OpenStreetMap
  (bibliothèques JS/CSS vendorisées, fond de carte non embarqué) ;
  plan B : cercles/classement hors ligne, captures/vidéo, Streamlit.
- **Historique Parquet lu directement par l'API** : exception à la
  règle « vues publiées », documentée avec sa migration cible (ADR-007).
- **Échelle** : ~845 000 mesures et 5 000 événements de replay valident
  la chaîne, pas un dimensionnement production (partitionnement,
  compaction, rétention Kafka et sharding MongoDB restent théoriques).
- **Noms** : orthographe retenue « Ayman El Khaldi » et encadrant
  « Pr. Issam Bakkour » ; corriger aussi le formulaire de cadrage
  (« el khadi ») côté administration.

## Sources et attribution

- Données météo historiques : [Open-Meteo](https://open-meteo.com/),
  licence CC BY 4.0 — « Weather data by Open-Meteo.com ».
- Fond cartographique : © OpenStreetMap contributors.
- Les stations, leurs biais de mesure et les défauts injectés sont simulés
  par l'équipe avec une graine fixe pour rendre les résultats reproductibles.
