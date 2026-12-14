# Job Spark Structured Streaming

## Versions de référence
- Image Docker : `apache/spark:3.5.3` (Spark 3.5.3, Scala 2.12,
  Java 17 embarqué dans l'image — aucun Java local requis).
- Connecteur Kafka aligné : `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`.
- Kafka : `apache/kafka:3.9.0` (profil compose `streaming`).
- Trigger micro-batch : 10 s ; watermark `event_ts` : 3 h ;
  déduplication `(event_id, event_ts)` ; checkpoint
  `5_processing/checkpoints/meteo-stream`.

## Prérequis
- Bases démarrées et schémas chargés : `docker compose up -d`, puis le
  pipeline batch / `load_postgres.py` (voir README racine).
- `.env` rempli (notamment `PGPASSWORD`) : le job le lit, aucun mot de
  passe n'est codé en dur.
- Kafka démarré : `docker compose --profile streaming up -d kafka`.

## Lancer via Docker (recommandé, Windows CMD depuis la racine)
Spark tourne dans le réseau compose : Kafka via `kafka:29092`
(listener INTERNAL), PostgreSQL via `postgres:5432`, MongoDB via les
noms internes du replica set. `--user root` est requis (sinon pip
échoue en *Permission denied* sur `/home/spark`). Le mot de passe
PostgreSQL est passé depuis l'environnement du terminal, pas écrit
dans la commande : charger `.env` d'abord ou définir `PGPASSWORD`
dans la session CMD (`set PGPASSWORD=<valeur locale>`).

```cmd
docker run --rm --name bakkour-spark --user root --network systemes-donnees-projet_default -v "%CD%:/app" -w /app -e PGHOST=postgres -e PGPORT=5432 -e PGDATABASE=projet_bakkour -e PGUSER=postgres -e PGPASSWORD -e MONGO_URI=mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0 --entrypoint bash apache/spark:3.5.3 -c "pip install -q pandas pyarrow psycopg2-binary pymongo PyYAML && /opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 5_processing/stream/spark_stream.py --bootstrap kafka:29092 --starting-offsets latest"
```

Linux/macOS : remplacer `%CD%` par `$(pwd)` et les `\` par `/`.
`--starting-offsets latest` (défaut) ne lit que les nouveaux
événements ; `earliest` relit tout le topic (première validation,
checkpoint neuf). Pour la mesure de latence, **démarrer Spark avant
le producteur** : voir `docs/streaming-test-protocol.md`.

## Lancer en local (optionnel, Java 17 + PySpark requis)
```cmd
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 5_processing\stream\spark_stream.py --bootstrap localhost:9092
```

## Arrêter / reprendre
- Ctrl+C arrête le job. Le checkpoint permet de reprendre sans
  doublon ni perte : ne pas le supprimer pour une reprise normale,
  relancer avec la même commande.
- Nouveau départ complet : arrêter, supprimer
  `5_processing\checkpoints\meteo-stream`, relancer.

## Vérification
- Console : `batch=... read=... valid=... rejected=...
  latency_mean_s=... latency_p95_s=...`
  (`read` est après déduplication : `read = valid + rejected`).
- SQL : `SELECT batch_id, nb_lues, nb_valides, nb_rejetees,
  latence_moy_s, latence_p95_s FROM mart.pipeline_metrics
  ORDER BY processed_at DESC LIMIT 20;`
