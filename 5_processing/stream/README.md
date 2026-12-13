# Job Spark Structured Streaming

## Prerequis
- Kafka demarre : `docker compose --profile streaming up -d kafka`
- PostgreSQL + MongoDB demarres, schemas charges (load_postgres.py)
- PySpark installe, connecteur Kafka aligne sur Spark/Scala :
  verifier `spark-submit --version`, puis choisir le package
  `org.apache.spark:spark-sql-kafka-0-10_<scala>:<spark>`
  (exemple Spark 3.5 / Scala 2.12 ci-dessous).

## Lancer via Docker (sans Java local, CMD depuis la racine)
Spark tourne dans le reseau compose : Kafka via `kafka:29092`
(listener INTERNAL), PostgreSQL via `postgres:5432`, MongoDB via
les noms internes du replica set. `--starting-offsets earliest`
rejoue les evenements deja dans le topic (premiere validation).
Image `apache/spark:3.5.3` avec `--user root` (sinon pip echoue en
Permission denied sur /home/spark), sur le reseau du projet, projet monte en
`/app`, variables `PGHOST=postgres`, `PGPORT=5432`,
`MONGO_URI=mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0`,
dependances Python du driver installees dans le conteneur
(`pandas pyarrow psycopg2-binary pymongo PyYAML`), puis :
`spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
5_processing/stream/spark_stream.py --bootstrap kafka:29092
--starting-offsets earliest`.

## Lancer en local (CMD, depuis la racine du projet)
```cmd
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 5_processing\stream\spark_stream.py
```
Sans spark-submit, avec pyspark pip :
```cmd
set PYSPARK_SUBMIT_ARGS=--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 pyspark-shell
python 5_processing\stream\spark_stream.py
```

## Arreter / reprendre
- Ctrl+C arrete le job. Le checkpoint dans
  `5_processing/checkpoints/meteo-stream` permet de reprendre sans
  doublon ni perte : ne pas le supprimer pour une reprise normale.
- Nouveau depart complet : arreter, supprimer le checkpoint, relancer.

## Verification
- Console : `batch=... read=... valid=... rejected=... latency_s=...`
- SQL : `SELECT * FROM mart.pipeline_metrics ORDER BY processed_at DESC;`
