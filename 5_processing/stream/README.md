# Job Spark Structured Streaming

## Prerequis
- Kafka demarre : `docker compose --profile streaming up -d kafka`
- PostgreSQL + MongoDB demarres, schemas charges (load_postgres.py)
- PySpark installe, connecteur Kafka aligne sur Spark/Scala :
  verifier `spark-submit --version`, puis choisir le package
  `org.apache.spark:spark-sql-kafka-0-10_<scala>:<spark>`
  (exemple Spark 3.5 / Scala 2.12 ci-dessous).

## Lancer (CMD, depuis la racine du projet)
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
