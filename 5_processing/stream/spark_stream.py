"""Spark Structured Streaming job: Kafka -> validation -> mart/alerts.

Reads topic meteo.measures, parses JSON with an explicit schema,
watermark 3h on event_ts, dedup on (event_id, event_ts), validates
(plausible range, known station/variable), then per micro-batch:
  - valid rows appended to curated Parquet, rejected rows with reason
  - hourly aggregates per city/variable upserted into mart
  - alerts upserted into PostgreSQL + MongoDB (majority)
  - batch metrics (read after dedup/valid/rejected/latency mean+p95)
    into pipeline_metrics; trigger 10 s, checkpoint meteo-stream

IMPORTANT: the Kafka connector package must match the installed
Spark and Scala versions, e.g. for Spark 3.5 / Scala 2.12:
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0
Check `spark-submit --version` first; a mismatch is the classic error.
"""
import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "4_ingestion" / "scripts"))
from meteo_common import VARIABLES, alert_level, load_cities, load_dotenv  # noqa: E402

load_dotenv()

SCHEMA = ("event_id STRING, station_id STRING, variable STRING, "
          "valeur DOUBLE, unite STRING, event_ts STRING, "
          "emitted_at STRING, source STRING")


def pg_connect():
    import psycopg2
    # Explicit PG* variables win over DATABASE_URL: inside Docker,
    # PGHOST=postgres/PGPORT=5432 must override a local DATABASE_URL
    # (localhost:5434) loaded from .env.
    url = os.environ.get("DATABASE_URL")
    if url and "PGHOST" not in os.environ:
        return psycopg2.connect(url)
    return psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5434"),
        dbname=os.environ.get("PGDATABASE", "projet_bakkour"),
        user=os.environ.get("PGUSER", "postgres"),
        password=os.environ["PGPASSWORD"])  # required, no hardcoded default


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--bootstrap",
                    default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default="meteo.measures")
    ap.add_argument("--starting-offsets", default="latest",
                    choices=["latest", "earliest"],
                    help="earliest replays events already in the topic")
    ap.add_argument("--checkpoint",
                    default=str(ROOT / "5_processing" / "checkpoints"))
    args = ap.parse_args()

    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.appName("meteo-stream")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .load()
           .select(F.from_json(F.col("value").cast("string"), SCHEMA)
                   .alias("e")).select("e.*")
           .withColumn("event_ts", F.to_timestamp("event_ts"))
           .withColumn("emitted_at", F.to_timestamp("emitted_at")))
    events = (raw.withWatermark("event_ts", "3 hours")
              .dropDuplicates(["event_id", "event_ts"]))

    known = [f"{c['code']}-S0{i}" for c in load_cities() for i in (1, 2, 3)]
    city_of = {f"{c['code']}-S0{i}": c["nom"]
               for c in load_cities() for i in (1, 2, 3)}
    range_cond = F.lit(False)
    for code, (_, _, lo, hi) in VARIABLES.items():
        range_cond = range_cond | (
            (F.col("variable") == code)
            & F.col("valeur").between(lo, hi))
    checked = events.withColumn(
        "reason",
        F.when(F.col("valeur").isNull(), "missing_value")
         .when(~F.col("variable").isin(list(VARIABLES)), "unknown_variable")
         .when(~F.col("station_id").isin(known), "unknown_station")
         .when(~range_cond, "out_of_range"))
    city_expr = F.create_map([F.lit(x) for kv in city_of.items() for x in kv])
    checked = checked.withColumn("ville", city_expr[F.col("station_id")])

    def process_batch(batch_df, batch_id):
        import pandas as pd
        from psycopg2.extras import execute_values
        pdf = batch_df.toPandas()
        if pdf.empty:
            return
        now = pd.Timestamp.now(tz="UTC")
        valid = pdf[pdf["reason"].isna()].copy()
        rejected = pdf[pdf["reason"].notna()].copy()
        curated_dir = ROOT / "4_ingestion" / "4_curated" / "stream"
        rejected_dir = ROOT / "4_ingestion" / "3_rejected" / "stream"
        curated_dir.mkdir(parents=True, exist_ok=True)
        rejected_dir.mkdir(parents=True, exist_ok=True)
        if len(valid):
            valid.to_parquet(curated_dir / f"batch_{batch_id}.parquet",
                             index=False)
        if len(rejected):
            rejected.to_parquet(rejected_dir / f"batch_{batch_id}.parquet",
                                index=False)
        # Latency = processed_at (now, batch start) - emitted_at (real
        # producer send time). Report mean AND p95 per micro-batch.
        latency = latency_p95 = None
        if len(valid):
            secs = (now - pd.to_datetime(
                valid["emitted_at"], utc=True)).dt.total_seconds()
            latency = float(secs.mean())
            latency_p95 = float(secs.quantile(0.95))
        conn = pg_connect()
        with conn, conn.cursor() as cur:
            if len(valid):
                agg = (valid.assign(window_start=pd.to_datetime(
                           valid["event_ts"], utc=True).dt.floor("h"))
                       .groupby(["ville", "variable", "window_start"])
                       ["valeur"].agg(["mean", "min", "max", "count"])
                       .reset_index())
                execute_values(cur, """
                    INSERT INTO mart.meteo_ville_heure VALUES %s
                    ON CONFLICT (ville, variable, window_start) DO UPDATE SET
                    moyenne=EXCLUDED.moyenne, val_min=EXCLUDED.val_min,
                    val_max=EXCLUDED.val_max,
                    nb_mesures=EXCLUDED.nb_mesures,
                    processed_at=EXCLUDED.processed_at""",
                    [(r.ville, r.variable, r.window_start, round(r.mean, 2),
                      r.min, r.max, int(r.count), now)
                     for r in agg.itertuples()])
                # Alerts: small volume per batch, driver-side is fine.
                cur.execute("SELECT t.code, s.niveau, s.seuil_id "
                            "FROM source.seuil s JOIN source.type_mesure t "
                            "ON t.type_mesure_id = s.type_mesure_id")
                seuil_id = {(c, n): s for c, n, s in cur.fetchall()}
                cur.execute("SELECT code, type_mesure_id "
                            "FROM source.type_mesure")
                type_id = dict(cur.fetchall())
                mesure_rows, alert_rows, mongo_docs = [], [], []
                for r in valid.itertuples():
                    mesure_rows.append(
                        (r.event_id, r.station_id, int(type_id[r.variable]),
                         r.event_ts, float(r.valeur), r.source))
                    niveau = alert_level(r.variable, r.valeur)
                    if niveau:
                        alert_rows.append(
                            (f"{r.event_id}:{niveau}", r.event_id,
                             int(seuil_id[(r.variable, niveau)]), r.event_ts))
                        mongo_docs.append({
                            "_id": f"{r.event_id}:{niveau}",
                            "station_id": r.station_id, "ville": r.ville,
                            "variable": r.variable, "niveau": niveau,
                            "valeur": float(r.valeur), "unite": r.unite,
                            "declenchee_a": pd.Timestamp(
                                r.event_ts).to_pydatetime(),
                            "contexte": {"fenetre": "1h"},
                            "notification": {"canaux": ["dashboard"],
                                             "accuse": False}})
                execute_values(cur, """INSERT INTO source.mesure VALUES %s
                                       ON CONFLICT (event_id) DO NOTHING""",
                               mesure_rows)
                if alert_rows:
                    execute_values(
                        cur, """INSERT INTO source.alerte VALUES %s
                                ON CONFLICT (alerte_id) DO NOTHING""",
                        alert_rows)
                if mongo_docs:
                    try:
                        from pymongo import MongoClient, WriteConcern
                        from pymongo.operations import ReplaceOne
                        uri = os.environ.get(
                            "MONGO_URI",
                            "mongodb://localhost:27018,localhost:27019,"
                            "localhost:27020/?replicaSet=rs0")
                        coll = MongoClient(uri, serverSelectionTimeoutMS=3000)[
                            "meteo"].get_collection(
                                "alertes_log",
                                write_concern=WriteConcern(w="majority"))
                        coll.bulk_write([ReplaceOne({"_id": d["_id"]}, d,
                                                    upsert=True)
                                         for d in mongo_docs])
                    except Exception as exc:  # Mongo down: keep streaming
                        print(f"[warn] mongo alert write failed: {exc}")
            # Additive migration: safe on an existing database, old rows
            # keep latence_p95_s = NULL (not measured at the time).
            cur.execute("ALTER TABLE mart.pipeline_metrics "
                        "ADD COLUMN IF NOT EXISTS latence_p95_s NUMERIC(8,2)")
            execute_values(cur, """
                INSERT INTO mart.pipeline_metrics
                    (query_name, batch_id, processed_at, nb_lues, nb_valides,
                     nb_rejetees, latence_moy_s, latence_p95_s) VALUES %s
                ON CONFLICT (query_name, batch_id) DO NOTHING""",
                [("meteo-stream", int(batch_id), now, int(len(pdf)),
                  int(len(valid)), int(len(rejected)),
                  None if latency is None else round(latency, 2),
                  None if latency_p95 is None else round(latency_p95, 2))])
        print(f"batch={batch_id} read={len(pdf)} valid={len(valid)} "
              f"rejected={len(rejected)} latency_mean_s={latency} "
              f"latency_p95_s={latency_p95}")

    query = (checked.writeStream.outputMode("append")
             .foreachBatch(process_batch)
             .option("checkpointLocation",
                     str(Path(args.checkpoint) / "meteo-stream"))
             .trigger(processingTime="10 seconds")
             .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
