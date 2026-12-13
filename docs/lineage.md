# Lignage (exemple K1, a completer par l'equipe)

API Open-Meteo archive
-> 1_brut/archive/{CODE}.json (brut immuable)
-> generate_stations.py -> 1_brut/mesures_stations.csv.gz
-> build_curated.py -> 4_ingestion/4_curated (+ 3_rejected avec raison)
-> load_postgres.py -> source.mesure -> analytics.fact_mesure
-> mart.meteo_ville_heure -> mart.v_meteo_24h -> dashboard Streamlit

Flux temps reel :
mesures -> producer_replay.py -> Kafka meteo.measures
-> spark_stream.py (watermark, dedup, validation)
-> mart.meteo_ville_heure + source.alerte + MongoDB alertes_log
-> dashboard

Orchestration batch : dags/meteo_batch_workflow.py
(extract -> validate -> transform -> load -> parquet -> quality_gate
-> publish + stream_healthcheck)
