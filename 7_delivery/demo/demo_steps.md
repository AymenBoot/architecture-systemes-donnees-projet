# Demonstration en 3 scenes (10 min + 5 min questions)

Preparation : Docker Desktop demarre, `.env` cree depuis `.env.example`,
donnees chargees (voir README), captures de secours pretes.

## Scene 1 - Run normal
1. `docker compose up -d` puis `docker compose ps`
2. `docker compose --profile streaming up -d kafka`
3. Terminal A : lancer le job Spark (voir 5_processing/stream/README.md)
4. Terminal B : `python 4_ingestion\scripts\producer_replay.py --speed 2 --limit 5000`
5. `streamlit run 7_delivery\consumer\app.py`
Preuve : messages Kafka, lignes curated, courbe qui bouge,
latence et fraicheur affichees dans "Sante du pipeline".

## Scene 2 - Panne controlee
1. Producteur avec defauts :
   `python 4_ingestion\scripts\producer_replay.py --speed 2 --defects 0.05 --limit 5000`
   Preuve : rejets avec raison (out_of_range, unknown_station, late).
2. Casser une regle puis lancer le DAG (quality_gate doit echouer,
   publish ne s'execute pas) :
   `airflow dags test meteo_batch_workflow 2026-12-13T06:00:00+00:00`
   (exemple de regle cassee : taux de rejet > 5 % via --defects eleve
   suivi de build_curated, ou journal de qualite modifie - a choisir
   et documenter par l'equipe avant la soutenance.)

## Scene 3 - Reprise
1. Corriger la donnee / relancer sans defauts.
2. Arreter Spark (Ctrl+C), le relancer : reprise depuis checkpoint.
3. Relancer le meme intervalle Airflow : memes comptes, aucun doublon.
   Verifier avant/apres :
   `SELECT COUNT(*) FROM source.mesure;`
   `SELECT COUNT(*) FROM mart.meteo_ville_heure;`

## Remise a zero (reset)
- Arreter les producteurs et Spark (Ctrl+C).
- `docker compose stop` (jamais `docker compose down -v`).
- Reprise propre du streaming : supprimer
  `5_processing\checkpoints\meteo-stream` puis relancer Spark.
- Plan B : captures/video de chaque scene preparees a l'avance.
