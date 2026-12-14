# Protocole de test streaming — latence, micro-batches, reprise checkpoint

Objectif : mesurer une latence honnête (cible ≤ 30 s) et prouver la
reprise sans doublon ni perte. **Spark d'abord, producteur ensuite** :
l'ancien chiffre de 512,24 s vient d'un lot unique traité longtemps
après l'émission (Spark démarré après le producteur, `--speed 0`) ; ce
n'est ni une latence capteur ni la cible atteinte.

Résultat du protocole exécuté sur le PC de démonstration dans la nuit
du 2026-12-13 au 2026-12-14, tranche 2026-08-01, Spark prêt avant le
producteur `--speed 2 --defects 0.02 --limit 5000` : 20 micro-batches
(batch_id 6 à 25), 4 765 lus après déduplication, 4 623 valides,
142 rejetés, latence moyenne pondérée **13,30 s**, p95 maximum
**26,91 s**. Reprise checkpoint validée après arrêt de Spark et
émission de 960 événements d'octobre pendant l'arrêt (dernier batch
25 → 29) ; rejeu exact de ces 960 événements sans changement des
comptes source (824 280), mart (280 321) ni des lots de métriques
(26), donc sans doublon.

## Définitions
- `event_ts` : heure historique de la mesure (replay).
- `emitted_at` : horloge réelle, tamponnée par le producteur juste
  avant `producer.send()` (après l'attente de pacing).
- `processed_at` : début du micro-batch Spark qui traite l'événement.
- Latence = `processed_at - emitted_at`, moyenne **et p95** par lot
  (`latence_moy_s`, `latence_p95_s` dans `mart.pipeline_metrics`).
- Trigger Spark : micro-batch toutes les **10 s**
  (`trigger(processingTime="10 seconds")`).
- Watermark : **3 h** sur `event_ts` ; déduplication
  `dropDuplicates(event_id, event_ts)` avant validation/métriques.
  Donc `nb_lues` = événements après déduplication, et
  `nb_lues = nb_valides + nb_rejetees`. Exemple du premier run :
  5 000 envoyés → 4 976 lus (24 doublons `event_id` retirés),
  4 802 valides + 174 rejetés = 4 976.
- Checkpoint : `5_processing/checkpoints/meteo-stream`
  (offsets Kafka + état de déduplication/watermark).

## Préparation (Windows CMD, racine du projet)
```cmd
docker compose up -d
docker compose --profile streaming up -d kafka
docker compose ps
```
PostgreSQL/MongoDB/Kafka doivent être `Up`. Ne pas lancer Airflow ni
`mon-cluster` en même temps sur le portable de démonstration.

## Étape 1 — Spark d'abord (terminal A)
Lancer le job Spark Docker de `5_processing/stream/README.md` avec
`--starting-offsets latest` (défaut) et attendre qu'il soit prêt
(logs Spark, aucun batch ou batches vides). Garder ce terminal ouvert.

## Étape 2 — Producteur à vitesse réelle de démo (terminal B)
```cmd
python 4_ingestion\scripts\producer_replay.py --from 2026-11-01 --speed 2 --defects 0.02 --limit 5000
```
`--from 2026-11-01` choisit une tranche non encore streamée, pour
éviter la déduplication des `event_id` déjà streamés (juin, août, septembre et octobre 2026 ont été utilisés pendant les tests). `--speed 2`
= une heure simulée toutes les 2 s. Avec 24 stations ×
4 variables = 96 événements par heure simulée, 5 000 événements
couvrent ~52 heures simulées, soit ~104 s d'émission : on doit voir
**plusieurs micro-batches** (trigger 10 s), pas un seul lot.

## Étape 3 — Relevé latence moyenne + p95
```cmd
docker exec bakkour-postgres psql -U postgres -d projet_bakkour -c "SELECT batch_id, processed_at, nb_lues, nb_valides, nb_rejetees, latence_moy_s, latence_p95_s FROM mart.pipeline_metrics ORDER BY processed_at DESC LIMIT 20;"
docker exec bakkour-postgres psql -U postgres -d projet_bakkour -c "SELECT COUNT(*) AS lots, SUM(nb_lues) AS lus, SUM(nb_valides) AS valides, SUM(nb_rejetees) AS rejetes, ROUND(AVG(latence_moy_s),2) AS latence_moyenne_des_lots, MAX(latence_p95_s) AS p95_max FROM mart.pipeline_metrics WHERE processed_at > now() - interval '30 minutes';"
```
Critère : chaque lot récent a `latence_moy_s` et `latence_p95_s`
renseignés ; comparer au seuil de 30 s sans arrondir le verdict.
Noter aussi les rejets par raison dans les fichiers
`4_ingestion/3_rejected/stream/batch_*.parquet` (défauts injectés :
`out_of_range`, `unknown_station`, événements en retard filtrés par le
watermark de 3 h).

## Étape 4 — Reprise depuis checkpoint (scène 3 de démo)
1. Compter avant arrêt :
```cmd
docker exec bakkour-postgres psql -U postgres -d projet_bakkour -c "SELECT (SELECT COUNT(*) FROM source.mesure) AS mesures, (SELECT COUNT(*) FROM mart.meteo_ville_heure) AS mart, (SELECT COUNT(*) FROM mart.pipeline_metrics) AS lots;"
```
2. Arrêter Spark proprement (Ctrl+C dans le terminal A). Ne pas
   supprimer le checkpoint.
3. Émettre un petit lot pendant l'arrêt :
```cmd
python 4_ingestion\scripts\producer_replay.py --from 2026-12-01 --speed 0 --defects 0 --limit 960
```
4. Relancer Spark avec **exactement la même commande** (même
   checkpoint, `--starting-offsets latest` : les offsets du checkpoint
   priment). Il doit traiter les événements émis pendant l'arrêt.
5. Recompter (même requête qu'au point 1) : `mesures` augmente des
   seuls événements valides nouveaux, aucun doublon (`event_id` est la
   clé de `source.mesure`, upsert `ON CONFLICT DO NOTHING`), les lots
   reprennent avec des `batch_id` croissants.
6. Rejouer le même producteur une seconde fois : les comptes
   `source.mesure`/`mart` ne doivent pas gonfler (déduplication
   `event_id` + upserts idempotents).

## Étape 5 — Arrêt propre
Ctrl+C sur Spark et le producteur, puis :
```cmd
docker compose --profile streaming stop
```
Jamais `docker compose down -v` (supprime les volumes/données).
Réinitialisation complète du streaming uniquement : arrêter Spark,
supprimer `5_processing\checkpoints\meteo-stream`, relancer avec
`--starting-offsets earliest` si on veut relire le topic.
