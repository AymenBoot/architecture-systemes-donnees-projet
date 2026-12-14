# ADR-006 — Airflow 2.10.5 conservé, migration Airflow 3 différée

## Contexte
Le guide du projet (Partie 6) et le README type (Partie 7) visent
**Airflow 3**. L'installation locale validée de bout en bout est
**Airflow 2.10.5** (stack Docker existante dans `Documents\airflow`,
DAG `meteo_batch_workflow` exécuté 8/8 tâches en succès).

## Décision
Conserver Airflow 2.10.5 pour la démonstration. Ne pas migrer la veille
d'une soutenance : une migration majeure non testée risquerait de casser
un pipeline déjà prouvé, pour un gain nul sur les résultats métier.

## Conséquences et écarts assumés
- Le DAG utilise les imports classiques 2.x
  (`from airflow import DAG`, `airflow.operators.python.PythonOperator`,
  `schedule_interval`). Il ne prétend pas être un DAG Airflow 3.
- Airflow ne tourne pas nativement sous Windows : il tourne dans Docker
  (voir README, section Airflow), ce qui est aussi le mode recommandé
  pour Airflow 3.
- Les concepts évalués (DAG, tâches, retries, quality gate bloquant,
  idempotence par intervalle, catchup=False) sont identiques dans les
  deux versions.

## Chemin de migration vers Airflow 3 (après la soutenance)
1. Nouvelle image/stack Airflow 3 dans un dossier séparé, sans toucher
   à la stack 2.10.5 validée.
2. Imports : `from airflow.sdk import DAG` et opérateurs Task SDK
   (`airflow.sdk` / providers), `schedule=` au lieu de
   `schedule_interval=`.
3. Revoir les paramètres dépréciés du DAG et des opérateurs, puis
   `airflow dags test meteo_batch_workflow <date>` dans le conteneur.
4. Rejouer un run complet et comparer les comptes (qualité, mart,
   Parquet) avant de basculer l'override Docker.
5. Risques connus : changements d'API Task SDK, providers à mettre à
   jour, sérialisation des DAGs, variables d'environnement du worker.
