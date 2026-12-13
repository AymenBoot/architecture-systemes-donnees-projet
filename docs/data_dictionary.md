# Dictionnaire de donnees (a completer : proprietaire par jeu)

Source meteo : Open-Meteo archive API, licence CC BY 4.0,
attribution "Weather data by Open-Meteo.com".
Stations : simulees par l'equipe (graine fixe), declarees comme telles.

## Evenement (Kafka meteo.measures, CSV mesures)
| Champ | Type | Unite | Sens |
|---|---|---|---|
| event_id | texte | - | station:variable:heure source, stable |
| station_id | texte | - | ex. TNG-S01 |
| variable | texte | - | temperature / humidite / precipitation / vent |
| valeur | nombre | selon variable | mesure |
| unite | texte | degC, %, mm, km/h | |
| event_ts | horodatage UTC | - | la mesure a eu lieu |
| emitted_at | horodatage UTC | - | le producteur a envoye |
| source | texte | - | replay / live / injected |

## PostgreSQL
- source.ville / station / type_mesure / seuil : reference
- source.mesure : mesures validees (grain = event_id)
- source.alerte : depassement du seuil le plus haut
- analytics.fact_mesure + dim_date/heure/station/type_mesure : etoile
- mart.meteo_ville_heure : moyenne/min/max par ville, variable, heure
- mart.pipeline_metrics : lus/valides/rejetes/latence par micro-batch
- mart.rejets_station_jour : base du KPI taux de rejet (Q4)
- Vues dashboard : v_meteo_24h, v_alertes, v_qualite_pipeline

## MongoDB (base meteo)
- stations_meta : fiche flexible par station (capteurs, calibrations)
- alertes_log : alerte + contexte + notification

## KPI
| KPI | Formule | Unite | Objectif |
|---|---|---|---|
| K1 temperature moyenne | AVG par ville/heure, 24 h | degC | - |
| K2 alertes | COUNT par ville/jour/niveau, 12 mois | alertes | - |
| K3 depassements vent | COUNT vent >= seuil jaune, par ville/mois | mesures | - |
| K4 taux de rejet | rejetees / lues x 100, par station/jour | % | < 5 % |
| K5 latence | processed_at - emitted_at, moyenne/heure | s | moy <= 30, p95 <= 60 |
| K6 fraicheur | maintenant - MAX(processed_at) | s | <= 60 |
