-- Cinq requetes repondant aux cinq questions metier.

-- Q1. Temperature moyenne par ville et par heure, dernieres 24 heures.
SELECT v.nom AS ville, date_trunc('hour', m.event_ts) AS heure,
       ROUND(AVG(m.valeur), 2) AS temperature_moyenne_c
FROM source.mesure m
JOIN source.station st    ON st.station_id = m.station_id
JOIN source.ville v       ON v.ville_id = st.ville_id
JOIN source.type_mesure t ON t.type_mesure_id = m.type_mesure_id
WHERE t.code = 'temperature'
  AND m.event_ts >= (SELECT MAX(event_ts) FROM source.mesure) - INTERVAL '24 hours'
GROUP BY v.nom, heure ORDER BY ville, heure;

-- Q2. Nombre d'alertes par ville et par jour, 12 derniers mois.
SELECT v.nom AS ville, a.declenchee_a::date AS jour, COUNT(*) AS nb_alertes
FROM source.alerte a
JOIN source.mesure m   ON m.event_id = a.event_id
JOIN source.station st ON st.station_id = m.station_id
JOIN source.ville v    ON v.ville_id = st.ville_id
WHERE a.declenchee_a >= (SELECT MAX(declenchee_a) FROM source.alerte)
                        - INTERVAL '12 months'
GROUP BY v.nom, jour ORDER BY ville, jour;

-- Q3. Depassements du seuil jaune de vent, par ville et par mois.
SELECT v.nom AS ville, date_trunc('month', m.event_ts)::date AS mois,
       COUNT(*) AS nb_depassements_vent
FROM source.mesure m
JOIN source.station st    ON st.station_id = m.station_id
JOIN source.ville v       ON v.ville_id = st.ville_id
JOIN source.type_mesure t ON t.type_mesure_id = m.type_mesure_id
JOIN source.seuil s       ON s.type_mesure_id = t.type_mesure_id
                         AND s.niveau = 'jaune'
WHERE t.code = 'vent' AND m.valeur >= s.valeur_seuil
GROUP BY v.nom, mois ORDER BY ville, mois;

-- Q4. Pourcentage de mesures rejetees, par station et par jour.
-- (alimente par le journal de qualite via mart.rejets_station_jour)
SELECT station_id, jour, nb_lues, nb_rejetees,
       ROUND(100.0 * nb_rejetees / NULLIF(nb_lues, 0), 2) AS pct_rejet
FROM mart.rejets_station_jour
ORDER BY jour, station_id;

-- Q5. Latence moyenne emission -> affichage, par heure.
-- La latence est mesuree par le job Spark Streaming
-- (processed_at - emitted_at) et stockee dans mart.pipeline_metrics.
SELECT date_trunc('hour', processed_at) AS heure,
       ROUND(AVG(latence_moy_s), 2) AS latence_moyenne_s,
       SUM(nb_lues) AS messages_lus
FROM mart.pipeline_metrics
GROUP BY heure ORDER BY heure;
