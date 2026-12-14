-- Diagnostic mart : combinaisons ville x variable x heure manquantes.
-- Théorique sur la période figée : 8 villes x 4 variables x 8760 h
-- = 280 320 lignes. Run de référence : 280 318 (2 combinaisons absentes).
-- Une combinaison est absente du mart quand aucune mesure valide ne la
-- couvre (les 3 stations rejetées pour cette heure/variable : missing,
-- out_of_range, doublon, station inconnue ou late), car le mart est un
-- GROUP BY sur les mesures curated : pas de ligne sans mesure valide.
-- Exécuté le 2026-12-13 sur la base de démonstration : Rabat /
-- precipitation / 2026-01-02 10:00 UTC et Casablanca / humidite /
-- 2026-06-13 03:00 UTC sont les 2 combinaisons absentes ; la table
-- contient 280 318 lignes dans la période, 3 hors période, soit
-- 280 321 au total.
WITH villes(ville) AS (VALUES
  ('Tanger'),('Tétouan'),('Rabat'),('Casablanca'),
  ('Fès'),('Marrakech'),('Agadir'),('Oujda')),
variables(variable) AS (VALUES
  ('temperature'),('humidite'),('precipitation'),('vent')),
heures AS (
  SELECT generate_series(
           TIMESTAMP '2025-12-07 00:00:00+00',
           TIMESTAMP '2026-12-06 23:00:00+00',
           INTERVAL '1 hour') AS window_start),
attendu AS (
  SELECT v.ville, var.variable, h.window_start
  FROM villes v CROSS JOIN variables var CROSS JOIN heures h)
SELECT a.ville, a.variable, a.window_start
FROM attendu a
LEFT JOIN mart.meteo_ville_heure m
  ON m.ville = a.ville AND m.variable = a.variable
 AND m.window_start = a.window_start
WHERE m.ville IS NULL
ORDER BY a.window_start, a.ville, a.variable;

-- Contrôle associé : lignes mart hors période figée (ex. restes du test
-- rapide Tétouan) qui gonfleraient le compte au lieu de l'expliquer.
SELECT COUNT(*) AS lignes_mart_hors_periode
FROM mart.meteo_ville_heure
WHERE window_start < TIMESTAMP '2025-12-07 00:00:00+00'
   OR window_start > TIMESTAMP '2026-12-06 23:00:00+00';
