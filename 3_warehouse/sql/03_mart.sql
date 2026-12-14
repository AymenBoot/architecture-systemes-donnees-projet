-- Schema mart : tables et vues publiees pour le dashboard.
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS mart.meteo_ville_heure (
    ville        TEXT NOT NULL,
    variable     TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    moyenne      NUMERIC(8,2),
    val_min      NUMERIC(8,2),
    val_max      NUMERIC(8,2),
    nb_mesures   INTEGER NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (ville, variable, window_start)
);
CREATE TABLE IF NOT EXISTS mart.pipeline_metrics (
    query_name    TEXT NOT NULL,
    batch_id      BIGINT NOT NULL,
    processed_at  TIMESTAMPTZ NOT NULL,
    nb_lues       INTEGER NOT NULL,
    nb_valides    INTEGER NOT NULL,
    nb_rejetees   INTEGER NOT NULL,
    latence_moy_s NUMERIC(8,2),
    latence_p95_s NUMERIC(8,2),
    PRIMARY KEY (query_name, batch_id)
);
CREATE TABLE IF NOT EXISTS mart.rejets_station_jour (
    station_id TEXT NOT NULL,
    jour       DATE NOT NULL,
    nb_lues    INTEGER NOT NULL,
    nb_rejetees INTEGER NOT NULL,
    PRIMARY KEY (station_id, jour)
);

-- K1 : temperature moyenne par ville et par heure (dernieres 24 h de donnees)
CREATE OR REPLACE VIEW mart.v_meteo_24h AS
SELECT ville, variable, window_start, moyenne, val_min, val_max, nb_mesures
FROM mart.meteo_ville_heure
WHERE window_start >= (SELECT MAX(window_start) FROM mart.meteo_ville_heure)
                      - INTERVAL '24 hours';

-- K2/K3 : alertes avec ville et niveau
CREATE OR REPLACE VIEW mart.v_alertes AS
SELECT a.alerte_id, v.nom AS ville, m.station_id, t.code AS variable,
       s.niveau, m.valeur, t.unite, a.declenchee_a
FROM source.alerte a
JOIN source.mesure m      ON m.event_id = a.event_id
JOIN source.seuil s       ON s.seuil_id = a.seuil_id
JOIN source.type_mesure t ON t.type_mesure_id = m.type_mesure_id
JOIN source.station st    ON st.station_id = m.station_id
JOIN source.ville v       ON v.ville_id = st.ville_id;

-- K4/K5/K6 : sante du pipeline (rejets, latence, fraicheur)
CREATE OR REPLACE VIEW mart.v_qualite_pipeline AS
SELECT
    (SELECT COALESCE(SUM(nb_rejetees),0) FROM mart.rejets_station_jour) AS nb_rejetees,
    (SELECT COALESCE(SUM(nb_lues),0)     FROM mart.rejets_station_jour) AS nb_lues,
    (SELECT AVG(latence_moy_s) FROM mart.pipeline_metrics)              AS latence_moy_s,
    (SELECT latence_p95_s FROM mart.pipeline_metrics
      WHERE latence_p95_s IS NOT NULL
      ORDER BY processed_at DESC LIMIT 1)                               AS latence_p95_s,
    (SELECT MAX(processed_at)  FROM mart.meteo_ville_heure)             AS derniere_maj;

-- Migration additive pour une base deja creee sans latence_p95_s.
ALTER TABLE mart.pipeline_metrics
    ADD COLUMN IF NOT EXISTS latence_p95_s NUMERIC(8,2);
