-- Schema analytics : entrepot en etoile.
-- Grain de fact_mesure : une mesure d'une variable, une station, un instant.
CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key    INTEGER PRIMARY KEY,          -- AAAAMMJJ
    full_date   DATE NOT NULL UNIQUE,
    year_num    INTEGER NOT NULL,
    month_num   INTEGER NOT NULL,
    quarter_num INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS analytics.dim_heure (
    heure_key SMALLINT PRIMARY KEY CHECK (heure_key BETWEEN 0 AND 23)
);
CREATE TABLE IF NOT EXISTS analytics.dim_station (
    station_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    station_id  TEXT NOT NULL UNIQUE,
    ville       TEXT,
    region      TEXT,
    statut      TEXT
);
CREATE TABLE IF NOT EXISTS analytics.dim_type_mesure (
    type_mesure_key BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code            TEXT NOT NULL UNIQUE,
    libelle         TEXT,
    unite           TEXT
);
CREATE TABLE IF NOT EXISTS analytics.fact_mesure (
    event_id        TEXT PRIMARY KEY,
    date_key        INTEGER NOT NULL REFERENCES analytics.dim_date(date_key),
    heure_key       SMALLINT NOT NULL REFERENCES analytics.dim_heure(heure_key),
    station_key     BIGINT NOT NULL REFERENCES analytics.dim_station(station_key),
    type_mesure_key BIGINT NOT NULL REFERENCES analytics.dim_type_mesure(type_mesure_key),
    valeur          NUMERIC(8,2) NOT NULL,
    niveau_alerte   TEXT CHECK (niveau_alerte IN ('jaune','orange','rouge'))
);
