-- Schema source : 6 tables de reference et de mesures validees.
CREATE SCHEMA IF NOT EXISTS source;

CREATE TABLE IF NOT EXISTS source.ville (
    ville_id  SMALLINT PRIMARY KEY,
    code      TEXT NOT NULL UNIQUE,
    nom       TEXT NOT NULL,
    region    TEXT,
    latitude  NUMERIC(6,3),
    longitude NUMERIC(6,3)
);
CREATE TABLE IF NOT EXISTS source.station (
    station_id        TEXT PRIMARY KEY,
    ville_id          SMALLINT NOT NULL REFERENCES source.ville(ville_id),
    nom               TEXT,
    statut            TEXT,
    date_installation DATE
);
CREATE TABLE IF NOT EXISTS source.type_mesure (
    type_mesure_id SMALLINT PRIMARY KEY,
    code           TEXT NOT NULL UNIQUE,
    libelle        TEXT,
    unite          TEXT NOT NULL,
    min_plausible  NUMERIC,
    max_plausible  NUMERIC
);
CREATE TABLE IF NOT EXISTS source.seuil (
    seuil_id       SMALLINT PRIMARY KEY,
    type_mesure_id SMALLINT NOT NULL REFERENCES source.type_mesure(type_mesure_id),
    niveau         TEXT NOT NULL CHECK (niveau IN ('jaune','orange','rouge')),
    valeur_seuil   NUMERIC NOT NULL,
    UNIQUE (type_mesure_id, niveau)
);
CREATE TABLE IF NOT EXISTS source.mesure (
    event_id       TEXT PRIMARY KEY,
    station_id     TEXT NOT NULL REFERENCES source.station(station_id),
    type_mesure_id SMALLINT NOT NULL REFERENCES source.type_mesure(type_mesure_id),
    event_ts       TIMESTAMPTZ NOT NULL,
    valeur         NUMERIC(8,2) NOT NULL,
    origine        TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS source.alerte (
    alerte_id     TEXT PRIMARY KEY,
    event_id      TEXT NOT NULL REFERENCES source.mesure(event_id),
    seuil_id      SMALLINT NOT NULL REFERENCES source.seuil(seuil_id),
    declenchee_a  TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_mesure_event_ts ON source.mesure(event_ts);
CREATE INDEX IF NOT EXISTS idx_mesure_station  ON source.mesure(station_id);
