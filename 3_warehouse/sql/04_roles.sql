-- Role lecture seule pour le dashboard : SELECT sur mart uniquement.
-- Le mot de passe du compte de connexion se definit hors Git.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mart_reader') THEN
        CREATE ROLE mart_reader NOLOGIN;
    END IF;
END $$;
GRANT USAGE ON SCHEMA mart TO mart_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA mart TO mart_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA mart
    GRANT SELECT ON TABLES TO mart_reader;
-- Test attendu : SELECT sur mart.v_meteo_24h OK,
-- SELECT sur analytics.fact_mesure refuse (permission denied).
