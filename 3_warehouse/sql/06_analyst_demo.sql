-- Compte de connexion lecture seule du dashboard (local uniquement).
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='analyst_demo') THEN
    CREATE ROLE analyst_demo LOGIN PASSWORD 'analyst_demo';
  END IF;
END $$;
GRANT mart_reader TO analyst_demo;
