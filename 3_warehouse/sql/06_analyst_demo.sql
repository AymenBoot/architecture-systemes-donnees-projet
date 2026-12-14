-- Compte de connexion lecture seule du dashboard (local uniquement).
-- AUCUN mot de passe dans ce fichier : il est défini/roté par
-- 3_warehouse/setup_analyst_demo.py depuis ANALYST_DEMO_PASSWORD (.env).
-- Ce fichier ne crée que le rôle sans mot de passe utilisable et le grant.
DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='analyst_demo') THEN
    CREATE ROLE analyst_demo LOGIN;
  END IF;
END $$;
GRANT mart_reader TO analyst_demo;
