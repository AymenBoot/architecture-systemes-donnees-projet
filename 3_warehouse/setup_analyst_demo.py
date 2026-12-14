"""Create/rotate the read-only dashboard account analyst_demo.

Reads ANALYST_DEMO_PASSWORD (or DASH_PASSWORD) from the environment or
the project .env -- never from Git, never printed. Run after changing
the password in .env; this also rotates the old password that was once
committed in 06_analyst_demo.sql (Git history keeps it, so rotation is
mandatory, not optional).

Windows CMD, from project root:
    python 3_warehouse/setup_analyst_demo.py
Linux/macOS:
    python3 3_warehouse/setup_analyst_demo.py
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]
                       / "4_ingestion" / "scripts"))
from meteo_common import load_dotenv  # noqa: E402

load_dotenv()


def main():
    password = (os.environ.get("ANALYST_DEMO_PASSWORD")
                or os.environ.get("DASH_PASSWORD"))
    if not password or password.startswith("<"):
        raise SystemExit(
            "ANALYST_DEMO_PASSWORD absent: definir un mot de passe local "
            "dans .env (voir .env.example), puis relancer.")
    admin_password = os.environ.get("PGPASSWORD")
    if not admin_password or admin_password.startswith("<"):
        raise SystemExit("PGPASSWORD absent: le definir dans .env.")
    import psycopg2
    from psycopg2 import sql
    conn = psycopg2.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=os.environ.get("PGPORT", "5434"),
        dbname=os.environ.get("PGDATABASE", "projet_bakkour"),
        user=os.environ.get("PGUSER", "postgres"),
        password=admin_password, connect_timeout=5)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname='analyst_demo'")
        if cur.fetchone() is None:
            cur.execute("CREATE ROLE analyst_demo LOGIN")
        # ALTER ... PASSWORD also performs the rotation of any old value.
        cur.execute(sql.SQL("ALTER ROLE analyst_demo WITH LOGIN PASSWORD %s"),
                    [password])
        cur.execute("GRANT mart_reader TO analyst_demo")
    conn.close()
    print("[ok] analyst_demo pret (lecture seule mart_reader), "
          "mot de passe defini depuis .env (non affiche)")


if __name__ == "__main__":
    main()
