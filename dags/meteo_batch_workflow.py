"""Daily batch DAG (Airflow 2.10.5 compatible, classic operators).

extract -> validate -> transform -> load_warehouse -> export_parquet
-> quality_gate (retries=0, blocking) -> publish + stream_healthcheck

Idempotent by data interval: scripts upsert / overwrite deterministically,
so rerunning the same interval gives the same counts.
Set env METEO_PROJECT_ROOT to the project folder on the Airflow host.
"""
import json
import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

ROOT = Path(os.environ.get("METEO_PROJECT_ROOT", Path(__file__).resolve().parents[1]))
PY = sys.executable


def run_script(relpath, *extra):
    cmd = [PY, str(ROOT / relpath), *extra]
    print(" ".join(cmd))
    env = dict(os.environ)
    if os.environ.get("METEO_PROJECT_ROOT"):
        # Inside the Airflow container: PostgreSQL of this project is
        # published on the host at 5434 (Tanger Med uses 5433).
        env.setdefault("PGHOST", "host.docker.internal")
        env["PGPORT"] = "5434"
    subprocess.run(cmd, check=True, cwd=ROOT, env=env)


def extract(ds=None, **_):
    # One day of archive for all cities, in its own dated raw folder
    # so the 12-month archive in 1_brut/archive is never overwritten.
    run_script("4_ingestion/scripts/collect_history.py",
               "--start", ds, "--end", ds, "--overwrite",
               "--out", str(ROOT / "1_brut" / "archive_daily" / ds))


def validate(ds=None, **_):
    archive = ROOT / "1_brut" / "archive_daily" / ds
    files = list(archive.glob("*.json"))
    if not files:
        raise ValueError("no raw archive files - extract failed?")
    for f in files:
        json.loads(f.read_text(encoding="utf-8"))
    print(f"validated {len(files)} raw files")


def transform(**_):
    run_script("4_ingestion/scripts/generate_stations.py")
    run_script("4_ingestion/scripts/build_curated.py")


def load_warehouse(**_):
    run_script("3_warehouse/load_postgres.py")


def export_parquet(**_):
    run_script("3_warehouse/export_parquet.py")


def quality_gate(**_):
    journal = json.loads((ROOT / "4_ingestion" / "logs"
                          / "quality_journal.json").read_text())
    if journal["rows_accepted"] == 0:
        raise ValueError("quality gate: no accepted rows for this interval")
    if journal["rejection_rate_pct"] > 5.0:
        raise ValueError(
            f"quality gate: rejection rate "
            f"{journal['rejection_rate_pct']}% > 5%")
    if not journal["reconciliation_ok"]:
        raise ValueError("quality gate: reconciliation read != "
                         "accepted + rejected")
    print(f"quality gate OK: {journal}")


def publish(**_):
    # Mart views are refreshed by load_warehouse; this task is the
    # explicit publication point the dashboard depends on.
    print("mart views published (v_meteo_24h, v_alertes, "
          "v_qualite_pipeline)")


def stream_healthcheck(**_):
    checkpoint = ROOT / "5_processing" / "checkpoints" / "meteo-stream"
    print("stream checkpoint present:", checkpoint.exists(),
          "- check mart freshness in v_qualite_pipeline (target <= 60 s "
          "during replay)")


default_args = {"owner": "equipe-meteo", "retries": 2,
                "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="meteo_batch_workflow",
    description="Batch meteo quotidien: archive -> curated -> entrepot",
    schedule_interval="0 6 * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args=default_args,
    tags=["meteo", "bakkour"],
) as dag:
    t_extract = PythonOperator(task_id="extract", python_callable=extract)
    t_validate = PythonOperator(task_id="validate", python_callable=validate)
    t_transform = PythonOperator(task_id="transform",
                                 python_callable=transform)
    t_load = PythonOperator(task_id="load_warehouse",
                            python_callable=load_warehouse)
    t_parquet = PythonOperator(task_id="export_parquet",
                               python_callable=export_parquet)
    t_gate = PythonOperator(task_id="quality_gate",
                            python_callable=quality_gate, retries=0)
    t_publish = PythonOperator(task_id="publish", python_callable=publish)
    t_health = PythonOperator(task_id="stream_healthcheck",
                              python_callable=stream_healthcheck)
    (t_extract >> t_validate >> t_transform >> t_load >> t_parquet
     >> t_gate >> [t_publish, t_health])
