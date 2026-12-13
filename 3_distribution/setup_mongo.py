"""Create MongoDB collections on replica set rs0.

- stations_meta : one flexible document per station (24)
- alertes_log   : historical alerts with context, from curated data
Indexes: station_id, declenchee_a. Writes use writeConcern majority.
Connection: MONGO_URI env var, default local replica set ports.
"""
import argparse
import os
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]
                       / "4_ingestion" / "scripts"))
from meteo_common import ROOT, load_cities  # noqa: E402

DEFAULT_URI = ("mongodb://localhost:27018,localhost:27019,"
               "localhost:27020/?replicaSet=rs0")


def station_docs(stations):
    city_name = {c["code"]: c["nom"] for c in load_cities()}
    docs = []
    for r in stations.itertuples():
        docs.append({
            "_id": r.station_id, "ville": city_name.get(r.ville_code),
            "ville_code": r.ville_code, "statut": r.statut,
            "capteurs": [
                {"variable": "temperature", "precision": 0.1},
                {"variable": "humidite", "precision": 1.0},
                {"variable": "precipitation", "precision": 0.1},
                {"variable": "vent", "precision": 0.5}],
            "calibrations": [{"date": "2025-03-02", "ecart": 0.2},
                             {"date": "2025-09-14", "ecart": -0.1}],
            "options": {"alimentation": "solaire", "reseau": "4G"}})
    return docs


def alert_docs(curated):
    city_name = {c["code"]: c["nom"] for c in load_cities()}
    docs = []
    alerts = curated[curated["niveau_alerte"].notna()]
    for r in alerts.itertuples():
        docs.append({
            "_id": f"{r.event_id}:{r.niveau_alerte}",
            "station_id": r.station_id, "ville": city_name.get(r.ville_code),
            "variable": r.variable, "niveau": r.niveau_alerte,
            "valeur": float(r.valeur), "unite": r.unite,
            "declenchee_a": r.event_ts.to_pydatetime(),
            "contexte": {"fenetre": "1h"},
            "notification": {"canaux": ["dashboard"], "accuse": False}})
    return docs


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stations", default=str(ROOT / "1_brut" / "stations.csv"))
    ap.add_argument("--curated", default=str(
        ROOT / "4_ingestion" / "4_curated" / "mesures_curated.csv.gz"))
    ap.add_argument("--uri", default=os.environ.get("MONGO_URI", DEFAULT_URI))
    ap.add_argument("--db", default="meteo")
    args = ap.parse_args()
    from pymongo import WriteConcern
    from pymongo.operations import ReplaceOne
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from mongo_conn import connect
    client = connect(args.uri)
    db = client[args.db]
    stations = pd.read_csv(args.stations)
    curated = pd.read_csv(args.curated, parse_dates=["event_ts"])
    for name, docs in (("stations_meta", station_docs(stations)),
                       ("alertes_log", alert_docs(curated))):
        coll = db.get_collection(
            name, write_concern=WriteConcern(w="majority", wtimeout=5000))
        if docs:
            coll.bulk_write([ReplaceOne({"_id": d["_id"]}, d, upsert=True)
                             for d in docs])
        coll.create_index("station_id")
        if name == "alertes_log":
            coll.create_index("declenchee_a")
            coll.create_index([("ville", 1), ("declenchee_a", -1)])
        print(f"{name}: {coll.count_documents({})} documents")
    print("replica set members:", len(client.admin.command("hello")
                                     .get("hosts", [])) or "unknown")


if __name__ == "__main__":
    main()
