"""Five MongoDB queries (the 5th is an aggregation pipeline)."""
import argparse
import os
import sys
from pathlib import Path

DEFAULT_URI = ("mongodb://localhost:27018,localhost:27019,"
               "localhost:27020/?replicaSet=rs0")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--uri", default=os.environ.get("MONGO_URI", DEFAULT_URI))
    ap.add_argument("--db", default="meteo")
    args = ap.parse_args()
    from pymongo import ReadPreference
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from mongo_conn import connect
    client = connect(args.uri)
    db = client[args.db]
    # Dashboard reads: AP (secondary preferred). Alert check: CP (primary).
    ap_db = db.with_options(read_preference=ReadPreference.SECONDARY_PREFERRED)
    cp_db = db.with_options(read_preference=ReadPreference.PRIMARY)

    print("Q1 stations actives par ville:")
    for d in ap_db.stations_meta.aggregate([
            {"$match": {"statut": "actif"}},
            {"$group": {"_id": "$ville", "n": {"$sum": 1}}},
            {"$sort": {"_id": 1}}]):
        print(" ", d)
    print("Q2 alertes rouges (10 dernieres):")
    for d in cp_db.alertes_log.find({"niveau": "rouge"}) \
            .sort("declenchee_a", -1).limit(10):
        print(" ", d["_id"], d["valeur"], d["unite"])
    print("Q3 alertes par niveau:")
    for d in ap_db.alertes_log.aggregate([
            {"$group": {"_id": "$niveau", "n": {"$sum": 1}}}]):
        print(" ", d)
    print("Q4 station avec le plus d'alertes:")
    for d in ap_db.alertes_log.aggregate([
            {"$group": {"_id": "$station_id", "n": {"$sum": 1}}},
            {"$sort": {"n": -1}}, {"$limit": 1}]):
        print(" ", d)
    print("Q5 (aggregation) alertes par ville et par mois:")
    for d in ap_db.alertes_log.aggregate([
            {"$group": {"_id": {"ville": "$ville",
                                "mois": {"$dateToString": {
                                    "format": "%Y-%m",
                                    "date": "$declenchee_a"}}},
                        "n": {"$sum": 1}}},
            {"$sort": {"_id.ville": 1, "_id.mois": 1}}]):
        print(" ", d)


if __name__ == "__main__":
    main()
