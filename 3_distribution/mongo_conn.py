"""MongoDB connection helper.

Local Docker replica set members advertise internal hostnames
(mongo1:27017, ...) that the Windows host cannot resolve, so a plain
replica-set URI fails with getaddrinfo errors from the host.
Strategy: try the replica-set URI first (correct inside Docker /
in production); if unreachable, discover the current primary through
the published localhost ports and connect to it directly.
Writes still use writeConcern majority, so replication guarantees
are unchanged.
"""
import os

DEFAULT_URI = ("mongodb://localhost:27018,localhost:27019,"
               "localhost:27020/?replicaSet=rs0")
LOCAL_PORTS = (27018, 27019, 27020)


def connect(uri=None):
    from pymongo import MongoClient
    uri = uri or os.environ.get("MONGO_URI", DEFAULT_URI)
    client = MongoClient(uri, serverSelectionTimeoutMS=2000)
    try:
        client.admin.command("ping")
        return client
    except Exception:
        client.close()
    for port in LOCAL_PORTS:
        direct = MongoClient(f"mongodb://localhost:{port}/",
                             directConnection=True,
                             serverSelectionTimeoutMS=2000)
        try:
            hello = direct.admin.command("hello")
        except Exception:
            direct.close()
            continue
        if hello.get("isWritablePrimary"):
            print(f"[mongo] primary via localhost:{port} (direct)")
            return direct
        direct.close()
    raise RuntimeError(
        "No MongoDB primary reachable on localhost ports "
        f"{LOCAL_PORTS}; is `docker compose up -d` running?")
