"""Une partition par vue. Une seule écriture remplace son contenu."""
import json
import os
import datetime as dt
from cassandra.cluster import Cluster


def connect():
    db = Cluster([os.getenv("CASSANDRA_HOST", "cassandra")], protocol_version=4)
    s = db.connect()
    s.execute("""CREATE KEYSPACE IF NOT EXISTS souk WITH replication =
               {'class':'SimpleStrategy','replication_factor':1}""")
    s.execute("""CREATE TABLE IF NOT EXISTS souk.views_kpi
               (scope text PRIMARY KEY, payload text)""")
    return db, s


def publish(scope, rows, quality):
    view = dict(rows=[r.asDict() for r in rows], quality=quality,
                updated=dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"))
    db, s = connect()
    try:
        statement = s.prepare("INSERT INTO souk.views_kpi (scope,payload) VALUES (?,?)")
        s.execute(statement, [scope, json.dumps(view)])
    finally:
        db.shutdown()
    print("PUBLISHED", scope, len(rows), quality, flush=True)
    return view


def read(s):
    return {r.scope: json.loads(r.payload)
            for r in s.execute("SELECT scope,payload FROM souk.views_kpi")}
