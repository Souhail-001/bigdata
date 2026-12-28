"""Vérification indépendante en Python standard de tous les agrégats historiques."""
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import sys
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[1]


def reference():
    cities = {"Sfax", "Tunis", "Sousse", "Bizerte", "Medenine", "Gabes"}
    tally = defaultdict(lambda: [0, 0, 0])
    seen = set()
    n = invalid = copies = size = 0
    digest = hashlib.sha256()
    with gzip.open(ROOT/"data/novembre.jsonl.gz", "rb") as f:
        for line in f:
            digest.update(line)
            size += len(line)
            n += 1
            r = json.loads(line)
            if r["amount"] < 1 or r["city"] not in cities or not r["ts"].startswith("2026-11-"):
                invalid += 1
                continue
            if r["id"] in seen:
                copies += 1
                continue
            seen.add(r["id"])
            cell = tally[r["ts"][:10]+" 00:00", r["city"]]
            cell[0] += 1
            if r["status"] == "REFUSED":
                cell[1] += 1
            else:
                cell[2] += r["amount"]
    assert digest.hexdigest() == "50182e97b8eeddd17b5d6ef2f7ccd384ba98b41ee30eab5fa2f06e5d16905ff4"
    assert (n, invalid, copies, len(seen), size) == (1201200, 3600, 1200, 1196400, 140044159)
    assert len(tally) == 180
    print("OK SHA-256, volume, qualité et 180 groupes", list(map(sum, zip(*tally.values()))))
    return tally


def audit(data):
    expected = reference()
    actual = {(r["bucket"], r["city"]): [r["attempts"], r["refused"], r["sales"]]
              for r in data["batch"]["rows"]}
    assert len(data["batch"]["rows"]) == 180 and actual == expected
    for scope in ("batch", "live"):
        q = data[scope]["quality"]
        assert q["accepted"] == q["raw"] - q["rejected"] - q["duplicates"]
        for r in data[scope]["rows"]:
            assert 0 <= r["refused"] <= r["attempts"]
            assert r["alert"] == (scope == "live" and r["attempts"] >= 30
                                   and r["refused"] * 5 >= r["attempts"])
    print("OK : 180 groupes conformes au millime près, bilan et alertes")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        reference()
    elif sys.argv[1].startswith("http"):
        audit(json.load(urlopen(sys.argv[1], timeout=10)))
    else:
        audit(json.loads(Path(sys.argv[1]).read_text()))
