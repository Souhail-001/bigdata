"""Simulateur de tentatives de paiement. Chaque identifiant est immuable."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import random
import time
import uuid

CITIES = ["Tunis", "Sfax", "Sousse", "Gabes", "Medenine", "Bizerte"]
CATEGORIES = ["Mode", "Maison", "Sport", "Multimedia", "Livres"]
TOPIC = "paiements"
N = 1_200_000
UTC = dt.timezone.utc
START = dt.datetime(2026, 11, 1, tzinfo=UTC)


def event(rng, key, stamp, incident=False):
    city = rng.choices(CITIES, weights=[30, 21, 17, 10, 12, 10])[0]
    category = rng.choice(CATEGORIES)
    # La distribution des prix varie selon le rayon. Unité monétaire : millime.
    price = rng.randint(500, [25000, 45000, 35000, 110000, 15000][CATEGORIES.index(category)]) * 10
    failure = 0.60 if incident and city == "Sfax" else (0.10 if city == "Sfax" else 0.06)
    return dict(id=key, ts=stamp.strftime("%Y-%m-%dT%H:%M:%SZ"), city=city,
                category=category, amount=price,
                status="REFUSED" if rng.random() < failure else "PAID")


def encode(row):
    return json.dumps(row, separators=(",", ":")).encode("utf8")


def generate(path, count=N):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(2026)
    digest = hashlib.sha256()
    with path.open("wb") as out:
        for i in range(count):
            stamp = START + dt.timedelta(seconds=i * 2592000 // count)
            row = event(rng, f"B-{i:09d}", stamp)
            # Sur 1000 événements : 3 invalides et une copie exacte en plus.
            if i % 1000 == 0:
                row["amount"] = -1
            elif i % 1000 == 1:
                row["city"] = "?"
            elif i % 1000 == 2:
                row["ts"] = "invalide"
            line = (encode(row) + b"\n") * (2 if i % 1000 == 3 else 1)
            digest.update(line)
            out.write(line)
    print(path, path.stat().st_size, digest.hexdigest(), flush=True)


def produce(incident=False, count=None, rate=12):
    from kafka import KafkaProducer, KafkaAdminClient
    from kafka.admin import NewTopic
    from kafka.errors import TopicAlreadyExistsError
    brokers = os.getenv("BROKERS", "kafka:9092")
    admin = KafkaAdminClient(bootstrap_servers=brokers)
    try:
        admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()
    producer = KafkaProducer(bootstrap_servers=brokers, acks="all", retries=5)
    rng = random.Random()
    i = 0
    while count is None or i < count:
        row = event(rng, "L-" + uuid.uuid4().hex, dt.datetime.now(UTC), incident)
        if incident:
            row.update(city="Sfax", status="REFUSED")
        producer.send(TOPIC, key=row["id"].encode(), value=encode(row)).get(timeout=30)
        i += 1
        if rate:
            time.sleep(1 / rate)
        if i % 100 == 0:
            print(i, "messages confirmés", flush=True)
    producer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["batch", "live", "incident"])
    parser.add_argument("--output", default="data/novembre.jsonl")
    parser.add_argument("--count", type=int)
    parser.add_argument("--rate", type=float, default=12)
    args = parser.parse_args()
    if args.mode == "batch":
        generate(args.output, args.count or N)
    elif args.mode == "incident":
        produce(True, args.count or 240, 0)
    else:
        produce(False, args.count, args.rate)
