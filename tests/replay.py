"""Deux messages identiques et un message invalide dans le topic de démonstration."""
import datetime as dt
import os
import random
import sys
import uuid
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "app"))
from kafka import KafkaProducer
from source import TOPIC, UTC, encode, event

p = KafkaProducer(bootstrap_servers=os.getenv("BROKERS", "kafka:9092"), acks="all")
row = event(random.Random(12), "L-" + uuid.uuid4().hex, dt.datetime.now(UTC))
row.update(status="PAID", city="Gabes", amount=12500)
for payload in [encode(row), encode(row), b'{"id":"bad"}']:
    p.send(TOPIC, value=payload, key=row["id"].encode()).get(timeout=30)
p.close()
print(row["id"], " | 3 brutes, 1 invalide, 1 doublon, 1 valide (+12,500 TND)")
