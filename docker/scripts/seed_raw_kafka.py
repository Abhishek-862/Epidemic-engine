#!/usr/bin/env python3
"""
Seed ds551-s26.<team>.raw with synthetic events (unenriched) for local Docker stack.
Mirrors upstream generator: symptom / clinic / hospital + vaccination_record (CO-2026-01).
"""
from __future__ import annotations

import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TEAM_ID = os.environ.get("TEAM_ID", "team09")
RAW_TOPIC = os.environ.get("RAW_TOPIC", f"ds551-s26.{TEAM_ID}.raw")
COUNT = int(os.environ.get("SEED_RAW_COUNT", "120"))

LOCATIONS = ["Boston", "Cambridge", "Somerville", "Brookline", "Quincy"]
SEVERITIES = ["mild", "moderate", "severe"]


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    now = datetime.now(timezone.utc)
    n = 0
    for i in range(COUNT):
        ts = now - timedelta(minutes=random.randint(0, 400))
        ts_str = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
        r = i % 5
        if r == 0:
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "symptom_report",
                "patient_id": f"pat-{i:04d}",
                "timestamp": ts_str,
                "location": LOCATIONS[i % 5],
                "severity": SEVERITIES[i % 3],
            }
        elif r == 1:
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "clinic_visit",
                "patient_id": f"pat-{i:04d}",
                "timestamp": ts_str,
                "location": LOCATIONS[i % 5],
                "severity": SEVERITIES[i % 3],
            }
        elif r == 2:
            event = {
                "event_id": str(uuid.uuid4()),
                "event_type": "hospital_admission",
                "patient_id": f"pat-{i:04d}",
                "timestamp": ts_str,
                "location": LOCATIONS[i % 5],
                "severity": SEVERITIES[i % 3],
            }
        else:
            event = {
                "event_type": "vaccination_record",
                "schema_version": 2,
                "timestamp": ts_str,
                "record_id": f"VR-{uuid.uuid4().hex[:8]}",
                "patient_id": f"pat-{i:04d}",
                "region": LOCATIONS[i % 5],
                "vaccine_type": random.choice(["influenza", "covid19"]),
                "dose_number": random.choice([1, 2, 3]),
                "administered_at": ts_str,
            }
        producer.send(RAW_TOPIC, value=event)
        n += 1
    producer.flush()
    producer.close()
    print(f"seed_raw_kafka: sent {n} events to {RAW_TOPIC} via {BOOTSTRAP}")


if __name__ == "__main__":
    main()
