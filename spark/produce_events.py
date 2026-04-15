"""
Produces 150 test events directly to the 3 typed Kafka topics.
30 events per type x 3 types = 90 events, distributed across 5 locations.
Run this inside the cluster to seed Phase 2 analytics.
"""
import sys
sys.path.insert(0, '/tmp/pkgs')

import json
import uuid
from datetime import datetime, timezone, timedelta
import random

from kafka import KafkaProducer

BOOTSTRAP = "my-cluster-kafka-bootstrap.ds551-2026-spring-9ab13b.svc.cluster.local:9092"
TEAM_ID   = "team09"

TOPICS = {
    "symptom_report":    f"ds551-s26.{TEAM_ID}.symptom_reports",
    "clinic_visit":      f"ds551-s26.{TEAM_ID}.clinic_visits",
    "hospital_admission": f"ds551-s26.{TEAM_ID}.hospital_admissions",
}

LOCATIONS  = ["Boston", "Cambridge", "Somerville", "Brookline", "Quincy"]
SEVERITIES = ["mild", "moderate", "severe"]
TYPES      = list(TOPICS.keys())

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

now = datetime.now(timezone.utc)
count = 0

for i in range(150):
    event_type = TYPES[i % 3]
    # Spread timestamps across the last 6 hours so Analytic 2 shows multiple windows
    ts = now - timedelta(minutes=random.randint(0, 360))

    event = {
        "event_id":             str(uuid.uuid4()),
        "event_type":           event_type,
        "patient_id":           f"patient-{i:03d}",
        "timestamp":            ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "location":             LOCATIONS[i % 5],
        "severity":             SEVERITIES[i % 3],
        "team_id":              TEAM_ID,
        "processing_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "event_source":         "ds551-event-generator",
    }
    producer.send(TOPICS[event_type], value=event)
    count += 1

producer.flush()
producer.close()
print(f"Done. {count} events sent to typed topics.")
