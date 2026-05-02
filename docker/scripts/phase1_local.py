#!/usr/bin/env python3
"""
Local Phase 1 pipeline: validate-events then route-and-enrich (same rules as tekton/tasks.yaml).
Env vars: KAFKA_BOOTSTRAP, TEAM_ID, BATCH_SIZE, optional separate INPUT/OUTPUT bootstrap (defaults same).
"""
from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
TEAM_ID = os.environ.get("TEAM_ID", "team09")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "200"))

RAW = os.environ.get("TOPIC_RAW", f"ds551-s26.{TEAM_ID}.raw")
VALIDATED = os.environ.get("TOPIC_VALIDATED", f"ds551-s26.{TEAM_ID}.validated")
SYMPTOM = os.environ.get("TOPIC_SYMPTOM", f"ds551-s26.{TEAM_ID}.symptom_reports")
CLINIC = os.environ.get("TOPIC_CLINIC", f"ds551-s26.{TEAM_ID}.clinic_visits")
HOSPITAL = os.environ.get("TOPIC_HOSPITAL", f"ds551-s26.{TEAM_ID}.hospital_admissions")
VACCINATION = os.environ.get("TOPIC_VACCINATION", f"ds551-s26.{TEAM_ID}.vaccination_records")

VALID_EVENT_TYPES = {"symptom_report", "clinic_visit", "hospital_admission", "vaccination_record"}
REQUIRED_FIELDS = {"event_id", "event_type", "patient_id", "timestamp"}
VACCINATION_EXTRA_FIELDS = {"vaccine_type", "dose_number", "administered_at", "region"}


def is_iso8601(value: str) -> bool:
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except (ValueError, AttributeError, TypeError):
        return False


def enrich_event_id(event: dict) -> None:
    if "event_id" not in event:
        event["event_id"] = (
            event.get("admission_id")
            or event.get("visit_id")
            or event.get("record_id")
            or f"{event.get('event_type', 'unk')}-{event.get('patient_id', 'unk')}-{event.get('timestamp', 'unk')}"
        )


def validate(event: dict) -> tuple[bool, str | None]:
    enrich_event_id(event)
    missing = REQUIRED_FIELDS - event.keys()
    if missing:
        return False, f"missing fields: {missing}"
    if event["event_type"] not in VALID_EVENT_TYPES:
        return False, f"invalid event_type: {event['event_type']}"
    if not is_iso8601(event["timestamp"]):
        return False, f"unparseable timestamp: {event['timestamp']}"
    if event["event_type"] == "vaccination_record":
        missing_vax = VACCINATION_EXTRA_FIELDS - event.keys()
        if missing_vax:
            return False, f"vaccination_record missing fields: {missing_vax}"
    return True, None


def run_validate() -> None:
    consumer = KafkaConsumer(
        RAW,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=None,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=45000,
    )
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    valid_count = invalid_count = processed = 0
    log.info("validate: reading from %s", RAW)
    for message in consumer:
        event = message.value
        ok, reason = validate(event)
        if ok:
            producer.send(VALIDATED, value=event)
            valid_count += 1
        else:
            log.warning("INVALID — %s | %s", reason, event)
            invalid_count += 1
        processed += 1
        if processed >= BATCH_SIZE:
            break
    producer.flush()
    consumer.close()
    log.info("validate done: valid=%d invalid=%d", valid_count, invalid_count)


def run_route() -> None:
    route_map = {
        "symptom_report": SYMPTOM,
        "clinic_visit": CLINIC,
        "hospital_admission": HOSPITAL,
        "vaccination_record": VACCINATION,
    }
    consumer = KafkaConsumer(
        VALIDATED,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        group_id=None,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=45000,
    )
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    routed = processed = 0
    log.info("route: reading from %s", VALIDATED)
    for message in consumer:
        event = message.value
        event["team_id"] = TEAM_ID
        event["processing_timestamp"] = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        event["event_source"] = "ds551-event-generator"
        target = route_map.get(event.get("event_type"))
        if target:
            producer.send(target, value=event)
            routed += 1
        else:
            log.warning("Unknown event_type: %s", event.get("event_type"))
        processed += 1
        if processed >= BATCH_SIZE:
            break
    producer.flush()
    consumer.close()
    log.info("route done: routed=%d", routed)


def main() -> None:
    log.info("Phase1 local — bootstrap=%s team=%s batch=%d", BOOTSTRAP, TEAM_ID, BATCH_SIZE)
    run_validate()
    run_route()


if __name__ == "__main__":
    main()
