import json
import time
import uuid
import random
from datetime import datetime, timezone
from kafka import KafkaProducer
import boto3

# =========================
# Configuration
# =========================

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "kpi.raw"

MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minio"
MINIO_SECRET_KEY = "minio123"
GROUND_TRUTH_BUCKET = "raw"
GROUND_TRUTH_PREFIX = "ground_truth_faults"

ENTITY_IDS = ["cell_001", "cell_002", "cell_003"]
KPI_BASELINES = {
    "latency_ms": 12.0,
    "throughput_mbps": 100.0
}

FAULT_SCENARIOS = [
    {
        "fault_type": "backhaul_congestion",
        "kpi": "latency_ms",
        "multiplier": 3.0,
        "duration_sec": 30
    }
]

EVENT_RATE_PER_SEC = 2

# =========================
# Clients
# =========================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

s3 = boto3.client(
    "s3",
    endpoint_url=MINIO_ENDPOINT,
    aws_access_key_id=MINIO_ACCESS_KEY,
    aws_secret_access_key=MINIO_SECRET_KEY,
)

# =========================
# Fault Injection Logic
# =========================

def emit_fault_metadata(fault):
    key = f"{GROUND_TRUTH_PREFIX}/dt={fault['date']}/{fault['fault_id']}.json"
    s3.put_object(
        Bucket=GROUND_TRUTH_BUCKET,
        Key=key,
        Body=json.dumps(fault).encode("utf-8")
    )

def generate_event(entity_id, kpi_name, value, fault=None):
    return {
        "event_id": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(),
        "entity_id": entity_id,
        "kpi_name": kpi_name,
        "value": value,
        "tags": {"region": "sim", "slice": "eMBB"},
        "fault_injected": fault is not None,
        "fault_type": fault["fault_type"] if fault else None,
        "fault_id": fault["fault_id"] if fault else None
    }

def main():
    active_fault = None
    fault_end_ts = None

    while True:
        now = datetime.now(timezone.utc)

        # Start a fault randomly
        if active_fault is None and random.random() < 0.02:
            scenario = random.choice(FAULT_SCENARIOS)
            fault_id = str(uuid.uuid4())

            active_fault = {
                "fault_id": fault_id,
                "fault_type": scenario["fault_type"],
                "kpi": scenario["kpi"],
                "start_ts": now.isoformat(),
                "date": now.strftime("%Y-%m-%d")
            }
            fault_end_ts = time.time() + scenario["duration_sec"]
            emit_fault_metadata(active_fault)

        # End fault
        if active_fault and time.time() > fault_end_ts:
            active_fault = None

        for entity in ENTITY_IDS:
            for kpi, baseline in KPI_BASELINES.items():
                value = baseline + random.normalvariate(0, 0.5)

                if active_fault and kpi == active_fault["kpi"]:
                    value *= scenario["multiplier"]

                event = generate_event(entity, kpi, value, active_fault)
                producer.send(TOPIC, event)

        producer.flush()
        time.sleep(1 / EVENT_RATE_PER_SEC)

if __name__ == "__main__":
    main()
