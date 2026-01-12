import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer

TOPIC = "kpi.raw"
KAFKA_BOOTSTRAP = "localhost:9092"

# Simple 5G-ish KPIs (extend later)
KPI_NAMES = [
    "latency_ms",
    "jitter_ms",
    "packet_loss_pct",
    "throughput_mbps",
    "sinr_db",
    "prb_util_pct",
    "handover_fail_rate",
]

ENTITIES = [f"cell_{i:03d}" for i in range(1, 21)]  # 20 cells


def gen_kpi_value(kpi: str) -> float:
    # Baselines (toy, but stable enough to start)
    if kpi == "latency_ms":
        return max(1.0, random.gauss(25, 5))
    if kpi == "jitter_ms":
        return max(0.1, random.gauss(5, 2))
    if kpi == "packet_loss_pct":
        return max(0.0, random.gauss(0.3, 0.2))
    if kpi == "throughput_mbps":
        return max(1.0, random.gauss(120, 25))
    if kpi == "sinr_db":
        return random.gauss(18, 3)
    if kpi == "prb_util_pct":
        return min(100.0, max(0.0, random.gauss(55, 15)))
    if kpi == "handover_fail_rate":
        return min(1.0, max(0.0, random.gauss(0.02, 0.01)))
    return random.random()


def maybe_inject_fault(event: dict) -> dict:
    # 1% chance of fault injection for quick visibility
    if random.random() < 0.01:
        fault_type = random.choice(["RAN_CONGESTION", "BACKHAUL_DEGRADATION", "INTERFERENCE"])
        event["fault_injected"] = True
        event["fault_type"] = fault_type

        # Apply simple fault patterns
        if fault_type == "RAN_CONGESTION":
            if event["kpi_name"] in ["prb_util_pct"]:
                event["value"] = min(100.0, event["value"] + random.uniform(25, 40))
            if event["kpi_name"] in ["latency_ms", "jitter_ms"]:
                event["value"] = event["value"] + random.uniform(15, 40)
            if event["kpi_name"] in ["throughput_mbps"]:
                event["value"] = max(1.0, event["value"] - random.uniform(40, 80))

        if fault_type == "BACKHAUL_DEGRADATION":
            if event["kpi_name"] in ["latency_ms", "jitter_ms", "packet_loss_pct"]:
                event["value"] = event["value"] + random.uniform(10, 35)

        if fault_type == "INTERFERENCE":
            if event["kpi_name"] in ["sinr_db"]:
                event["value"] = event["value"] - random.uniform(5, 12)
            if event["kpi_name"] in ["packet_loss_pct"]:
                event["value"] = event["value"] + random.uniform(0.5, 2.0)

    else:
        event["fault_injected"] = False
        event["fault_type"] = None
    return event


def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed: {err}")
    # Uncomment for verbose confirmation:
    # else:
    #     print(f"Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")


def main():
    producer = Producer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            # Helps local dev when topic isn't pre-created (your broker allows auto-create too)
            "acks": "1",
            # Reduce latency a bit while keeping throughput reasonable
            "linger.ms": 50,
            "batch.num.messages": 1000,
        }
    )

    print(f"Producing to Kafka topic '{TOPIC}' at {KAFKA_BOOTSTRAP} ... Ctrl+C to stop.")

    sent = 0
    try:
        while True:
            ts = datetime.now(timezone.utc).isoformat()
            entity_id = random.choice(ENTITIES)
            kpi = random.choice(KPI_NAMES)

            event = {
                "ts": ts,
                "entity_id": entity_id,
                "kpi_name": kpi,
                "value": round(float(gen_kpi_value(kpi)), 4),
                "tags": {"region": "sim", "slice": random.choice(["eMBB", "URLLC", "mMTC"])},
            }
            event = maybe_inject_fault(event)

            payload = json.dumps(event).encode("utf-8")

            producer.produce(TOPIC, value=payload, callback=delivery_report)
            producer.poll(0)  # serve delivery callbacks

            sent += 1
            if sent % 500 == 0:
                producer.flush(5)

            # Roughly ~50 events/sec. Increase as needed.
            time.sleep(0.02)

    except KeyboardInterrupt:
        print("Stopping producer...")
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
