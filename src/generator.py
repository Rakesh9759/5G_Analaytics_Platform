import argparse
import time
import uuid
import yaml
import random
from datetime import datetime, timezone, timedelta

from sim.src.kafka_producer import KafkaJsonProducer

def clamp(x, lo, hi):
    return max(lo, min(hi, x))

def sample_value(rng: random.Random, spec: dict) -> float:
    # only normal for MVP
    mean, std = float(spec["mean"]), float(spec["std"])
    v = rng.gauss(mean, std)
    return float(clamp(v, float(spec.get("min", -1e18)), float(spec.get("max", 1e18))))

def apply_impact(value: float, impact: dict) -> float:
    op = impact["op"]
    if op == "multiply":
        return float(value) * float(impact["factor"])
    if op == "add":
        return float(value) + float(impact["delta"])
    if op == "set":
        return float(impact["value"])
    raise ValueError(f"Unsupported impact op: {op}")

def in_fault_window(t_s: float, fault: dict) -> bool:
    return fault["start_offset_s"] <= t_s < fault["end_offset_s"]

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", required=True)
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default=None)
    ap.add_argument("--rate", type=int, default=None, help="override events_per_tick if set")
    args = ap.parse_args()

    with open(args.scenario, "r") as f:
        cfg = yaml.safe_load(f)

    rng = random.Random(int(cfg.get("seed", 42)))
    topic = args.topic or cfg["kafka"]["topic"]

    duration_s = int(cfg["runtime"]["duration_s"])
    tick_ms = int(cfg["runtime"]["tick_ms"])
    events_per_tick = int(args.rate or cfg["runtime"]["events_per_tick"])

    entities = list(cfg["entities"])
    kpis = cfg["kpis"]
    tags_base = cfg.get("tags", {})

    faults = cfg.get("faults", [])
    producer = KafkaJsonProducer(args.bootstrap)

    start = datetime.now(timezone.utc)
    end = start + timedelta(seconds=duration_s)

    tick = 0
    while datetime.now(timezone.utc) < end:
        now = datetime.now(timezone.utc)
        t_s = (now - start).total_seconds()

        for _ in range(events_per_tick):
            entity_id = rng.choice(entities)
            kpi_name = rng.choice(list(kpis.keys()))
            base = sample_value(rng, kpis[kpi_name])

            active_fault = None
            for fdef in faults:
                if entity_id in fdef["entities"] and in_fault_window(t_s, fdef):
                    # only apply if KPI is impacted or fault still marks injected
                    active_fault = fdef
                    break

            value = base
            fault_injected = False
            fault_type = None
            fault_id = None

            if active_fault:
                impacts = active_fault.get("impacts", {})
                if kpi_name in impacts:
                    value = apply_impact(value, impacts[kpi_name])
                fault_injected = True
                fault_type = active_fault["fault_type"]
                fault_id = active_fault["fault_id"]

            evt = {
                "event_id": str(uuid.uuid4()),
                "ts": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "entity_id": entity_id,
                "kpi_name": kpi_name,
                "value": float(value),
                "tags": {
                    "region": tags_base.get("region", "sim"),
                    "slice": tags_base.get("slice", "eMBB"),
                },
                "fault_injected": fault_injected,
                "fault_type": fault_type,
                "fault_id": fault_id,
            }
            producer.send(topic, evt)

        tick += 1
        time.sleep(tick_ms / 1000.0)

    producer.flush()
    print(f"Done. Ran {duration_s}s, ticks={tick}, topic={topic}")

if __name__ == "__main__":
    main()
