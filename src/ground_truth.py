import json
from datetime import datetime, timezone

def ground_truth_records(cfg: dict) -> list[dict]:
    recs = []
    scenario = cfg.get("scenario_name", "unknown")
    created = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for f in cfg.get("faults", []):
        recs.append({
            "fault_id": f["fault_id"],
            "fault_type": f["fault_type"],
            "start_offset_s": f["start_offset_s"],
            "end_offset_s": f["end_offset_s"],
            "entities": f["entities"],
            "impacts": f.get("impacts", {}),
            "scenario_name": scenario,
            "created_at": created,
        })
    return recs

def to_jsonl(recs: list[dict]) -> str:
    return "\n".join(json.dumps(r) for r in recs) + "\n"
