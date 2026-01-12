# src/sim/fault_injector.py
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Tuple

import yaml


@dataclass(frozen=True)
class FaultEvent:
    fault_id: str
    scenario: str
    fault_type: str
    entity_id: str
    start_ts: str  # ISO-8601 Z
    end_ts: str    # ISO-8601 Z
    severity: str
    impacted_kpis: List[str]
    meta: Dict[str, str]


def _isoz(dt: datetime) -> str:
    dt = dt.astimezone(timezone.utc)
    return dt.replace(microsecond=0).isoformat().replace("+00:00", "Z")


def load_scenario_yaml(path: str) -> Dict:
    with open(path, "r") as f:
        return yaml.safe_load(f)


def generate_faults(
    scenario_name: str,
    entities: Sequence[str],
    start_time_utc: Optional[datetime] = None,
    seed: Optional[int] = None,
    scenario_cfg: Optional[Dict] = None,
) -> List[FaultEvent]:
    """
    Config-driven fault schedule generator.

    Expected scenario YAML shape (example):
      faults:
        - fault_type: backhaul_congestion
          severity: medium
          impacted_kpis: [latency_ms, throughput_mbps]
          duration_seconds: 120
          every_seconds: 600
          target_entities: [cell_002]
          meta:
            link: backhaul_1
    """
    import random
    rnd = random.Random(seed)

    if start_time_utc is None:
        start_time_utc = datetime.now(timezone.utc)

    if scenario_cfg is None:
        raise ValueError("scenario_cfg is required (load YAML first).")

    faults_out: List[FaultEvent] = []
    faults_cfg = scenario_cfg.get("faults", [])
    if not faults_cfg:
        return faults_out

    for fcfg in faults_cfg:
        fault_type = str(fcfg["fault_type"])
        severity = str(fcfg.get("severity", "medium"))
        impacted_kpis = list(map(str, fcfg.get("impacted_kpis", [])))

        duration = int(fcfg.get("duration_seconds", 120))
        every = int(fcfg.get("every_seconds", 600))
        count = int(fcfg.get("count", 1))

        target_entities = fcfg.get("target_entities")
        if target_entities:
            targets = [str(e) for e in target_entities]
        else:
            # if not specified, randomly pick 1 entity each occurrence
            targets = [rnd.choice(list(entities)) for _ in range(count)]

        meta = {str(k): str(v) for k, v in (fcfg.get("meta", {}) or {}).items()}

        # generate occurrences
        for i in range(count):
            entity_id = targets[i % len(targets)]
            start = start_time_utc + timedelta(seconds=i * every)
            end = start + timedelta(seconds=duration)

            faults_out.append(
                FaultEvent(
                    fault_id=str(uuid.uuid4()),
                    scenario=scenario_name,
                    fault_type=fault_type,
                    entity_id=entity_id,
                    start_ts=_isoz(start),
                    end_ts=_isoz(end),
                    severity=severity,
                    impacted_kpis=impacted_kpis,
                    meta=meta,
                )
            )

    return faults_out


def active_fault_for(
    faults: Sequence[FaultEvent],
    ts_utc: datetime,
    entity_id: str,
    kpi_name: str,
) -> Optional[FaultEvent]:
    """
    Returns the active fault for this (entity,kpi) at ts_utc, if any.
    KPI-specific: fault must list the kpi in impacted_kpis.
    """
    for f in faults:
        if f.entity_id != entity_id:
            continue
        if kpi_name not in f.impacted_kpis:
            continue
        start = datetime.fromisoformat(f.start_ts.replace("Z", "+00:00"))
        end = datetime.fromisoformat(f.end_ts.replace("Z", "+00:00"))
        if start <= ts_utc <= end:
            return f
    return None


def write_faults_jsonl_local(path: str, faults: Sequence[FaultEvent]) -> None:
    with open(path, "w") as f:
        for fe in faults:
            f.write(json.dumps(asdict(fe)) + "\n")
