"""Task body shared by the Airflow operator and the benchmark.

The body records requested resources and a measured runtime. It does not read
another tenant's ledger.
"""

from __future__ import annotations

import json
import time
from pathlib import Path

from orchestrascale.policy import authorize


def run_job(
    *,
    tenant_id: str,
    cpu: float,
    memory_mb: int,
    active_runs: int = 0,
    usage_path: Path | None = None,
    work=None,
) -> dict:
    decision = authorize(
        caller_tenant=tenant_id,
        target_tenant=tenant_id,
        cpu=cpu,
        memory_mb=memory_mb,
        active_runs=active_runs,
    )
    if not decision["allow"]:
        raise PermissionError(decision["reason"])
    started = time.perf_counter()
    payload = {"tenant": tenant_id, "ok": True}
    if work is not None:
        payload["work"] = work()
    runtime = time.perf_counter() - started
    event = {
        "tenant": tenant_id,
        "requested_cpu": cpu,
        "requested_memory_mb": memory_mb,
        "runtime_seconds": runtime,
        "namespace": decision["namespace"],
    }
    if usage_path is not None:
        path = Path(usage_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(event) + "\n")
    return {"status": "success", "event": event, "payload": payload}


def read_usage(path: Path, tenant: str | None = None) -> list[dict]:
    source = Path(path)
    if not source.is_file():
        return []
    rows = []
    for line in source.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        if tenant is None or event["tenant"] == tenant:
            rows.append(event)
    return rows
