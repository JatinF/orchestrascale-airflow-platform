"""Tenant boundaries, concurrency caps, and resource quotas.

Callers pass the tenant copied from the platform token or the DAG owner.
A tenant field inside a task payload is not proof of access.
"""

from __future__ import annotations

from pathlib import Path

import yaml

QUOTA_PATH = Path(__file__).resolve().parents[1].parent / "platform" / "tenant-policy" / "quotas.yaml"


def load_tenants(path: Path | None = None) -> dict[str, dict]:
    source = Path(path) if path else QUOTA_PATH
    document = yaml.safe_load(source.read_text(encoding="utf-8"))
    return dict(document["tenants"])


def authorize(
    *,
    caller_tenant: str,
    target_tenant: str,
    cpu: float,
    memory_mb: int,
    active_runs: int,
    tenants: dict[str, dict] | None = None,
) -> dict:
    directory = tenants if tenants is not None else load_tenants()
    if not caller_tenant or caller_tenant != target_tenant:
        return {"allow": False, "reason": "tenant boundary"}
    spec = directory.get(target_tenant)
    if spec is None:
        return {"allow": False, "reason": "unknown tenant"}
    if active_runs >= int(spec["max_concurrent_runs"]):
        return {"allow": False, "reason": "concurrency cap"}
    if float(cpu) > float(spec["cpu_quota"]) or int(memory_mb) > int(spec["memory_mb_quota"]):
        return {"allow": False, "reason": "resource quota"}
    return {"allow": True, "reason": "allowed", "namespace": spec["namespace"]}
