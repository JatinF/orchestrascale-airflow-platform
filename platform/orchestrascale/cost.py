"""Tenant cost showback.

Prices are an assumption dated with the report. Runtime seconds come from the
caller. The product is derived. It is not a cloud invoice.
"""

from __future__ import annotations

CPU_USD_PER_HOUR = 0.04
MEMORY_GB_USD_PER_HOUR = 0.005
PRICE_AS_OF = "2026-10-21"


def event_cost(event: dict) -> float:
    hours = float(event["runtime_seconds"]) / 3600.0
    cpu = float(event["requested_cpu"]) * hours * CPU_USD_PER_HOUR
    memory_gb = float(event["requested_memory_mb"]) / 1024.0
    memory = memory_gb * hours * MEMORY_GB_USD_PER_HOUR
    return cpu + memory


def showback(events: list[dict]) -> dict:
    buckets: dict[str, dict] = {}
    for event in events:
        tenant = str(event["tenant"])
        bucket = buckets.setdefault(
            tenant,
            {"tenant": tenant, "runs": 0, "runtime_seconds": 0.0, "requested_cpu_seconds": 0.0, "usd": 0.0},
        )
        runtime = float(event["runtime_seconds"])
        bucket["runs"] += 1
        bucket["runtime_seconds"] += runtime
        bucket["requested_cpu_seconds"] += float(event["requested_cpu"]) * runtime
        bucket["usd"] += event_cost(event)
    for bucket in buckets.values():
        bucket["runtime_seconds"] = round(bucket["runtime_seconds"], 6)
        bucket["requested_cpu_seconds"] = round(bucket["requested_cpu_seconds"], 6)
        bucket["usd"] = round(bucket["usd"], 8)
    return {
        "evidence_class": "DERIVED",
        "price": {
            "evidence_class": "ASSUMPTION",
            "as_of": PRICE_AS_OF,
            "cpu_usd_per_hour": CPU_USD_PER_HOUR,
            "memory_gb_usd_per_hour": MEMORY_GB_USD_PER_HOUR,
            "note": "Assumption for showback math. Not an invoice.",
        },
        "tenants": buckets,
    }
