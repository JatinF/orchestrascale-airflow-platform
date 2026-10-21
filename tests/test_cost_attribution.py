"""Showback uses requested resources and measured runtime."""

from orchestrascale.cost import CPU_USD_PER_HOUR, MEMORY_GB_USD_PER_HOUR, event_cost, showback


def test_two_tenants_do_not_share_a_bill():
    hour = {
        "tenant": "team-a",
        "requested_cpu": 2,
        "requested_memory_mb": 1024,
        "runtime_seconds": 3600,
    }
    half = {
        "tenant": "team-b",
        "requested_cpu": 1,
        "requested_memory_mb": 512,
        "runtime_seconds": 1800,
    }
    assert event_cost(hour) == 2 * CPU_USD_PER_HOUR + MEMORY_GB_USD_PER_HOUR
    report = showback([hour, half])
    assert report["evidence_class"] == "DERIVED"
    assert report["price"]["evidence_class"] == "ASSUMPTION"
    assert report["price"]["as_of"] == "2026-10-21"
    assert set(report["tenants"]) == {"team-a", "team-b"}
    assert report["tenants"]["team-a"]["usd"] == 0.085
    assert report["tenants"]["team-b"]["runs"] == 1
    assert report["tenants"]["team-a"]["usd"] != report["tenants"]["team-b"]["usd"]
