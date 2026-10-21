"""Synthetic aggregation job.

The function is pure Python so a test can run it without a Spark cluster.
A SparkApplication manifest points at this file for a later operator submit.
"""

from __future__ import annotations


def aggregate(rows: list[dict]) -> dict[str, int]:
    totals: dict[str, int] = {}
    for row in rows:
        tenant = str(row["tenant"])
        totals[tenant] = totals.get(tenant, 0) + int(row["value"])
    return totals


def sample_rows() -> list[dict]:
    return [{"tenant": "team-a", "value": 1}, {"tenant": "team-a", "value": 2}, {"tenant": "team-b", "value": 4}]


if __name__ == "__main__":
    print(aggregate(sample_rows()))
