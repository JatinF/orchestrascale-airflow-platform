"""Spark job plan and a local lifecycle monitor.

The monitor records operator-style states for tests. It does not submit a
SparkApplication to a cluster.
"""

from __future__ import annotations

import yaml


def aggregate(rows: list[dict]) -> dict[str, int]:
    totals: dict[str, int] = {}
    for row in rows:
        tenant = str(row["tenant"])
        totals[tenant] = totals.get(tenant, 0) + int(row["value"])
    return totals


def synthetic_rows(count: int, tenant: str = "team-a") -> list[dict]:
    return [{"tenant": tenant, "value": index + 1} for index in range(count)]


def load_manifest(path) -> dict:
    return yaml.safe_load(PathText.read(path))


class PathText:
    @staticmethod
    def read(path) -> str:
        from pathlib import Path

        return Path(path).read_text(encoding="utf-8")


def validate_spark_application(document: dict) -> list[str]:
    errors = []
    if document.get("apiVersion") != "sparkoperator.k8s.io/v1beta2":
        errors.append("apiVersion")
    if document.get("kind") != "SparkApplication":
        errors.append("kind")
    spec = document.get("spec") or {}
    if spec.get("mode") != "cluster" and spec.get("deployMode") != "cluster":
        errors.append("mode")
    if spec.get("type") != "Python":
        errors.append("type")
    driver = spec.get("driver") or {}
    executor = spec.get("executor") or {}
    if not driver.get("cores") or not executor.get("cores"):
        errors.append("cores")
    labels = (driver.get("labels") or {})
    if "orchestrascale.io/tenant" not in labels:
        errors.append("tenant label")
    namespace = (document.get("metadata") or {}).get("namespace", "")
    if not str(namespace).startswith("tenant-"):
        errors.append("namespace")
    return errors


class LifecycleMonitor:
    """Advance SUBMITTED -> RUNNING -> COMPLETED, or FAILED.

    A success report that arrives before RUNNING stays unconfirmed.
    """

    def __init__(self):
        self.state = "SUBMITTED"
        self.confirmed = False

    def observe(self, event: str) -> str:
        if self.state == "SUBMITTED" and event == "driver_started":
            self.state = "RUNNING"
        elif self.state == "RUNNING" and event == "application_completed":
            self.state = "COMPLETED"
            self.confirmed = True
        elif event == "application_failed":
            self.state = "FAILED"
            self.confirmed = False
        elif event == "application_completed" and self.state != "RUNNING":
            self.confirmed = False
        return self.state
