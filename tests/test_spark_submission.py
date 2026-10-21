"""Spark manifest checks and the local lifecycle monitor."""

import importlib.util
from pathlib import Path

import yaml

from orchestrascale.spark import LifecycleMonitor, aggregate, validate_spark_application

ROOT = Path(__file__).resolve().parents[1]


def test_spark_application_is_a_tenant_scoped_python_job():
    document = yaml.safe_load((ROOT / "spark" / "sparkapplications" / "synthetic-aggregate.yaml").read_text(encoding="utf-8"))
    assert validate_spark_application(document) == []
    karpenter = (ROOT / "kubernetes" / "karpenter" / "nodepool.yaml").read_text(encoding="utf-8")
    assert "karpenter.sh/v1" in karpenter
    assert 'orchestrascale.io/applied: "false"' in karpenter


def test_job_file_aggregates_without_a_cluster():
    path = ROOT / "spark" / "jobs" / "synthetic_aggregate.py"
    spec = importlib.util.spec_from_file_location("synthetic_aggregate", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    rows = module.sample_rows()
    assert module.aggregate(rows) == aggregate(rows) == {"team-a": 3, "team-b": 4}


def test_completion_before_running_is_not_confirmed():
    monitor = LifecycleMonitor()
    assert monitor.observe("application_completed") == "SUBMITTED"
    assert monitor.confirmed is False
    assert monitor.observe("driver_started") == "RUNNING"
    assert monitor.observe("application_completed") == "COMPLETED"
    assert monitor.confirmed is True
    failed = LifecycleMonitor()
    failed.observe("driver_started")
    assert failed.observe("application_failed") == "FAILED"
    assert failed.confirmed is False
