"""DAG parse, the 5,000-run scenario, and the custom operator."""

import json
from pathlib import Path

import yaml
from airflow.models.dagbag import DagBag
from orchestrascale.operator import OrchestraScaleJobOperator

from benchmarks.analyze_results import render_markdown
from benchmarks.workload_generator import build_scenario, write_dag_files

ROOT = Path(__file__).resolve().parents[1]


def test_sample_dags_parse():
    bag = DagBag(dag_folder=str(ROOT / "airflow" / "dags"), include_examples=False)
    assert bag.import_errors == {}
    assert set(bag.dags) == {"team_a_orders", "team_b_events"}
    assert bag.dags["team_a_orders"].tasks[0].tenant_id == "team-a"


def test_operator_records_a_success_for_its_own_tenant():
    operator = OrchestraScaleJobOperator(task_id="extract", tenant_id="team-a", cpu=1, memory_mb=512)
    result = operator.execute(context={})
    assert result["status"] == "success"
    assert result["tenant"] == "team-a"


def test_scenario_separates_definitions_runs_and_concurrency():
    scenario = build_scenario()
    assert scenario["dag_definitions"] == 100
    assert scenario["scheduled_runs"] == 5000
    assert scenario["tasks_defined"] == 10000
    assert scenario["simultaneous_cap_per_tenant"] == 4
    assert scenario["dag_definitions"] != scenario["scheduled_runs"]


def test_generated_dag_parses(tmp_path):
    scenario = build_scenario(definitions=1, runs_per_definition=1, tasks_per_run=2)
    write_dag_files(scenario, tmp_path)
    bag = DagBag(dag_folder=str(tmp_path), include_examples=False)
    assert bag.import_errors == {}
    assert len(bag.dags) == 1


def test_airflow_values_request_kubernetes_executor_and_pgbouncer():
    document = yaml.safe_load((ROOT / "kubernetes" / "airflow" / "values.yaml").read_text(encoding="utf-8"))
    assert document["executor"] == "KubernetesExecutor"
    assert document["pgbouncer"]["enabled"] is True
    assert document["postgresql"]["enabled"] is True
    assert document["migrateDatabaseJob"]["useHelmHooks"] is False


def test_committed_benchmark_matches_the_renderer():
    payload = json.loads((ROOT / "benchmarks" / "results" / "benchmark_report.json").read_text(encoding="utf-8"))
    text = (ROOT / "benchmarks" / "results" / "benchmark_report.md").read_text(encoding="utf-8")
    assert payload["scheduled_runs"] == 5000
    assert payload["dag_definitions"] == 100
    assert payload["parse_errors"] == 0
    assert payload["parsed_dags"] == 100
    assert payload["task_completion_rate"] == 1
    assert payload["deployment_decision"] == "NO-GO"
    assert payload["gates"]["eks-cluster"] == "not-run"
    assert payload["gates"]["airflow-scheduler-process"] == "not-run"
    assert text == render_markdown(payload)
