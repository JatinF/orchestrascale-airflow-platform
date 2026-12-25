"""Parse generated DAGs with Airflow and execute the run batch locally.

Usage: python benchmarks/run_benchmark.py
"""

from __future__ import annotations

import json
import os
import platform
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "platform") not in sys.path:
    sys.path.insert(0, str(ROOT / "platform"))

from orchestrascale.cost import showback
from orchestrascale.scheduler import DagRunJob, ReferenceScheduler

from benchmarks.analyze_results import percentile, render_markdown
from benchmarks.workload_generator import SIMULTANEOUS_CAP_PER_TENANT, build_scenario, write_dag_files


def _prepare_airflow_home(directory: Path) -> None:
    home = directory / "airflow-home"
    home.mkdir(parents=True, exist_ok=True)
    os.environ["AIRFLOW_HOME"] = str(home)
    os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
    os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"
    os.environ["AIRFLOW__LOGGING__LOGGING_LEVEL"] = "ERROR"


def parse_dags(directory: Path) -> dict:
    from airflow.models.dagbag import DagBag

    started = time.perf_counter()
    bag = DagBag(dag_folder=str(directory), include_examples=False)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    import airflow

    py_files = sorted(path.name for path in Path(directory).glob("*.py"))
    errors = {name: str(error) for name, error in bag.import_errors.items()}
    missing = len(py_files) - len(bag.dags)
    if missing > 0 and not errors:
        errors["dagbag"] = (
            f"DagBag returned {len(bag.dags)} DAGs for {len(py_files)} files and stored no import_errors. "
            "Airflow 2.11 collect_dags logs that exception without recording it."
        )
    return {
        "parse_duration_ms": round(elapsed_ms, 3),
        "parse_errors": len(errors),
        "import_errors": errors,
        "parsed_dags": len(bag.dags),
        "airflow_version": airflow.__version__,
    }


def execute_batch(scenario: dict) -> dict:
    scheduler = ReferenceScheduler(max_concurrent_per_tenant=SIMULTANEOUS_CAP_PER_TENANT)
    jobs = [
        DagRunJob(
            run_id=run["run_id"],
            dag_id=run["dag_id"],
            tenant=run["tenant"],
            tasks=int(run["tasks"]),
        )
        for run in scenario["runs"]
    ]
    started = time.perf_counter()
    scheduler.enqueue(jobs)
    scheduler.drain()
    wall_ms = (time.perf_counter() - started) * 1000.0
    successes = [row for row in scheduler.completed.values() if row["state"] == "success"]
    tasks_completed = sum(int(row["tasks_completed"]) for row in successes)
    tasks_defined = int(scenario["tasks_defined"])
    events = []
    for row in successes:
        runtime = max(float(row["latency_ms"]) / 1000.0, 0.0)
        events.append(
            {
                "tenant": row["tenant"],
                "requested_cpu": row["cpu"],
                "requested_memory_mb": row["memory_mb"],
                "runtime_seconds": runtime,
            }
        )
    return {
        "batch_wall_clock_ms": round(wall_ms, 3),
        "dispatch_latency_p95_ms": percentile([float(row["latency_ms"]) for row in successes], 95),
        "completed_runs": len(successes),
        "tasks_completed": tasks_completed,
        "task_completion_rate": 0.0 if tasks_defined == 0 else round(tasks_completed / tasks_defined, 6),
        "events": events,
        "latency_sample_ms": [round(float(row["latency_ms"]), 6) for row in successes[:20]],
    }


def machine_spec() -> str:
    note = ""
    if platform.system() == "Windows":
        note = " airflow_upstream_os=windows_warning"
    return (
        f"{platform.system()} {platform.release()} {platform.machine()} "
        f"cpu_count={os.cpu_count()} python={platform.python_version()}{note}"
    )


def run(
    destination: Path | None = None,
    definitions: int | None = None,
    runs_per_definition: int | None = None,
    tasks_per_run: int | None = None,
) -> dict:
    scenario = build_scenario(
        definitions if definitions is not None else 100,
        runs_per_definition if runs_per_definition is not None else 50,
        tasks_per_run if tasks_per_run is not None else 2,
    )
    with tempfile.TemporaryDirectory(prefix="orchestrascale-bench-") as raw:
        root = Path(raw)
        _prepare_airflow_home(root)
        dag_dir = root / "dags"
        write_dag_files(scenario, dag_dir)
        parsed = parse_dags(dag_dir)
    batch = execute_batch(scenario)
    report = {
        "deployment_decision": "NO-GO",
        "dag_definitions": scenario["dag_definitions"],
        "scheduled_runs": scenario["scheduled_runs"],
        "tasks_defined": scenario["tasks_defined"],
        "simultaneous_cap_per_tenant": scenario["simultaneous_cap_per_tenant"],
        "parse_duration_ms": parsed["parse_duration_ms"],
        "parse_errors": parsed["parse_errors"],
        "parsed_dags": parsed["parsed_dags"],
        "import_errors": parsed["import_errors"],
        "airflow_version": parsed["airflow_version"],
        "batch_wall_clock_ms": batch["batch_wall_clock_ms"],
        "dispatch_latency_p95_ms": batch["dispatch_latency_p95_ms"],
        "completed_runs": batch["completed_runs"],
        "tasks_completed": batch["tasks_completed"],
        "task_completion_rate": batch["task_completion_rate"],
        "machine": machine_spec(),
        "cost": showback(batch["events"]),
        "gates": {
            "airflow-scheduler-process": "not-run",
            "kind-cluster": "not-run",
            "spark-operator-submission": "not-run",
            "karpenter-provisioning": "not-run",
            "eks-cluster": "not-run",
        },
    }
    if destination is not None:
        destination = Path(destination)
        destination.mkdir(parents=True, exist_ok=True)
        (destination / "benchmark_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        (destination / "benchmark_report.md").write_text(render_markdown(report), encoding="utf-8", newline="\n")
        sample = destination / "run_sample.jsonl"
        with sample.open("w", encoding="utf-8", newline="\n") as handle:
            for event in batch["events"][:50]:
                handle.write(json.dumps(event) + "\n")
    return report


def main() -> None:
    root = Path(__file__).resolve().parents[1] / "benchmarks" / "results"
    report = run(root)
    summary = {
        key: report[key]
        for key in ("scheduled_runs", "parse_errors", "parsed_dags", "task_completion_rate", "deployment_decision")
    }
    print(json.dumps(summary))
    if report["parse_errors"] or report["parsed_dags"] != report["dag_definitions"] or report["task_completion_rate"] != 1:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
