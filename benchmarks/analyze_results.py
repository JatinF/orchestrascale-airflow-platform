"""Summarize a benchmark payload. Latency figures stay labeled with their source."""

from __future__ import annotations

import math


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(pct / 100.0 * len(ordered)) - 1))
    return round(ordered[index], 6)


def render_markdown(report: dict) -> str:
    cost = report["cost"]
    tenants = ", ".join(
        f"{name} ${bucket['usd']:.6f}" for name, bucket in sorted(cost["tenants"].items())
    )
    return f"""# OrchestraScale benchmark report

This file records one workstation batch. It is not an EKS soak and it is not a 24-hour scheduler run.

| Item | Value | Class |
| --- | --- | --- |
| Deployment decision | NO-GO | GATE |
| DAG definitions | {report['dag_definitions']} | MEASURED count of files in the scenario |
| Scheduled DAG runs in the batch | {report['scheduled_runs']} | MEASURED completions of the reference scheduler |
| Tasks defined | {report['tasks_defined']} | EXAMPLE scenario size, two tasks per run |
| Simultaneous cap per tenant | {report['simultaneous_cap_per_tenant']} | GATE enforced by the reference scheduler |
| Airflow parse duration | {report['parse_duration_ms']} ms | MEASURED with DagBag |
| Airflow parse errors | {report['parse_errors']} | MEASURED |
| Reference-scheduler dispatch latency P95 | {report['dispatch_latency_p95_ms']} ms | MEASURED on this process |
| Batch wall clock | {report['batch_wall_clock_ms']} ms | MEASURED |
| Task completion rate | {report['task_completion_rate']} | MEASURED in this batch |
| Airflow version | {report['airflow_version']} | SPEC of the library used to parse |
| Machine | {report['machine']} | SPEC of the host that ran the batch |
| Derived showback | {tenants} | DERIVED from measured runtimes and the price assumption |
| Price assumption | {cost['price']['cpu_usd_per_hour']} USD per CPU-hour, {cost['price']['memory_gb_usd_per_hour']} USD per GB-hour, as of {cost['price']['as_of']} | ASSUMPTION |
| Airflow SchedulerJob | not-run | GATE |
| kind or minikube | not-run | GATE |
| Spark operator submission | not-run | GATE |
| Karpenter provisioning | not-run | GATE |
| EKS | not-run | GATE |

5000 scheduled runs are not 5000 DAG definitions and they are not 5000 simultaneous executions. Definitions: {report['dag_definitions']}. Simultaneous cap: {report['simultaneous_cap_per_tenant']} per tenant. The batch finished in one process.

The dispatch latency is the reference scheduler in `platform/orchestrascale/scheduler.py`. Parsing used Apache Airflow's DagBag. Neither number is a cluster scheduler SLO.
"""
