# Benchmark methodology

The scenario is reproducible from `benchmarks/workload_generator.py` and `benchmarks/run_benchmark.py`. The committed numbers are one workstation batch. They live in `benchmarks/results/`.

## Three counts, kept separate

| Count | Default | Meaning |
| --- | --- | --- |
| DAG definitions | 100 | Files generated, `synthetic_team_a_0000` through the last index. Even indexes are `team-a`, odd indexes are `team-b` |
| Scheduled DAG runs | 5,000 | 100 definitions times 50 runs each. This is the "5,000+ DAG runs" scenario |
| Tasks defined | 10,000 | 2 tasks on every run |
| Simultaneous cap | 4 per tenant | Enforced inside one `dispatch` wave. Two tenants admit 8 runs in a wave |

5,000 scheduled runs are one batch of run ids. The generator does not create 5,000 DAG files, and the scheduler does not start 5,000 runs at the same instant.

## What the runner measures

1. Write the DAG files into a temporary directory.
2. Set `AIRFLOW_HOME` to another temporary directory and import them with `airflow.models.dagbag.DagBag`.
3. Record parse duration, parse errors, parsed DAG count, and `airflow.__version__`.
4. Enqueue every run on `ReferenceScheduler` and `drain` it.
5. Dispatch latency for a success is `scheduled_at - queued_at` for the original enqueue, in milliseconds. P95 uses nearest-rank (`ceil`). The runner enqueues the whole batch at one timestamp, so a run that waits through later waves records a latency close to the batch wall clock. The committed P95 is that queue delay.
6. Task completion rate is completed tasks divided by tasks defined.
7. Showback multiplies requested CPU and requested memory by that same latency, converted to seconds.

The machine line is `platform.system()`, `platform.release()`, `platform.machine()`, `os.cpu_count()`, and `platform.python_version()`. It omits the host name. A Windows host appends `airflow_upstream_os=windows_warning` because Apache Airflow warns that Windows is outside the operating systems it tests. The DagBag import on that host is still the measurement. CI repeats the tests on Ubuntu 24.04.

Airflow 2.11's `collect_dags` logs some import exceptions without storing them on `DagBag.import_errors`. The runner counts a parse error when the number of parsed DAGs is below the number of generated files, including that case. `main` exits non-zero unless every definition parsed and the completion rate is 1.

## Evidence classes in the report

| Class | What it covers |
| --- | --- |
| MEASURED | Parse duration, parse errors, parsed DAG count, dispatch latency, wall clock, completion rate, the run counts of this batch |
| SPEC | Airflow version and the machine line |
| ASSUMPTION | `0.04` USD per CPU-hour and `0.005` USD per GB-hour, dated 2026-10-21 |
| DERIVED | Dollars from requested CPU and memory multiplied by the measured queue latency. The price is an assumption. cgroup CPU was not sampled, and no cloud bill was issued |
| GATE | `deployment_decision` is `NO-GO`. Cluster gates stay `not-run` |
| EXAMPLE | The shape of the scenario (two tasks per run) before a batch is executed |

## Gates left `not-run`

| Gate | Why |
| --- | --- |
| `airflow-scheduler-process` | The Airflow `scheduler` process was not the thing being timed |
| `kind-cluster` | kind and minikube were not invoked |
| `spark-operator-submission` | No SparkApplication was submitted |
| `karpenter-provisioning` | No node was provisioned |
| `eks-cluster` | No AWS account was used |

## How to repeat the batch

From the repository root, with Python 3.12:

```bash
python -m pip install -e ".[dev]" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt"
python benchmarks/run_benchmark.py
```

The command rewrites:

- `benchmarks/results/benchmark_report.json`
- `benchmarks/results/benchmark_report.md`
- `benchmarks/results/run_sample.jsonl` (the first 50 usage events)

`tests/test_dags.py` checks that the committed markdown equals `render_markdown` of the committed JSON, that parse errors are 0, that 100 DAGs parsed, that 5,000 runs completed, and that the completion rate is 1. It does not freeze the P95 against a hard-coded millisecond value. A new machine produces a new latency, and the report should be regenerated on that machine.

A smaller batch used by `tests/test_recovery.py` calls `run(definitions=2, runs_per_definition=3, tasks_per_run=2)` and expects 2 parsed DAGs and 6 completed runs.
