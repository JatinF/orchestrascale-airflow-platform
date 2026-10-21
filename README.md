# OrchestraScale — Enterprise Data Orchestration Platform

A production-oriented Apache Airflow and Spark platform for workflow scheduling, multi-tenant execution, reliability checks, and cost-aware infrastructure.

Production-oriented Apache Airflow, Spark-on-Kubernetes and AWS EKS reference platform with scheduler benchmarking, multi-tenant execution, Karpenter autoscaling, GitOps, observability and cost showback.

The local path uses the Airflow 2.11 library, synthetic tenants `team-a` and `team-b`, and an in-process reference scheduler. kind or minikube can host the same manifests later. An AWS account is not required to read or test this repository.

**Deployment decision: NO-GO.** The Helm chart, Spark Operator, Karpenter `NodePool`, and Terraform sketch are unapplied. The committed benchmark is one workstation batch. See [benchmarks/results/benchmark_report.md](benchmarks/results/benchmark_report.md) and [docs/benchmark-methodology.md](docs/benchmark-methodology.md).

| | |
| --- | --- |
| Package | `orchestrascale` 0.1.0 |
| Airflow | `apache-airflow==2.11.0`, constraints for Python 3.12 |
| Local executor | `LocalExecutor` in `airflow/config/airflow.local.cfg` |
| Target executor | `KubernetesExecutor` in `kubernetes/airflow/values.yaml` |
| Metadata | PostgreSQL through PgBouncer. Compose file is present and was not started for the committed batch |
| Tenants | `team-a`, `team-b`. Concurrency cap 4 runs each |
| Benchmark scenario | 100 DAG definitions, 50 runs each, 2 tasks per run |
| Spark | `SparkApplication` manifest plus an in-process lifecycle monitor |
| Decision | NO-GO until a cluster run is measured |

## Architecture

Generated DAGs are parsed with Airflow's `DagBag`. The reference scheduler then admits runs under the tenant cap, records queue latency, and feeds the showback ledger. Spark's aggregate function and lifecycle monitor run in the same process. The cluster drawings are the install path for a later environment.

```mermaid
flowchart TD
  author["Onboarding CLI and DAG templates"] --> files["Synthetic DAG files"]
  files --> bag["Airflow DagBag"]
  bag --> ref["Reference scheduler"]
  ref --> policy["Tenant cap and quota"]
  policy --> ledger["Requested CPU, memory, runtime"]
  ledger --> showback["Showback by team"]
  manifest["SparkApplication manifest"] --> life["Lifecycle monitor"]
  helm["Helm, Karpenter, Argo CD sketches"] --> decision["NO-GO until a cluster is measured"]
```

| Layer | What the demo runs | Sketch left unapplied |
| --- | --- | --- |
| Scheduling | Airflow 2.11 `DagBag`, reference scheduler, custom operator | Helm release, `KubernetesExecutor` pods, Airflow `scheduler` process |
| Metadata | DSN for PostgreSQL via PgBouncer in the local cfg | `docker-compose.yml`, chart PostgreSQL and PgBouncer |
| Tenancy | Quota file, API token, namespace Role text | Live namespace, ResourceQuota, network policy |
| Spark | Pure aggregate and `LifecycleMonitor` | Spark Operator and a submitted `SparkApplication` |
| Scale | Cap of 4 runs per tenant in the reference scheduler | Karpenter `NodePool` `karpenter.sh/v1` |
| Delivery | Pytest on Python 3.12 | Argo CD Application, Terraform account `000000000000` |
| Signals | Benchmark JSON and markdown | Grafana panel names. No scraped series |

The longer write-up is [docs/architecture.md](docs/architecture.md). Tuning knobs, recovery, threats, and the benchmark method are in [docs/](docs/).

## How this sits with the other references

| | [H100 GPU factory](https://github.com/JatinF/h100-ai-factory-reference-architecture) | [Healthcare AI factory](https://github.com/JatinF/healthcare-ai-factory-platform) | [IdentityGuard](https://github.com/JatinF/identityguard-agent-platform) | This repository |
| --- | --- | --- | --- | --- |
| Focus | GPU infrastructure acceptance | Imaging and private clinical inference | Identity-aware agent control | Airflow scheduling and Spark-on-Kubernetes sketches |
| Outcome | Design and gates for the cluster | Synthetic imaging service path | Synthetic investigation with a durable pause | Measured workstation batch of 5,000 scheduled runs |

Each repository stands on its own evidence. A green batch here does not measure a GPU, a clinical model, or an identity provider.

## Evidence

| Tag | Meaning in this repo |
| --- | --- |
| `EXAMPLE` | Scenario shape before a batch: 100 definitions, 50 runs, 2 tasks |
| `ASSUMPTION` | 0.04 USD per CPU-hour and 0.005 USD per GB-hour, dated 2026-10-21 |
| `DERIVED` | Showback from requested CPU and memory times measured queue latency |
| `GATE` | Deployment `NO-GO`. Cluster, Spark Operator, Karpenter, and the Airflow scheduler process are `not-run` |
| `MEASURED` | Rows in [benchmarks/results/benchmark_report.md](benchmarks/results/benchmark_report.md) from the workstation batch |
| `SPEC` | Airflow 2.11.0 and the machine line recorded in that report |

## The 5,000-run scenario

The generator keeps three counts separate:

| Count | Value in the default scenario |
| --- | --- |
| DAG definitions | 100 files |
| Scheduled DAG runs | 5,000 (100 × 50) |
| Tasks defined | 10,000 (2 per run) |
| Simultaneous executions | 4 runs per tenant |

The committed report is the batch that was actually executed. Regenerate it with `python benchmarks/run_benchmark.py` when the host changes. Latency on that file is the reference scheduler's queue delay, and the parse duration is `DagBag` importing the 100 files.

## Measured batch

The artifact is [benchmarks/results/benchmark_report.md](benchmarks/results/benchmark_report.md), with the raw JSON and the first 50 usage events beside it.

| Item | Result |
| --- | --- |
| Host | Windows 11 AMD64, 8 CPUs, Python 3.12.10 |
| Airflow | 2.11.0 `DagBag` |
| Definitions parsed | 100 files, 0 import errors, 927.948 ms |
| Scheduled runs completed | 5,000 |
| Tasks completed | 10,000, completion rate 1.0 |
| Reference-scheduler dispatch latency P95 | 871.4754 ms |
| Batch wall clock | 872.094 ms |
| Showback | team-a $0.024396, team-b $0.024396, DERIVED |
| Cluster gates | `not-run` |

Every run was enqueued at one timestamp, and the cap admits 4 runs per tenant in a wave. Later waves therefore wait almost the whole batch, which is why the P95 sits next to the wall clock. The runtime used for showback is that queue delay. The price is the assumption dated 2026-10-21. Airflow `SchedulerJob` latency on a cluster remains `not-run`.

## Run the tests

Python 3.12 or newer.

```bash
python -m pip install -e ".[dev]" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt"
python -m pytest
python benchmarks/run_benchmark.py
orchestrascale onboard --tenant team-a --out ./tmp-onboard
```

Pytest parses the sample DAGs, runs a 2-definition batch, checks tenant isolation, Spark manifest validation, scheduler restart, and cost math. It does not call AWS. The workflow in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) installs the same constraint file on Ubuntu 24.04 and runs pytest.

The committed batch was collected on Windows. Apache Airflow warns that Windows is outside the operating systems it tests. The parse figure is still that host's `DagBag` import. Actions repeats the tests on Ubuntu.

Docker Compose, kind, and the Helm chart are in the tree for a machine that has those tools:

```bash
docker compose up
kind create cluster --config kubernetes/kind/cluster.yaml
helm repo add apache-airflow https://airflow.apache.org
helm upgrade --install airflow apache-airflow/airflow --namespace airflow --create-namespace -f kubernetes/airflow/values.yaml
```

Those commands were not part of the committed measurement. `local-demo-only` is a fixture password.

## API

Dev tokens are fixtures.

| Token | Tenant |
| --- | --- |
| `dev-team-a` | `team-a` |
| `dev-team-b` | `team-b` |

`GET /healthz` reports `real_customer_data: 0`. `GET /v1/cost/{tenant}` with `Authorization: Bearer dev-team-a` returns that tenant's showback. A missing token returns 401. The other tenant's path returns 404.

```bash
uvicorn orchestrascale.api:create_app --factory
```

## Layout

```
airflow/            sample DAGs, operator re-export, local cfg
benchmarks/         generator, runner, analysis, committed results
docs/               architecture, tuning, recovery, threats, method
kubernetes/         kind, Helm values, Spark Operator note, Karpenter, RBAC, network policy, Argo CD
infrastructure/     unapplied Terraform sketch
observability/      Prometheus rule sketch and Grafana panel names
platform/           scheduler, policy, operator, SDK, API, CLI
spark/              aggregate job and SparkApplication manifest
tests/              parse, isolation, Spark, recovery, cost
```
