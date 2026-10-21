# Airflow settings

These values are configuration choices in the repository. They are a starting point for a later cluster. A measured tuning study begins after a scheduler process has run on that cluster. The gate `airflow-scheduler-process` is `not-run`.

## Library and image

| Surface | Pin |
| --- | --- |
| Python package | `apache-airflow==2.11.0` |
| Constraints | `https://raw.githubusercontent.com/apache/airflow/constraints-2.11.0/constraints-3.12.txt` |
| Compose image | `apache/airflow:2.11.0` |
| Helm `defaultAirflowTag` | `"2.11.0"` |

The official Helm chart also supports Airflow 3. The DAGs in this repository use the Airflow 2 DAG API (`from airflow import DAG`, `schedule=None`). The Helm tag stays on 2.11.0 so a future install matches that API.

## Executors

| File | Executor | Why it is set this way |
| --- | --- | --- |
| `airflow/config/airflow.local.cfg` | `LocalExecutor` | Workstation metadata database, one machine |
| `kubernetes/airflow/values.yaml` | `KubernetesExecutor` | One pod per task on the target cluster. Redis is disabled |
| `docker-compose.yml` | `LocalExecutor` | Same as the local cfg. Compose has not been started |

CeleryExecutor is supported by the official chart. This repository leaves it unused so the local path has no broker to provision.

## Database

`airflow.local.cfg` sets:

```
sql_alchemy_conn = postgresql+psycopg2://orchestrascale:local-demo-only@127.0.0.1:6432/airflow
```

Port 6432 is PgBouncer. PostgreSQL itself is on 5432 in `docker-compose.yml`. The password `local-demo-only` is a fixture. Helm values enable the chart's PostgreSQL and PgBouncer and do not embed a password.

## Scheduler knobs in the files

| Setting | Value | Intent |
| --- | --- | --- |
| `parallelism` | 32 | Upper bound on task slots for a small cluster |
| `max_active_tasks_per_dag` | 16 | Keep one DAG from filling the slot pool |
| `parsing_processes` | 2 | Two parse processes for the generated file set |
| `min_file_process_interval` | 30 | Seconds between reparsing a file |
| `scheduler_heartbeat_sec` | 5 | Heartbeat interval in the chart values and the local cfg |
| `dagbag_import_timeout` | 60 | Local cfg only |
| `load_examples` | False | Example DAGs stay out of the bag |

The reference scheduler uses a separate cap: 4 simultaneous runs per tenant. That cap is `SIMULTANEOUS_CAP_PER_TENANT` in `benchmarks/workload_generator.py` and `max_concurrent_runs` in `platform/tenant-policy/quotas.yaml`. It is independent of `parallelism`.

## GitOps hooks

Argo CD and the chart's Helm hooks disagree unless the migration job is a normal resource. `kubernetes/airflow/values.yaml` sets `createUserJob` and `migrateDatabaseJob` to `useHelmHooks: false` and `applyCustomEnv: false`, and annotates the migration job with `argocd.argoproj.io/hook: Sync`. The Application manifest is unapplied.

## Parse path used by the benchmark

The benchmark writes DAG files to a temporary directory, points `AIRFLOW_HOME` at a temporary directory, and times `DagBag`. That duration is the Airflow measurement in `benchmarks/results/benchmark_report.md`. It is the time to import the file set in one process. Cluster scheduler parse latency stays on the `not-run` gate.
