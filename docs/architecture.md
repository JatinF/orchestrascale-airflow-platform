# Architecture

OrchestraScale is a reference platform for scheduled data work. The code that runs on a workstation is the Airflow 2.11 library, two sample DAGs, a custom operator, a workload generator, an in-process reference scheduler, a Spark job function, and a cost ledger. Kubernetes, Helm, Karpenter, Terraform, and Argo CD files describe the target cloud shape. Those files are unapplied.

**Deployment decision: NO-GO.** No EKS cluster, kind cluster, Spark Operator submission, or Karpenter provision has been recorded.

## What runs locally

```mermaid
flowchart TD
  cli["onboard CLI"] --> dags["DAG files"]
  dags --> bag["Airflow DagBag parse"]
  bag --> ref["Reference scheduler"]
  ref --> cap["Cap of 4 runs per tenant"]
  cap --> ledger["Usage events"]
  ledger --> cost["Showback by tenant"]
  sparkjob["synthetic aggregate"] --> monitor["Lifecycle monitor"]
```

| Piece | Where it lives | What this repository does with it |
| --- | --- | --- |
| Airflow library | `apache-airflow==2.11.0` | Parses sample and generated DAGs |
| Metadata database | `airflow/config/airflow.local.cfg` | Points LocalExecutor at PgBouncer on `127.0.0.1:6432` |
| Compose | `docker-compose.yml` | PostgreSQL 16, PgBouncer `v1.26.0-p0`, `apache/airflow:2.11.0`. Unstarted |
| Custom operator | `platform/orchestrascale/operator.py` | Runs the shared job body. `template_fields` is empty |
| Policy | `platform/tenant-policy/quotas.yaml` | `team-a` and `team-b`, concurrency 4, CPU 8, memory 16384 MB |
| Reference scheduler | `platform/orchestrascale/scheduler.py` | Queue, cap, retry, snapshot, restore |
| Spark plan | `spark/sparkapplications/synthetic-aggregate.yaml` | `sparkoperator.k8s.io/v1beta2`, Python, cluster mode |
| Spark function | `spark/jobs/synthetic_aggregate.py` | Pure aggregate, no `pyspark` import |
| Lifecycle | `platform/orchestrascale/spark.py` | `SUBMITTED` to `RUNNING` to `COMPLETED` inside the process |
| API | `platform/orchestrascale/api.py` | `/healthz` and `/v1/cost/{tenant}` |
| Showback | `platform/orchestrascale/cost.py` | Requested CPU and memory times measured runtime |

## Target cloud shape

The target follows the official Apache Airflow Helm chart, `KubernetesExecutor`, the Spark Operator, and Karpenter `NodePool` `karpenter.sh/v1`. Local reading of the repository needs no AWS account. Applying it needs an account this repository does not use.

```mermaid
flowchart TD
  gitops["Argo CD Application"] --> helm["Airflow Helm values"]
  helm --> sched["Scheduler"]
  helm --> meta["PostgreSQL and PgBouncer"]
  sched --> pods["KubernetesExecutor task pods"]
  pods --> sparkop["Spark Operator"]
  sparkop --> driver["Spark driver and executors"]
  pool["Karpenter NodePool"] --> nodes["On-demand amd64 nodes"]
  nodes --> pods
  nodes --> driver
```

| Manifest | Status |
| --- | --- |
| `kubernetes/kind/cluster.yaml` | kind sketch, one control plane and two workers. Cluster not created |
| `kubernetes/airflow/values.yaml` | `KubernetesExecutor`, tag `2.11.0`, PostgreSQL, PgBouncer, StatsD. Helm hooks off for GitOps. Unapplied |
| `kubernetes/gitops/application.yaml` | Argo CD Application for `kubernetes/airflow`. Unsynced |
| `kubernetes/spark-operator/README.md` | Operator not installed |
| `kubernetes/karpenter/nodepool.yaml` | Limits 64 CPU and 256Gi. Annotation `orchestrascale.io/applied: "false"` |
| `kubernetes/rbac/tenant-team-a.yaml` | Namespace Role for pods and pod logs. ResourceQuota 8 CPU and 16Gi |
| `kubernetes/network-policies/tenant-default-deny.yaml` | Default deny with same-namespace ingress and DNS egress |
| `infrastructure/terraform/main.tf` | Account `000000000000`. Output only. No backend |

Helm install, when someone applies it later, is the chart documented at `https://airflow.apache.org/docs/helm-chart/stable/index.html`:

```bash
helm repo add apache-airflow https://airflow.apache.org
helm upgrade --install airflow apache-airflow/airflow --namespace airflow --create-namespace -f kubernetes/airflow/values.yaml
```

That command has not been run. The chart's current default image is newer than 2.11.0. This repository pins `defaultAirflowTag: "2.11.0"` so the cluster image matches the library the DAGs were written against. Passwords stay out of `values.yaml`.

## Tenants

Synthetic tenants are `team-a` (`tenant-team-a`) and `team-b` (`tenant-team-b`). The API copies the tenant from the bearer token. A path that names the other tenant returns 404. Dev tokens `dev-team-a` and `dev-team-b` are fixtures.

## Observability vocabulary

`observability/grafana/orchestrascale.json` names three stats: `orchestrascale_dag_runs_total`, `orchestrascale_dag_parse_duration_ms`, and `orchestrascale_dispatch_latency_p95_ms`. No process in this repository exports those series, and the dashboard stores no production samples. `observability/prometheus/rules.yaml` is a recording-rule sketch for the same names.

## Companion references

| Repository | Focus |
| --- | --- |
| [H100 GPU factory](https://github.com/JatinF/h100-ai-factory-reference-architecture) | GPU infrastructure acceptance |
| [Healthcare AI factory](https://github.com/JatinF/healthcare-ai-factory-platform) | Synthetic imaging and private inference |
| [IdentityGuard](https://github.com/JatinF/identityguard-agent-platform) | Identity-aware agent control |

Each repository keeps its own evidence. A green scheduler batch here does not measure a GPU, a clinical model, or an identity provider.
