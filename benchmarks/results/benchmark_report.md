# OrchestraScale benchmark report

This file records one workstation batch. It is not an EKS soak and it is not a 24-hour scheduler run.

| Item | Value | Class |
| --- | --- | --- |
| Deployment decision | NO-GO | GATE |
| DAG definitions | 100 | MEASURED count of files in the scenario |
| Scheduled DAG runs in the batch | 5000 | MEASURED completions of the reference scheduler |
| Tasks defined | 10000 | EXAMPLE scenario size, two tasks per run |
| Simultaneous cap per tenant | 4 | GATE enforced by the reference scheduler |
| Airflow parse duration | 927.948 ms | MEASURED with DagBag |
| Airflow parse errors | 0 | MEASURED |
| Reference-scheduler dispatch latency P95 | 871.4754 ms | MEASURED on this process |
| Batch wall clock | 872.094 ms | MEASURED |
| Task completion rate | 1.0 | MEASURED in this batch |
| Airflow version | 2.11.0 | SPEC of the library used to parse |
| Machine | Windows 11 AMD64 cpu_count=8 python=3.12.10 airflow_upstream_os=windows_warning | SPEC of the host that ran the batch |
| Derived showback | team-a $0.024396, team-b $0.024396 | DERIVED from measured runtimes and the price assumption |
| Price assumption | 0.04 USD per CPU-hour, 0.005 USD per GB-hour, as of 2026-10-21 | ASSUMPTION |
| Airflow SchedulerJob | not-run | GATE |
| kind or minikube | not-run | GATE |
| Spark operator submission | not-run | GATE |
| Karpenter provisioning | not-run | GATE |
| EKS | not-run | GATE |

5000 scheduled runs are not 5000 DAG definitions and they are not 5000 simultaneous executions. Definitions: 100. Simultaneous cap: 4 per tenant. The batch finished in one process.

The dispatch latency is the reference scheduler in `platform/orchestrascale/scheduler.py`. Parsing used Apache Airflow's DagBag. Neither number is a cluster scheduler SLO.
