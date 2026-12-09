"""Architecture diagram definitions.

Writes docs/diagrams/sketch-*.svg. Edit the specs here, never the SVGs.
Output is deterministic (seeded jitter).
"""

from pathlib import Path

from sketch import write_all

OUT = Path(__file__).resolve().parent

DIAGRAMS = {
    "sketch-architecture": {
        "title": "OrchestraScale: the local path that runs today",
        "subtitle": "Airflow 2.11 library, tenants team-a and team-b, an in-process reference "
        "scheduler. One workstation batch.",
        "rows": [
            {
                "label": "Scheduling (measured)",
                "color": "blue",
                "chain": True,
                "boxes": [
                    ("cli", "Onboarding CLI", "DAG templates", "white"),
                    ("dags", "Synthetic DAG files", "100 definitions", "blue"),
                    ("bag", "Airflow DagBag", "apache-airflow 2.11.0", "blue"),
                    ("ref", "Reference scheduler", "5,000 runs · P95 dispatch\n871 ms",
                     "blue"),
                ],
            },
            {
                "label": "Tenancy and cost (measured)",
                "color": "green",
                "chain": True,
                "boxes": [
                    ("cap", "Tenant cap + quota", "4 runs per tenant", "yellow"),
                    ("led", "Usage ledger", "requested CPU · memory\nruntime", "green"),
                    ("show", "Showback", "by team", "green"),
                ],
            },
            {
                "label": "Spark (measured in-process)",
                "color": "purple",
                "chain": True,
                "boxes": [
                    ("agg", "Synthetic aggregate", "pure function", "purple"),
                    ("mon", "Lifecycle monitor", "SparkApplication states", "purple"),
                ],
            },
        ],
        "edges": [
            ("ref", "cap", None),
        ],
        "notes": ["5,000 scheduled runs are not 5,000 simultaneous executions; the cap is 4 "
                  "per tenant."],
    },
    "sketch-cluster": {
        "title": "The cluster target, written down and ready to apply",
        "subtitle": "Manifests and values in kubernetes/ and infrastructure/. They need a "
        "cluster (kind, minikube or EKS) to be applied and measured.",
        "rows": [
            {
                "label": "Delivery",
                "color": "gray",
                "fill": "white",
                "dash": "6 5",
                "chain": True,
                "boxes": [
                    ("argo", "Argo CD Application", None),
                    ("helm", "Airflow Helm values", "KubernetesExecutor"),
                ],
            },
            {
                "label": "Airflow on Kubernetes",
                "color": "gray",
                "fill": "white",
                "dash": "6 5",
                "boxes": [
                    ("meta", "PostgreSQL + PgBouncer", None),
                    ("sched", "Scheduler", None),
                    ("pods", "Task pods", "per tenant namespace"),
                ],
            },
            {
                "label": "Compute",
                "color": "gray",
                "fill": "white",
                "dash": "6 5",
                "boxes": [
                    ("karp", "Karpenter NodePool", "karpenter.sh/v1\non-demand amd64"),
                    ("drv", "Spark driver + executors", None),
                    ("sop", "Spark Operator", "SparkApplication"),
                ],
            },
        ],
        "edges": [
            ("helm", "sched", None),
            ("helm", "meta", None),
            ("sched", "pods", None),
            ("pods", "sop", None),
            ("sop", "drv", None),
            ("karp", "drv", "nodes"),
        ],
        "notes": ["Decision: NO-GO until a cluster run is measured."],
    },
}

if __name__ == "__main__":
    write_all(DIAGRAMS, OUT)
