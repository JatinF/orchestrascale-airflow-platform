"""DAG template and tenant onboarding helpers."""

from __future__ import annotations

from pathlib import Path

from orchestrascale.policy import load_tenants


def render_dag_source(dag_id: str, tenant: str, task_count: int = 2) -> str:
    bound = []
    for index in range(task_count):
        bound.append(
            f"    step_{index} = OrchestraScaleJobOperator(\n"
            f"        task_id='step_{index}',\n"
            f"        tenant_id={tenant!r},\n"
            "        cpu=1,\n"
            "        memory_mb=512,\n"
            "    )"
        )
    if task_count > 1:
        chain = " >> ".join(f"step_{index}" for index in range(task_count))
        bound.append(f"    {chain}")
    body = "\n".join(bound)
    return (
        "from datetime import datetime\n"
        "from airflow import DAG\n"
        "from orchestrascale.operator import OrchestraScaleJobOperator\n"
        "\n"
        "with DAG(\n"
        f"    dag_id={dag_id!r},\n"
        "    start_date=datetime(2026, 1, 1),\n"
        "    schedule=None,\n"
        "    catchup=False,\n"
        "    is_paused_upon_creation=True,\n"
        f"    tags=['synthetic', {tenant!r}],\n"
        ") as dag:\n"
        f"{body}\n"
    )


def onboard(tenant: str, destination: Path) -> dict:
    directory = load_tenants()
    spec = directory[tenant]
    destination = Path(destination)
    destination.mkdir(parents=True, exist_ok=True)
    dag_id = f"{tenant.replace('-', '_')}_onboarding"
    dag_path = destination / f"{dag_id}.py"
    dag_path.write_text(render_dag_source(dag_id, tenant, task_count=2), encoding="utf-8", newline="\n")
    role = {
        "apiVersion": "rbac.authorization.k8s.io/v1",
        "kind": "Role",
        "metadata": {"name": "tenant-workload", "namespace": spec["namespace"]},
        "rules": [
            {"apiGroups": [""], "resources": ["pods", "pods/log"], "verbs": ["get", "list", "watch"]},
        ],
    }
    return {"tenant": tenant, "namespace": spec["namespace"], "dag_path": str(dag_path), "role": role}
