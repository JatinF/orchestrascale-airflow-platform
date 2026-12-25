"""Sample pipeline for synthetic tenant team-a."""

from datetime import datetime

from orchestrascale.operator import OrchestraScaleJobOperator

from airflow import DAG

with DAG(
    dag_id="team_a_orders",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["synthetic", "team-a"],
) as dag:
    extract = OrchestraScaleJobOperator(task_id="extract", tenant_id="team-a", cpu=1, memory_mb=512)
    publish = OrchestraScaleJobOperator(task_id="publish", tenant_id="team-a", cpu=1, memory_mb=1024)
    extract >> publish
