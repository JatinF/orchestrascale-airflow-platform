"""Sample pipeline for synthetic tenant team-b."""

from datetime import datetime

from orchestrascale.operator import OrchestraScaleJobOperator

from airflow import DAG

with DAG(
    dag_id="team_b_events",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["synthetic", "team-b"],
) as dag:
    collect = OrchestraScaleJobOperator(task_id="collect", tenant_id="team-b", cpu=1, memory_mb=512)
