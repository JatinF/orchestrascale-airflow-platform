"""Airflow plugin registration for the local operator."""

from airflow.plugins_manager import AirflowPlugin
from orchestrascale.operator import OrchestraScaleJobOperator


class OrchestraScalePlugin(AirflowPlugin):
    name = "orchestrascale"
    operators = [OrchestraScaleJobOperator]
