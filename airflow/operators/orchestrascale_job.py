"""Re-export so an Airflow plugins path can find the operator."""

from orchestrascale.operator import OrchestraScaleJobOperator

__all__ = ["OrchestraScaleJobOperator"]
