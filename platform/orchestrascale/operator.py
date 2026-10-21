"""Airflow operator wrapper around the shared job body."""

from __future__ import annotations

import os
from pathlib import Path

from airflow.models import BaseOperator

from orchestrascale.jobs import run_job


class OrchestraScaleJobOperator(BaseOperator):
    """Run one synthetic task after the tenant policy check.

    template_fields stays empty so a rendered template cannot swap the tenant.
    """

    template_fields: tuple[str, ...] = ()
    ui_color = "#1f4b99"

    def __init__(self, *, tenant_id: str, cpu: float = 1, memory_mb: int = 512, **kwargs):
        super().__init__(**kwargs)
        self.tenant_id = tenant_id
        self.cpu = cpu
        self.memory_mb = memory_mb

    def execute(self, context):
        del context
        usage = os.environ.get("ORCHESTRA_USAGE_PATH")
        result = run_job(
            tenant_id=self.tenant_id,
            cpu=self.cpu,
            memory_mb=self.memory_mb,
            usage_path=Path(usage) if usage else None,
        )
        return {
            "status": result["status"],
            "tenant": self.tenant_id,
            "runtime_seconds": result["event"]["runtime_seconds"],
        }
