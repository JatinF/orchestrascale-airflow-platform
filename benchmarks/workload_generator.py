"""Build a synthetic DAG-run scenario.

5000 runs are the scheduled volume of this scenario. They are not 5000 DAG
definitions and they are not 5000 simultaneous executions.
"""

from __future__ import annotations

from pathlib import Path

from orchestrascale.sdk import render_dag_source

DEFAULT_DEFINITIONS = 100
DEFAULT_RUNS_PER_DEFINITION = 50
DEFAULT_TASKS_PER_RUN = 2
SIMULTANEOUS_CAP_PER_TENANT = 4


def build_scenario(
    definitions: int = DEFAULT_DEFINITIONS,
    runs_per_definition: int = DEFAULT_RUNS_PER_DEFINITION,
    tasks_per_run: int = DEFAULT_TASKS_PER_RUN,
) -> dict:
    runs = []
    dag_ids = []
    for index in range(definitions):
        tenant = "team-a" if index % 2 == 0 else "team-b"
        dag_id = f"synthetic_{tenant.replace('-', '_')}_{index:04d}"
        dag_ids.append({"dag_id": dag_id, "tenant": tenant, "tasks": tasks_per_run})
        for run_index in range(runs_per_definition):
            runs.append(
                {
                    "run_id": f"{dag_id}__{run_index:04d}",
                    "dag_id": dag_id,
                    "tenant": tenant,
                    "tasks": tasks_per_run,
                }
            )
    return {
        "dag_definitions": len(dag_ids),
        "scheduled_runs": len(runs),
        "tasks_defined": len(runs) * tasks_per_run,
        "runs_per_definition": runs_per_definition,
        "simultaneous_cap_per_tenant": SIMULTANEOUS_CAP_PER_TENANT,
        "dags": dag_ids,
        "runs": runs,
    }


def write_dag_files(scenario: dict, directory: Path) -> list[Path]:
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    paths = []
    for dag in scenario["dags"]:
        path = directory / f"{dag['dag_id']}.py"
        path.write_text(
            render_dag_source(dag["dag_id"], dag["tenant"], task_count=int(dag["tasks"])),
            encoding="utf-8",
            newline="\n",
        )
        paths.append(path)
    return paths
