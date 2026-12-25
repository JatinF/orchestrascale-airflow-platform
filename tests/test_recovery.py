"""Restart the reference scheduler without a second success."""

from orchestrascale.scheduler import DagRunJob, ReferenceScheduler

from benchmarks.run_benchmark import run
from benchmarks.workload_generator import build_scenario


def test_restore_finishes_the_queue_once():
    scheduler = ReferenceScheduler(max_concurrent_per_tenant=1)
    jobs = [DagRunJob(run_id=f"run-{index}", dag_id="orders", tenant="team-a", tasks=2) for index in range(4)]
    scheduler.enqueue(jobs)
    first = scheduler.dispatch()
    assert len(first) == 1
    assert first[0]["state"] == "success"
    restored = ReferenceScheduler.restore(scheduler.snapshot())
    assert restored.enqueue(jobs) == 0
    restored.drain()
    assert len(restored.completed) == 4
    assert restored.completed["run-0"]["attempt"] == 1
    assert sum(row["attempt"] for row in restored.completed.values()) == 4


def test_failed_attempt_retries_once_and_then_stops():
    scheduler = ReferenceScheduler(max_concurrent_per_tenant=2)
    scheduler.enqueue([DagRunJob(run_id="retry-me", dag_id="orders", tenant="team-a", tasks=1, fail_times=1)])
    scheduler.drain()
    assert scheduler.completed["retry-me"]["state"] == "success"
    assert scheduler.completed["retry-me"]["attempt"] == 2
    assert scheduler.enqueue([DagRunJob(run_id="retry-me", dag_id="orders", tenant="team-a")]) == 0


def test_small_airflow_batch_parses_and_completes():
    report = run(definitions=2, runs_per_definition=3, tasks_per_run=2)
    assert report["parse_errors"] == 0
    assert report["parsed_dags"] == 2
    assert report["completed_runs"] == 6
    assert report["task_completion_rate"] == 1
    scenario = build_scenario()
    assert scenario["scheduled_runs"] >= 5000
