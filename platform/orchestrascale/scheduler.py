"""In-process reference scheduler.

This is the measured scheduler for the local benchmark. It is not the Airflow
SchedulerJob and it does not talk to a Kubernetes cluster. A snapshot restores
completed run ids so a restart does not complete the same run twice.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field


@dataclass
class DagRunJob:
    run_id: str
    dag_id: str
    tenant: str
    tasks: int = 1
    fail_times: int = 0
    cpu: float = 1.0
    memory_mb: int = 512


@dataclass
class ReferenceScheduler:
    max_concurrent_per_tenant: int = 4
    queue: list[dict] = field(default_factory=list)
    running: dict[str, dict] = field(default_factory=dict)
    completed: dict[str, dict] = field(default_factory=dict)
    attempts: dict[str, int] = field(default_factory=dict)
    latencies_ms: list[float] = field(default_factory=list)

    def enqueue(self, jobs: list[DagRunJob], queued_at: float | None = None) -> int:
        added = 0
        moment = time.perf_counter() if queued_at is None else queued_at
        for job in jobs:
            if job.run_id in self.completed or job.run_id in self.running:
                continue
            if any(item["run_id"] == job.run_id for item in self.queue):
                continue
            self.queue.append(
                {
                    "run_id": job.run_id,
                    "dag_id": job.dag_id,
                    "tenant": job.tenant,
                    "tasks": job.tasks,
                    "fail_times": job.fail_times,
                    "cpu": job.cpu,
                    "memory_mb": job.memory_mb,
                    "queued_at": moment,
                }
            )
            added += 1
        return added

    def dispatch(self) -> list[dict]:
        finished: list[dict] = []
        remaining: list[dict] = []
        active: dict[str, int] = {}
        for record in self.running.values():
            active[record["tenant"]] = active.get(record["tenant"], 0) + 1
        for item in self.queue:
            tenant = item["tenant"]
            if active.get(tenant, 0) >= self.max_concurrent_per_tenant:
                remaining.append(item)
                continue
            now = time.perf_counter()
            self.attempts[item["run_id"]] = self.attempts.get(item["run_id"], 0) + 1
            attempt = self.attempts[item["run_id"]]
            latency_ms = (now - float(item["queued_at"])) * 1000.0
            self.latencies_ms.append(latency_ms)
            if attempt <= int(item["fail_times"]):
                finished.append(
                    {
                        **item,
                        "state": "failed",
                        "scheduled_at": now,
                        "latency_ms": latency_ms,
                        "attempt": attempt,
                    }
                )
                retry = dict(item)
                retry["queued_at"] = now
                remaining.append(retry)
            else:
                self.completed[item["run_id"]] = {
                    **item,
                    "state": "success",
                    "scheduled_at": now,
                    "latency_ms": latency_ms,
                    "attempt": attempt,
                    "tasks_completed": int(item["tasks"]),
                }
                finished.append(self.completed[item["run_id"]])
            active[tenant] = active.get(tenant, 0) + 1
        self.queue = remaining
        return finished

    def drain(self, limit: int = 100000) -> list[dict]:
        finished: list[dict] = []
        for _ in range(limit):
            if not self.queue:
                break
            before = len(self.queue)
            finished.extend(self.dispatch())
            if len(self.queue) >= before and not finished:
                break
        return finished

    def snapshot(self) -> dict:
        return {
            "queue": list(self.queue),
            "completed": dict(self.completed),
            "attempts": dict(self.attempts),
            "max_concurrent_per_tenant": self.max_concurrent_per_tenant,
        }

    @classmethod
    def restore(cls, payload: dict) -> "ReferenceScheduler":
        scheduler = cls(max_concurrent_per_tenant=int(payload["max_concurrent_per_tenant"]))
        scheduler.queue = list(payload["queue"])
        scheduler.completed = dict(payload["completed"])
        scheduler.attempts = dict(payload["attempts"])
        return scheduler
