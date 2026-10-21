# Failure and recovery

## Reference scheduler

`ReferenceScheduler` in `platform/orchestrascale/scheduler.py` is the process the tests restart.

1. `enqueue` skips a run id that is already queued, running, or completed.
2. `dispatch` admits up to `max_concurrent_per_tenant` runs for each tenant in that wave.
3. A job with `fail_times` greater than the attempts so far is recorded as failed and placed back on the queue with a new `queued_at`. The next successful attempt is the completion.
4. `snapshot` stores the queue, the completed map, and the attempt counts.
5. `restore` builds a new scheduler from that snapshot. Completed run ids stay completed, so a second enqueue of the same ids adds nothing.

`tests/test_recovery.py` covers both behaviors: a restored scheduler finishes the remaining queue once, and a single forced failure retries once and then refuses a duplicate enqueue.

The batch benchmark calls `drain` with a limit of 100000 waves. Two tenants and a cap of 4 admit 8 runs per wave, so 5000 runs take 625 waves when every run succeeds.

## What a restart means here

The demonstration persists the in-memory snapshot and constructs a new object. It does not kill an Airflow `scheduler` process, and it does not replay rows in the Airflow metadata database. The gate `airflow-scheduler-process` stays `not-run`.

## Airflow metadata

The Helm values disable Helm hooks on `migrateDatabaseJob` so a GitOps sync can run the migration as a normal job. That job has not been applied. Compose sets `_AIRFLOW_DB_MIGRATE=true` on `airflow-init` only. Compose has not been started, so no migrated schema was observed.

## Spark lifecycle

`LifecycleMonitor` starts at `SUBMITTED`. `driver_started` moves it to `RUNNING`. `application_completed` confirms `COMPLETED` only from `RUNNING`. A completion event that arrives first leaves the state `SUBMITTED` and `confirmed` false. `application_failed` sets `FAILED` and clears confirmation. The monitor does not watch a Kubernetes API.

## Cost of a retry

Showback counts successful completions from the benchmark. A failed attempt is requeued and is not a second billed success. The dollar amount still uses the price assumption in `platform/orchestrascale/cost.py`.
