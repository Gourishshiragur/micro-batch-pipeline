# Architecture Notes

## Why batch-level idempotency AND row-level idempotency

A common shortcut is to rely on the Delta `MERGE` alone for idempotency. That works for
correctness (re-applying the same MERGE converges to the same state) but not for cost: on a
large target table, re-scanning and re-merging a batch you've already committed is wasted
compute, every single retry. The batch tracker ledger check is a cheap short-circuit that
avoids that cost entirely — the MERGE only exists as the correctness backstop for the case
where the ledger check itself is bypassed or the batch legitimately needs to update rows.

## Why the DAG executor retries only the failed task

Orchestrators like Airflow or ADF already do this at the pipeline level. This project
implements the same mechanic *within* a single micro-batch job so it degrades gracefully
even without an external orchestrator: if `write` fails after `validate` succeeded,
re-running the job doesn't re-validate — it resumes from `write`. This matters more as
DAGs get deeper; re-running expensive upstream steps on every retry gets costly fast.

## Known simplifications vs. a production deployment

- Local filesystem instead of ADLS/S3 — swap paths in `PipelineConfig` for cloud storage.
- Single-process DAG executor instead of Airflow/ADF — this project models the retry
  *mechanics*, not a full scheduler; a real deployment would still sit behind an orchestrator
  for scheduling, alerting, and cross-pipeline dependencies.
- Reconciliation writes to a local JSONL file — in production this would land in a
  monitored table with alerting hooked to a paging system on `passed=False`.
