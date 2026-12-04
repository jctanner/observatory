# Bug: `last_run_external_id` is always null in `collector_state`

## Summary

The `collector_state.last_run_external_id` column is written by
`run_collector_cycle` (it passes the `external_id` of the last run in each
batch), but it is null for nearly every pipeline in the production DB. Either
wire it up correctly or drop the column.

## Evidence (2026-10-28)

- `data/observatory.db` `collector_state`: only pipeline 2 has a non-null
  `last_run_external_id` (`3000132787-python-tests`); pipelines 1, 3, 4, 5, 7
  are null despite having collected runs.

## Possible causes

- The scheduler sets it from `runs[-1]["external_id"]`, but runs arrive in
  descending-recency order, so `runs[-1]` is the *oldest* run of the batch —
  the value may be correct-but-useless or clobbered by later empty batches
  (an empty successful cycle sets it back to null).
- GitLab collectors with job filters build composite external IDs
  (`{pipeline_id}-{job_name}`), so the column's semantics ("last run seen")
  are ambiguous for filtered pipelines.

## Fix direction

Decide what the column is for. If nothing reads it, drop it and the scheduler
write. If it is meant to support checkpointing, derive it from the newest run
in the batch and never regress it to null on an empty cycle.

## Status

Open. Split out of
`docs/bugs/open/collector-silent-failures-advance-checkpoint.md`
(related issue 2).
