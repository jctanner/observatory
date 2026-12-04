# Bug: Data repo collector silently wipes artifacts and advances its checkpoint on fetch failures

## Summary

`collect_data_repo` treated fetch failures (expired token / HTTP errors) as
"no data": it logged a warning and continued, but still recorded
`last_data_repo_sha` for the latest commit as processed. Worse, in the
legacy layout path it deleted all previously stored `data_repo` artifacts
*before* fetching the replacement tree — so a failed fetch (e.g. 401 during
the October gitlab.com token outage) permanently removed stored artifacts
and then marked the repo as up to date. Every later cycle took the
"SHA unchanged — re-linked" branch, logging success with nothing to
re-link.

This is the same silent-failure pattern fixed for the platform collectors
in `docs/bugs/open/collector-silent-failures-advance-checkpoint.md`, but
`collector/data_repo.py` never received the `CollectionError` treatment.

## Evidence (2026-12-04)

- `collector_state.last_data_repo_sha` is set for `strat-pipeline` and
  `rfe-autofixer`, yet `job_artifacts` contains **zero** `source='data_repo'`
  rows for either pipeline (only `rfe-assessor` has any, 500 rows).
- The cycle logs claim "Data repo … unchanged (sha=…), re-linked to run …"
  for both pipelines — vacuously true, since there is nothing left to link.
- Both env tokens were expired during the outage window (verified: 401
  against `/api/v4/user`), matching the delete→fetch-fail→store-0→mark-sha
  sequence.

## Fix

- `data_repo.py` raises `CollectionError` on project/commit/listing/raw-file
  fetch failures (missing token, non-200 responses).
- `last_data_repo_sha` is only advanced after a successful cycle.
- The legacy path fetches the full replacement tree *before* deleting old
  artifacts.

A related race was found during deployment verification: two concurrent
collector cycles (app reload + manual trigger — cycles had no concurrency
guard) both passed the run-dir "already ingested" check before either
committed, duplicating rows. Fixed by an `asyncio.Lock` serializing
`run_collector_cycle` in `collector/scheduler.py` (also called out in
`collector-recovery-window-one-page-truncation.md`); duplicates from the
race were deduplicated in place.

Fixed in `src/backend/collector/data_repo.py`; tests in
`src/tests/test_collector_data_repo.py`.

## Status

Fixed (2026-12-04). Historical data for the outage window is recoverable by
re-ingestion: null `last_data_repo_sha` (legacy repos) — run-dir repos
re-ingest automatically since ingestion is presence-keyed.
