# Bug: Collector silently swallows auth failures and advances the incremental checkpoint

## Summary

When the GitLab API rejects collection requests (expired/invalid token, HTTP error), the collector treats it as a successful cycle with zero runs: no `last_error` is recorded, `consecutive_failures` stays 0, and `last_collected_at` still advances. Because the incremental fetch window is derived from `last_collected_at`, each "healthy" empty cycle moves the window forward — so once credentials are fixed, the outage period is permanently skipped. A week-long outage produces a week-long data gap that incremental collection can never recover from, while `/api/collector/status` reports green the entire time.

## Impact

- **Data loss (unrecoverable via normal collection)**: epic-decomposer has no runs in Observatory for 2026-10-22 through 2026-10-27 — the entire window in which the RHAISTRAT-2413 wrongful-decomposition incident (2026-10-26 20:07 UTC) occurred. Incident forensics had to be done against the GitLab API directly.
- **False health signal**: `collector_status` showed `last_error=None, consecutive_failures=0` for every pipeline throughout the outage. Nothing in the API or UI distinguishes "collected, zero new runs" from "collection broken".
- **Silent credential drift**: all env-provided `OBSERVATORY_GITLAB_TOKEN` values (process env, active `.env` line, and the commented-out one) were expired at GitLab; the only working credential was the Fernet-encrypted row in `platform_credentials` (id=1). The expired env tokens masked this because failures never surfaced.

## Evidence (2026-10-28 investigation)

- `GET /api/pipelines/epic-decomposer/runs?since=2026-10-22` → `total: 0`; DB max `started_at` for pipeline 4 is 2026-10-21T20:07.
- Direct GitLab API calls with each env token → `{"error": "invalid_token", "error_description": "Token is expired..."}`. The same call with the decrypted `platform_credentials` row works (this is how the missing Oct 26 job traces were retrieved).
- GitLab shows epic-decomposer pipelines ran successfully on Oct 24–26 (e.g. pipeline 2991515563) — the runs existed; Observatory just never collected them.
- `collector_status` for the entire outage window: healthy, zero failures, `last_collected_at` advancing on schedule.

## Root cause

Two code paths combine into the failure:

1. **Errors are converted to empty success** — `src/backend/collector/gitlab.py`, `_fetch_pipelines()` (and the same pattern in `collect_runs` / `_resolve_project_id`): on a non-200 response it logs `logger.error(...)` and `return []`. No exception reaches the caller.
2. **The cycle unconditionally records success** — `src/backend/collector/scheduler.py`, `run_collector_cycle()` (~line 103): after `collect_runs` returns (even `[]`), it calls `upsert_collector_state(..., last_collected_at=now, last_error=None, consecutive_failures=0)`.
3. **The checkpoint only moves forward** — `_collection_since()` derives the next fetch window from `last_collected_at - 5min overlap`. Nothing ever re-examines the skipped window.

The `collector should pick up where it left off` change (ca0587a) made this worse in effect: before incremental collection, a recovery would re-fetch everything; now the gap is permanent.

## Fix direction

- Distinguish "empty result" from "failed fetch": have `collect_runs` raise (or return a status/error) when the pipelines endpoint returns non-200 or a malformed body, instead of `return []`.
- In `run_collector_cycle`, on a failed fetch: set `last_error`, increment `consecutive_failures`, and **do not advance `last_collected_at`** so recovery re-scans the outage window automatically.
- Consider a cheap auth canary at the start of each cycle (e.g. `GET /user`): an explicit credential failure should mark the cycle failed regardless of how individual pipeline fetches behave.
- One-off remediation for the current gap: re-run a full scan (`POST /api/collector/run/full`) after fixing the stall below.

## Fix (2026-10-28)

Implemented in `src/backend/`:

- **`collector/base.py`** — new `CollectionError` exception distinguishing a failed fetch from an empty result.
- **`collector/gitlab.py`** — `collect_runs`, `_resolve_project_id`, and `_fetch_pipelines` raise `CollectionError` on non-200 responses, malformed bodies, and `httpx.HTTPError` instead of `return []`.
- **`collector/github.py`** — same conversion; 401/403 get an explicit "credential rejected" message.
- **`collector/scheduler.py`** — `run_collector_cycle` failure path no longer advances `last_collected_at`; it records a concise `last_error` (`TypeName: message`) and increments `consecutive_failures`. A pipeline failing its first cycle gets a state row with no checkpoint, so the next cycle fetches with no `updated_after` window (still one page of recent runs — `POST /api/collector/run/full` is the only true full-history fetch). Post-collection steps (artifact scraping, data repo) moved outside the collection `try` so a DB failure there cannot mark a cycle failed after the checkpoint already advanced.
- **`routers/collector.py`** — background cycles now run via `_spawn_cycle()`, which holds strong task references and logs otherwise-swallowed task exceptions (fixes related issue 1, the full-scan stall).

Deliberately deferred: the auth canary (`GET /user` at cycle start). The pipelines fetch already surfaces auth failures via `CollectionError`, so the canary would only improve error message quality at the cost of one extra API call per pipeline per cycle.

Tests: `test_collector.py` gains scheduler-level failure-semantics tests (checkpoint freeze, failure counting, expired-token → recovery → gap-backfill sequence, first-cycle failure, full-scan flag forwarding); `test_collector_gitlab.py` / `test_collector_github.py` error-path tests updated from "returns empty" to "raises `CollectionError`", plus a filtered-pipeline jobs-fetch failure test. Full suite: 430 passed.

### Review round (DeepSeek reviewer, 2026-10-28)

Independent review verdict: approve-with-nits. Addressed in this diff:

- `_check_pipeline_jobs` (gitlab) now raises `CollectionError` on non-200 / `httpx.HTTPError` / malformed body — previously a failed jobs fetch on a filtered pipeline was indistinguishable from a no-match skip, silently dropping that pipeline's runs while the checkpoint advanced (the same bug one call deeper). Unreachable `return None` removed.
- JSON decoding and body-shape validation now raise `CollectionError` everywhere (gitlab pipelines/jobs/project responses, github `workflow_runs` incl. missing-key and non-list checks) instead of escaping as `JSONDecodeError`/`KeyError` or masquerading as empty success.
- `_resolve_project_id` dead `if not project_id` branch removed; return type tightened to `str`.
- GitHub 401/403 message no longer claims "credential rejected" — 403 also covers rate limits.
- `consecutive_failures` NULL-safety in the failure path (a NULL would previously raise `TypeError` and abort the whole cycle).

Tracked as follow-up: `docs/bugs/open/collector-recovery-window-one-page-truncation.md` (incremental fetches cap at one page, so an outage longer than one page still loses the tail on the first healthy cycle; also no concurrency guard on repeated `/run/full`).

## Acceptance criteria

- [x] With an invalid GitLab token, `collector_status` shows `last_error` populated and `consecutive_failures` incrementing within one cycle
- [x] With an invalid token for N cycles followed by a valid token, the previously-missed runs are collected on the first healthy cycle (checkpoint did not advance past them)
- [x] `last_collected_at` only advances on cycles where collection succeeded
- [x] Test covering the expired-token → recovery → gap-backfill sequence

## Files involved

- `src/backend/collector/gitlab.py` — `_fetch_pipelines()`, `collect_runs()` error paths
- `src/backend/collector/scheduler.py` — `run_collector_cycle()` state upsert, `_collection_since()`
- `src/backend/collector/crud.py` — `upsert_collector_state()`
- `src/backend/collector/github.py` — same `return []` pattern, fix there too

## Related issues (file separately)

1. **Full-scan background task stalls after the first pipeline**: FIXED in this change — `routers/collector.py` now spawns cycles via `_spawn_cycle()` with strong task references and exception logging. (The original `Depends(get_db)` theory was wrong — `get_db()` returns a process-global singleton and never closes — but the fire-and-forget `asyncio.create_task` with no reference and no exception handling made any task failure invisible.)
2. **`last_run_external_id` is always null** in `collector_state` — filed as `docs/bugs/open/collector-state-last-run-external-id-null.md`.

## Status

Code fix complete (2026-10-28), pending the one-off gap backfill (`POST /api/collector/run/full` against the live stack) — keep open until the epic-decomposer Oct 22–27 gap is verified filled.
