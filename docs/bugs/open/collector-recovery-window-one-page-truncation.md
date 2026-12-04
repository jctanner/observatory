# Bug: Recovery window is truncated to one page, then the checkpoint jumps to now

## Summary

Incremental (non-`full_scan`) collection fetches are capped at a single page:
GitLab at 100 runs (`collector/gitlab.py`, `_fetch_pipelines` —
`if not full_scan or len(page_data) < 100: break`), GitHub at 20
(`collector/github.py` — `per_page: 20`, one page). After an outage, the first
healthy cycle re-scans from the frozen checkpoint, but collects only the
newest page of runs and then advances `last_collected_at` to now. Any outage
producing more runs than one page loses the older tail permanently — the same
data-gap failure mode as
`docs/bugs/open/collector-silent-failures-advance-checkpoint.md`, surviving
that fix.

## Impact

A week-long outage on a busy repo (esp. GitHub, 20-run pages) very likely
exceeds one page. The acceptance criterion "previously-missed runs are
collected on the first healthy cycle" only holds for gaps smaller than one
page.

## Fix direction

- Paginate whenever the previous page came back full, regardless of
  `full_scan` (keep `full_scan` only to bypass the `since` window), or
- at minimum, when a page comes back full on an incremental fetch, do not
  advance the checkpoint past the oldest run actually collected.
- Related: repeated `POST /api/collector/run/full` calls have no concurrency
  guard and share the single global DB connection; overlapping full scans are
  a quota/DB-lock risk. Unbounded pagination has no max-page guard.

## Status

Open. Found by the DeepSeek review of the silent-failure fix (2026-10-28),
finding #2.
