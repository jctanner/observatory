# Bug: Data repo collector cannot handle the strat-publication-v1 run-dir layout

## Summary

`strat-pipeline-data` (and, going forward, the other strat data repos)
changed its layout from timestamp directories
(`RHAISTRAT/YYYYMMDD-HHMMSS/…`) to per-run directories
(`RHAISTRAT/run-gitlab-job-<gitlab job id>/…`), each carrying a
`.publication.json` manifest (`contract: strat-publication-v1`) listing
every file with its sha256 checksum, plus a `pipeline-data.json` with run
statistics. The collector's whole-repo model could not represent this:

- **No per-run linkage**: all files were dumped onto the *latest* pipeline
  run and all history was deleted on each new commit, even though the dir
  name encodes the GitLab job id of the run that produced the files.
- **Caps defeat the repo**: the recursive-tree fetch is capped at 10 pages
  (1,000 entries) and storage at 500 files picked as "the last 500 in
  lexicographic order" — against the repo's 12,297 files (69 run dirs +
  471 legacy timestamp dirs), most of the repo was structurally
  un-collectable and the stored slice was arbitrary.
- **Manifest data ignored**: checksums (integrity) and
  `pipeline-data.json` stats (approval rate, dimension scores) were stored
  as opaque blobs at best.

## Fix

`data_repo.py` now detects run-dir repositories (bounded two-level scan for
`run-gitlab-job-<id>` directories) and ingests them incrementally:

- Each run dir is linked to the pipeline run whose `ci_job` artifacts carry
  the same GitLab job id (`job_artifacts.source_ref`), not to the latest run.
- `.publication.json` is the file manifest; file contents are verified
  against its sha256 checksums.
- Ingestion is presence-keyed and idempotent: already-stored run dirs are
  skipped, partially-stored dirs are re-ingested, and at most 25 new dirs
  are ingested per cycle (deferred dirs are picked up by later cycles).
- Legacy timestamp-layout repos keep the whole-repo behavior (with the
  failure-semantics fix from
  `data-repo-silent-failures-wipe-artifacts.md`).

## Not done (follow-up candidates)

- Surfacing `pipeline-data.json` run statistics (approval rate, dimension
  scores) as structured, queryable data instead of stored blobs.
- Run dirs whose job id has no collected run are skipped with a debug log
  (2 of 69 in the current repo); they could be back-filled by resolving the
  job id via the GitLab API.

## Status

Fixed (2026-12-04) for collection; structured stats remain a follow-up.

Related finding while verifying recovery: `rfe-autofixer-results` stores 0
files even on a healthy cycle because its recursive tree yields 1,000
*directory* entries before the first blob (deep timestamp-dir nesting,
~700 top-level dirs) — the legacy 10-page tree cap never reaches a blob.
This repo never had data-repo artifacts, even before the token outage; it
needs either a run-dir layout upstream or a per-directory legacy strategy.
Left as a known limitation.
