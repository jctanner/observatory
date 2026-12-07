# Session Log

## 2026-06-01

Agent: claude-opus-4-6

Completed:
- Scaffolded agent work ledger directory structure
- Created AGENTS.md with project conventions
- Created 7 phase plan docs (docs/plans/phase-01 through phase-07)
- Created 6 milestone docs (M1-bootstrap through M6-production)
- Decomposed all phases into 38 task files in docs/tasks/pending/
- Rewrote PLAN.md as an index linking to phases, milestones, and tasks
- Added provenance (commands, packages, containers, SBOMs, vulnerabilities) to data model and plan

Discovered:
- Original PLAN.md was a symlink to another repo — created PLAN.md as a standalone file

Next:
- Begin Phase 1 implementation when ready


## 2026-07-02

Agent: codex

Completed:
- Added Admin full runtime data wipe endpoint and UI action.
- Preserved pipeline configuration, pipeline metadata, API keys, and platform credentials during wipe.
- Added API coverage for runtime deletion and configuration preservation.

Discovered:
- Existing retention purge is age-based and still returns OTEL log/metric counts; updated stale retention test expectation.

Validation:
- uv run pytest src/tests/test_admin_api.py src/tests/test_retention.py
- npm --prefix src/frontend run build


## 2026-07-12

Agent: codex

Completed:
- Added additive claim-assurance persistence, idempotent legacy backfill, and
  v2 APIs for extraction, verification, explanation, evidence, overrides,
  regression runs, receipts, histories, and metrics.
- Added element-level coverage and decontextualization comparison provenance.
- Added the Claim Assurance UI with source decisions, occurrences, evidence,
  version histories, improvement routes, overrides, and replay status.
- Added a backup/rollback migration runbook and lifecycle API tests.

Validation:
- `pytest -q src/tests/test_claim_assurance.py src/tests/test_admin_api.py` — 9 passed
- `ruff check` for changed backend/test files
- `npm --prefix src/frontend run build`

Discovered:
- The broader checkout has unrelated existing failures in OTLP routing,
  artifact parsing expectations, collector mocks, and stale seed-count tests;
  focused legacy admin compatibility and claim-assurance suites pass.


## 2026-07-14

Agent: codex

Completed:
- Migrated `/hallucinations` from legacy mutable verdict/explanation reads to
  occurrence-oriented immutable Claim Assurance v2 triage endpoints.
- Added effective-verdict summaries and filters, occurrence-specific history,
  structured evidence, explanations, overrides, regression results, Jira
  filtering, direct occurrence URLs, and explicit partial-processing states.
- Updated `/claim-assurance` to show the same effective occurrence verdict
  counts while preserving every historical verification and explanation run.
- Rebuilt and redeployed Observatory; live v2 counts were 297 occurrences, 230
  supported, 12 contradicted, 3 insufficient-evidence, and 52 not verified.

Validation:
- `./.venv/bin/pytest -q src/tests/test_claim_assurance.py` — 10 passed
- `./.venv/bin/ruff check` on changed backend and test files — passed
- `npm test` — 5 passed
- `npm run build` — passed
- `make host-rebuild-observatory` — rollout completed
- Live smoke: v2 triage summary/list/explanations/history returned data and
  `/hallucinations` plus `/claim-assurance` returned HTTP 200.

Discovered:
- The full backend suite currently has 245 passing and 37 unrelated failures
  in OTLP routing, artifact parsing, collector mocks, and stale seed counts.


## 2026-07-16

Agent: codex

Completed:
- Implemented additive semantic claim consolidation for Claim Assurance v2:
  SQLite FTS5 candidate retrieval, reproducible candidates, structured
  equivalence decisions, canonical groups, append-only memberships, resumable
  receipts, policy gates, and metrics.
- Added review APIs and Hallucinations UI controls for candidate decisions,
  canonical group inspection, group creation, reviewed merging, splitting,
  retirement, related claims, source occurrences, and decision provenance.
- Added ingestion-time bounded candidate generation for newly created exact text
  identities while preserving immutable occurrence and verification histories.
- Added a versioned labeled dataset, baseline audit script/report, additive
  identity ADR, and migration/rollback notes.
- Added verification-reuse opportunity reporting; actual reuse remains disabled.
- Added rollback protection for failed reviewed group merges so rejected
  compatibility conflicts do not persist partial human decisions.
- Added durable consolidation evaluation records and required automatic policies
  to reference a recorded passing evaluation run before automatic assignment can
  run.
- Extended the verification-reuse opportunity report with simulation-only
  source/reused run provenance, agreement counts, estimated token/cost savings,
  and invalidation reasons while leaving reuse disabled.
- Extended `scripts/audit-claim-consolidation.py` to emit an
  API-recordable evaluation payload for labeled-dataset audits while preserving
  the non-authorizing zero-prediction baseline.
- Added Claim Consolidation UI panels for automatic-assignment evaluation runs
  and verification-reuse simulation/invalidation evidence without exposing any
  automation enablement control.
- Added `scripts/check-claim-consolidation-gates.py` and tests so operators can
  check automatic-assignment and reuse authorization evidence before changing a
  policy.
- Extended the gate checker to fetch the latest evaluation and reuse simulation
  directly from a running Observatory API with `--api-base-url`.
- Added `GET /api/v2/claim-consolidation/gate-status` for API-visible automatic
  assignment and verification-reuse authorization status.
- Added checked-in synthetic passing evaluation and reuse-report fixtures to
  exercise gate mechanics without treating them as production evidence.

Validation:
- `./.venv/bin/ruff check src/backend/crud/claim_consolidation.py src/backend/routers/claim_consolidation.py src/backend/schemas/claim_consolidation.py src/backend/database.py src/backend/metrics.py src/backend/routers/claim_assurance.py src/backend/crud/claim_assurance.py src/backend/crud/claim_triage.py src/backend/jobs/retention.py src/backend/crud/hallucinations.py src/tests/test_claim_consolidation.py scripts/audit-claim-consolidation.py` — passed
- `./.venv/bin/pytest src/tests/test_claim_consolidation.py src/tests/test_claim_assurance.py` — 18 passed
- `./.venv/bin/pytest src/tests/test_claim_consolidation.py` — 8 passed after
  adding the evaluation-run policy gate
- `./.venv/bin/pytest src/tests/test_claim_consolidation.py` — 8 passed after
  adding reuse simulation and invalidation assertions
- `./.venv/bin/pytest src/tests/test_claim_consolidation_audit.py src/tests/test_claim_consolidation.py src/tests/test_claim_assurance.py` — 19 passed
- `./.venv/bin/python scripts/audit-claim-consolidation.py --dataset data/semantic-claim-equivalence-v1.json --threshold 0.20 --evaluation-run-id semantic-claim-equivalence-v1-baseline --retrieval-revision token-overlap-threshold-0.20` — emitted recordable evaluation with null precision and zero automatic predictions
- `npm test -- ClaimConsolidation` — 1 passed
- `npm run build` — passed with the existing Vite chunk-size warning
- `./.venv/bin/pytest src/tests/test_claim_consolidation_gates.py` — 3 passed
- `./.venv/bin/pytest src/tests/test_claim_consolidation.py` — 9 passed after
  adding the gate-status endpoint
- `npm test -- ClaimConsolidation Hallucinations` — 5 passed
- `npm run build` — passed with the existing Vite chunk-size warning
- `./.venv/bin/python scripts/audit-claim-consolidation.py --dataset data/semantic-claim-equivalence-v1.json --threshold 0.20` — candidate retrieval recall 1.0, candidate volume 11, automatic equivalent predictions 0

Discovered:
- Automatic consolidation is not production-authorized by the baseline dataset;
  automatic precision is undefined because no automatic equivalent predictions
  are emitted.
- Full `./.venv/bin/pytest` currently reports 284 passing and 37 unrelated
  failures in OTLP routing, artifact parser/log expectations, GitLab collector
  mocks, org-pulse fixture expectations, and seed-count tests.


## 2026-07-18

Agent: codex

Completed:
- Added Claim Assurance export reports for asynchronous/offline review.
- Added synchronous JSON and Markdown report endpoints under
  `/api/v2/claims/reports/` with filters for Jira key, occurrence ID,
  normalized claim ID, canonical group, artifact type, pipeline slug, source
  file, claim type, verdict, processing state, explanation route, human review,
  and creation time.
- Added a deterministic report object containing occurrence provenance,
  extraction evaluation, verification history, structured evidence,
  explanations, regression runs, human overrides, canonical-group data, and
  aggregates.
- Added `scripts/export-claim-assurance-report.py` for scoped JSON, Markdown,
  or combined snapshots from a running Observatory API, including printed
  matching/exported occurrence counts and atomic file writes.
- Added Claim Triage export links that carry the supported current table filters
  into JSON and Markdown report downloads.
- Added saved report job endpoints for creating persisted JSON/Markdown
  snapshots, inspecting saved job metadata, and downloading stored artifacts.
- Added retention cleanup for expired claim report jobs.
- Added ADR-0027 for clickable verdict summary filters and implemented the
  verdict-backed summary cards as table-filter controls.

Validation:
- `./.venv/bin/pytest src/tests/test_claim_reports.py` — 4 passed
- `./.venv/bin/pytest src/tests/test_claim_reports.py src/tests/test_claim_assurance.py src/tests/test_claim_consolidation.py` — 23 passed
- `./.venv/bin/pytest src/tests/test_claim_reports.py src/tests/test_claim_assurance.py src/tests/test_claim_consolidation.py src/tests/test_retention.py` — 32 passed
- `npm test -- Hallucinations` — 6 passed
- `npm run build` — passed with the existing Vite chunk-size warning
- `./.venv/bin/python -m py_compile src/backend/crud/claim_reports.py scripts/export-claim-assurance-report.py` — passed

## 2026-10-28 — Fix collector silent failures / checkpoint advance

- Diagnosed expired gitlab.com credential (PAT rejected by GitLab, 401);
  user rotated it via the credentials API — collection healthy again.
- Fixed `docs/bugs/open/collector-silent-failures-advance-checkpoint.md`:
  - `collector/base.py`: new `CollectionError` (failed fetch ≠ empty result)
  - `collector/gitlab.py`, `collector/github.py`: raise `CollectionError` on
    non-200 / malformed / httpx errors instead of `return []`
  - `collector/scheduler.py`: failed cycles record `last_error`, increment
    `consecutive_failures`, and no longer advance `last_collected_at`, so
    recovery re-scans the outage window
  - `routers/collector.py`: background cycles spawned with strong task
    references + exception logging (fixes the full-scan stall)
- Tests: scheduler failure-semantics tests added (checkpoint freeze, failure
  counting, expired-token → recovery → backfill); gitlab/github error-path
  tests updated to expect `CollectionError`. Full suite 428 passed.
- Filed `docs/bugs/open/collector-state-last-run-external-id-null.md`.
- Pending: one-off `POST /api/collector/run/full` to backfill the
  epic-decomposer Oct 22–27 gap.
- DeepSeek review of the fix (approve-with-nits): addressed jobs-fetch
  silent failure on filtered pipelines, JSON/body-shape validation raising
  CollectionError, dead code in _resolve_project_id, 403 message wording,
  NULL consecutive_failures safety, artifact-scrape moved out of the
  collection try, full-scan flag-forwarding + jobs-fetch failure tests.
  Full suite 430 passed.
- Filed docs/bugs/open/collector-recovery-window-one-page-truncation.md
  (review finding #2: one-page incremental cap defeats gap recovery for
  outages larger than one page).

## 2026-12-02 — claim scripts can use an inference gateway

- `scripts/extract-claims.py` and `scripts/verify-claims.py` select the model
  endpoint from the standard Anthropic SDK variables: `ANTHROPIC_BASE_URL`
  (with `ANTHROPIC_API_KEY` or `ANTHROPIC_AUTH_TOKEN`) uses the Messages API
  at that URL, such as an inference gateway; otherwise Vertex AI as before,
  where `ANTHROPIC_VERTEX_BASE_URL` already redirects the SDK. The Claude Code
  subprocess in `verify-claims.py` follows the same choice.
- Checked against a Model Relay Messages endpoint: both scripts' clients
  answered on `claude-sonnet-4-6`.
- `uv run --extra dev python -m pytest -q` — 393 passed

## 2026-12-03 — Data repo collector: run-dir layout, failure semantics, cycle lock

- Diagnosed why strat-pipeline/rfe-autofixer showed "data repo unchanged,
  re-linked" with zero stored artifacts: `collect_data_repo` treated fetch
  failures as empty success, deleted old artifacts before fetching
  replacements, and still advanced `last_data_repo_sha` — the October token
  outage permanently wiped both pipelines' data repo artifacts.
- Rewrote `collector/data_repo.py`:
  - raises `CollectionError` on fetch failures; sha only advances on success;
    legacy path fetches the tree before deleting old artifacts
  - supports the new `strat-publication-v1` run-dir layout
    (`RHAISTRAT/run-gitlab-job-<gitlab job id>/` + `.publication.json`
    manifest): dirs are linked to the run that produced them (via ci_job
    source_ref), checksums verified, ingestion is presence-keyed and
    idempotent, capped at 25 new dirs/cycle
  - legacy timestamp layouts keep whole-repo behavior
- Added `asyncio.Lock` in `collector/scheduler.py` serializing collector
  cycles — verification caught two concurrent cycles (reload + manual
  trigger) double-ingesting run dirs; duplicates were deduped in place.
- New tests: `src/tests/test_collector_data_repo.py` (10). Full suite 440
  passed.
- Recovered strat-pipeline data: 68/69 run dirs, 2,622 files linked to their
  true runs (one dir has no collected run). Bugs moved to
  `docs/bugs/fixed/`.
- Known limitation (documented): `rfe-autofixer-results` stores 0 files —
  its recursive tree yields 1,000 directory entries before the first blob,
  so the legacy 10-page cap never reaches a file. It never had data repo
  artifacts; needs a run-dir layout upstream or a per-directory strategy.
- Ops notes: killed a wedged uvicorn reload worker (stuck in shutdown with
  two cycles in flight); `data/observatory.db` is now 35GB (artifact blobs);
  /tmp tmpfs quota was exhausted by a partial DB copy — removed.

## 2026-12-04 — Per-directory ingestion for legacy data repos; wire up epics + test gen

- Replaced the whole-repo legacy data repo mode (1,000-entry tree window,
  500-file arbitrary slice, delete-and-replace) with per-directory
  ingestion: each top-level timestamp dir is one unit, ingested newest
  first, presence-keyed and idempotent, capped at 2,000 files/cycle,
  linked to the pipeline's latest run. Timestamp dirs are found at the
  root or under a single grouping dir (RHAISTRAT/RHAIRFE); loose root
  files are stored once. The sha gate was dropped for this mode so
  cap-deferred units progress on every cycle.
- Wired up `epic-decomposer → epic-decomposer-results` and
  `test-plan-generator → test-plans-data` in `pipeline_artifact_config`;
  purged rfe-assessor's stale whole-repo slice for re-ingestion.
- Tests: 13 in `test_collector_data_repo.py` (per-dir units, root blobs,
  file-cap deferral, idempotency, failure semantics). Full suite 443
  passed.
- Backfill state after three cycles: strat 69 run dirs/2,639 files;
  epic 70 units/4,018; testgen 178 units/4,026 (complete); rfe-assessor
  5 units/4,002; rfe-autofixer 105 units/4,156. Remaining history
  accumulates at ≤2,000 files/pipeline/cycle on each (daily or manual)
  cycle. 18,841 data_repo rows total, zero duplicates.
- Ops notes: multiple uvicorn reloads during development left a
  lingering worker running intermediate code (duplicate root-blob rows;
  deduped). System suspend/resume stepped the clock, which made log
  timestamps non-monotonic for a while. `data/observatory.db` now ~36GB.

## 2026-12-04 (afternoon) — Backfill to parity

- Measured parity: 18.8k of ~228k data repo files stored; epic 36%,
  testgen 25%, rfe-assessor 3.6%, rfe-autofixer 4.7%. Data repos are
  ~1.2-1.5 GB at full parity — the 36 GB DB is dominated by ci_job
  artifacts (~290k rows), so parity is not a disk risk.
- Sped up ingestion for the backfill (`c457456`): raw file fetches run
  5-way concurrent in chunks of 50; per-cycle file cap 2,000 → 10,000.
  ~9-15 files/sec sustained vs ~3 sequential.
- Found and fixed a parity blocker (`9291f26`): the 10-page unit tree
  cap truncated rfe-assess-data's ~3.5k-file units at exactly 1,000
  files and the presence check then marked them complete. Cap raised to
  100 pages (10k entries, warning on hit); the 7 truncated units were
  purged for full re-ingestion.
- One-off driver `var/backfill_driver.py` (gitignored) triggers cycles
  until per-pipeline file-count parity or two zero-progress cycles;
  progress in `var/backfill.log`.

## 2026-12-07 — Backfill to parity (completion)

- Found that 9291f26's cap raise never landed (a failed multi-edit was
  only half-retried; only the truncation warning shipped) — every
  rfe-assess-data unit kept truncating at exactly 1,000 files, which
  the presence check then treated as complete. Raised the cap for real
  in 9470606, purged the 44 truncated units, re-ran the driver.
- Parity reached: 228,077 data-repo rows, 1.05 GB of blobs (DB 36→37 GB,
  as projected). rfe-assessor 111,940 files (43 full ~3.3k-file units),
  test-plan-generator 16,127, strat-pipeline 76 run dirs / 2,746 files
  (new dirs keep flowing in automatically).
- Known residual (~1.7k files, 2%): epic-decomposer 230 and
  rfe-autofixer ~1,480 short — files appended to already-present units
  after ingestion; presence-keying never re-examines stored units.
  Fix candidate: compare stored counts against unit trees each cycle
  (~700 extra API calls) and re-ingest grown units. Not done.
- Weekend ops: daily cycles + user-triggered runs kept everything
  healthy; the Friday driver had converged early purely because of the
  truncation bug above.
