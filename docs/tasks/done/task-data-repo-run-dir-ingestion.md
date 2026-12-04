# Task: Data repo collector — run-dir layout + failure semantics

## Summary

Support the `strat-publication-v1` run-dir data repo layout, fix silent
failure semantics that wiped artifacts during credential outages, and
serialize collector cycles.

## Notes

- See `docs/bugs/fixed/data-repo-silent-failures-wipe-artifacts.md` and
  `docs/bugs/fixed/data-repo-new-publication-layout.md`.
- Follow-up candidates: surface `pipeline-data.json` stats as structured
  data; back-fill run dirs whose job id has no collected run via the GitLab
  jobs API; per-directory strategy for deep legacy repos
  (`rfe-autofixer-results`).

## Status

Done (2026-12-03).
