"""Collect artifact files from GitLab data/results repositories.

Two repository layouts are supported:

- **Run-dir layout** (``strat-publication-v1``): each pipeline job publishes
  its outputs under ``<root>/run-gitlab-job-<gitlab job id>/`` together with a
  ``.publication.json`` manifest listing every file and its sha256 checksum.
  Directories are linked to the pipeline run that produced them (matched via
  the GitLab job id recorded on ``ci_job`` artifacts) and ingested
  incrementally — already-stored run dirs are skipped, so ingestion is
  idempotent and survives partial failures.
- **Legacy layout**: the whole repository tree is fetched on each new commit
  and linked to the latest run of the pipeline.

Fetch failures raise ``CollectionError`` so the scheduler can surface them;
``last_data_repo_sha`` is only advanced after a successful cycle, and existing
artifacts are never deleted before their replacement has been fetched.
"""

import hashlib
import json
import logging
import re
from urllib.parse import quote_plus, urlparse

import httpx

import backend.config
from backend.collector.artifacts import MAX_FILE_SIZE, _guess_mime
from backend.collector.base import CollectionError

logger = logging.getLogger(__name__)

_RUN_DIR_RE = re.compile(r"^run-gitlab-job-(\d+)$")

# Bounds on API usage per cycle.
_MAX_LIST_PAGES = 20
_MAX_ROOT_DESCENTS = 5
_MAX_TREE_PAGES = 10
_MAX_FILES = 500
_MAX_NEW_RUN_DIRS_PER_CYCLE = 25


def _api_base(repo_url: str) -> str:
    parsed = urlparse(repo_url)
    return f"{parsed.scheme}://{parsed.netloc}/api/v4"


def _project_path(repo_url: str) -> str:
    parsed = urlparse(repo_url)
    path = parsed.path.strip("/")
    if path.endswith(".git"):
        path = path[:-4]
    return path


async def _list_dir(
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    path: str | None = None,
) -> list[dict]:
    """List one directory level (non-recursive), paginated."""
    entries: list[dict] = []
    page = 1
    while page <= _MAX_LIST_PAGES:
        params: dict = {"per_page": 100, "page": page, "ref": default_branch}
        if path is not None:
            params["path"] = path
        resp = await client.get(
            f"/projects/{encoded_path}/repository/tree", params=params
        )
        if resp.status_code != 200:
            raise CollectionError(
                f"Failed to list data repo tree (path={path!r}, page={page}): "
                f"HTTP {resp.status_code}"
            )
        page_data = resp.json()
        if not isinstance(page_data, list) or not page_data:
            break
        entries.extend(page_data)
        if len(page_data) < 100:
            break
        page += 1
    return entries


async def _list_run_dirs(
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
) -> dict[str, str]:
    """Find run-gitlab-job-* directories: {job_id: dir_path}.

    Scans the repository root and (bounded) one level below it, so run dirs
    nested under a grouping directory (e.g. ``RHAISTRAT/``) are found without
    paying for a full recursive tree of a huge legacy repo.
    """
    root = await _list_dir(client, encoded_path, default_branch)
    run_dirs: dict[str, str] = {}
    descend: list[str] = []
    for entry in root:
        if entry.get("type") != "tree":
            continue
        match = _RUN_DIR_RE.match(entry.get("name", ""))
        if match:
            run_dirs[match.group(1)] = entry["path"]
        else:
            descend.append(entry["path"])
    for dir_path in descend[:_MAX_ROOT_DESCENTS]:
        children = await _list_dir(client, encoded_path, default_branch, path=dir_path)
        for child in children:
            if child.get("type") != "tree":
                continue
            match = _RUN_DIR_RE.match(child.get("name", ""))
            if match:
                run_dirs[match.group(1)] = child["path"]
    return run_dirs


async def _fetch_raw(
    client: httpx.AsyncClient,
    encoded_path: str,
    file_path: str,
    default_branch: str,
) -> bytes | None:
    """Fetch raw file content; None when the file does not exist (404)."""
    resp = await client.get(
        f"/projects/{encoded_path}/repository/files/{quote_plus(file_path)}/raw",
        params={"ref": default_branch},
    )
    if resp.status_code == 404:
        return None
    if resp.status_code != 200:
        raise CollectionError(
            f"Failed to fetch data repo file {file_path}: HTTP {resp.status_code}"
        )
    return resp.content


async def _resolve_default_branch(
    client: httpx.AsyncClient, encoded_path: str, results_repo: str
) -> str:
    resp = await client.get(f"/projects/{encoded_path}")
    if resp.status_code != 200:
        raise CollectionError(
            f"Failed to resolve data repo {results_repo}: HTTP {resp.status_code}"
        )
    return resp.json().get("default_branch", "main") or "main"


async def _latest_commit_sha(
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    results_repo: str,
) -> str | None:
    resp = await client.get(
        f"/projects/{encoded_path}/repository/commits",
        params={"per_page": 1, "ref_name": default_branch},
    )
    if resp.status_code != 200:
        raise CollectionError(
            f"Failed to fetch commits for data repo {results_repo}: "
            f"HTTP {resp.status_code}"
        )
    commits = resp.json()
    if not commits:
        return None
    return commits[0]["id"]


async def _set_data_repo_sha(db, pipeline_id: int, sha: str) -> None:
    await db.execute(
        "UPDATE collector_state SET last_data_repo_sha = ? WHERE pipeline_id = ?",
        (sha, pipeline_id),
    )
    await db.commit()


async def _run_pk_for_job(db, pipeline_id: int, job_id: str) -> int | None:
    """Map a GitLab job id to this pipeline's run via its ci_job artifacts."""
    cursor = await db.execute(
        """SELECT ja.pipeline_run_id FROM job_artifacts ja
        JOIN pipeline_runs pr ON pr.id = ja.pipeline_run_id
        WHERE ja.source = 'ci_job' AND ja.source_ref = ? AND pr.pipeline_id = ?
        LIMIT 1""",
        (job_id, pipeline_id),
    )
    row = await cursor.fetchone()
    return row[0] if row else None


async def _ingest_run_dirs(
    db,
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    pipeline: dict,
    run_dirs: dict[str, str],
) -> None:
    """Ingest run-dir repositories incrementally, newest job first."""
    pipeline_id = pipeline["id"]
    ordered = sorted(run_dirs.items(), key=lambda kv: int(kv[0]), reverse=True)
    ingested = 0
    deferred = 0

    for job_id, dir_path in ordered:
        if ingested >= _MAX_NEW_RUN_DIRS_PER_CYCLE:
            deferred += 1
            continue

        cursor = await db.execute(
            "SELECT COUNT(*) FROM job_artifacts WHERE source = 'data_repo' AND source_ref = ?",
            (job_id,),
        )
        (stored_count,) = await cursor.fetchone()

        run_pk = await _run_pk_for_job(db, pipeline_id, job_id)
        if run_pk is None:
            logger.debug(
                "Run dir %s: no collected run for job %s — skipping",
                dir_path, job_id,
            )
            continue

        manifest_bytes = await _fetch_raw(
            client, encoded_path, f"{dir_path}/.publication.json", default_branch
        )
        if manifest_bytes is None:
            logger.debug("Run dir %s has no .publication.json — skipping", dir_path)
            continue
        try:
            manifest = json.loads(manifest_bytes)
        except ValueError:
            logger.warning("Malformed .publication.json in %s — skipping", dir_path)
            continue
        files = manifest.get("files") if isinstance(manifest, dict) else None
        if not isinstance(files, dict) or not files:
            logger.warning("No file manifest in %s — skipping", dir_path)
            continue

        if stored_count >= len(files):
            continue
        if stored_count:
            await db.execute(
                "DELETE FROM job_artifacts WHERE source = 'data_repo' AND source_ref = ?",
                (job_id,),
            )

        stored = 0
        for rel_path, expected_sha in files.items():
            content = await _fetch_raw(
                client, encoded_path, f"{dir_path}/{rel_path}", default_branch
            )
            if content is None:
                continue
            if expected_sha and hashlib.sha256(content).hexdigest() != expected_sha:
                logger.warning(
                    "Checksum mismatch for %s/%s — skipping", dir_path, rel_path
                )
                continue
            if len(content) > MAX_FILE_SIZE:
                logger.debug(
                    "Skipping %s/%s (%d bytes, exceeds limit)",
                    dir_path, rel_path, len(content),
                )
                continue
            await db.execute(
                """INSERT INTO job_artifacts
                    (pipeline_run_id, source, source_ref, file_path, file_size, mime_type, content)
                VALUES (?, 'data_repo', ?, ?, ?, ?, ?)""",
                (run_pk, job_id, f"{dir_path}/{rel_path}", len(content),
                 _guess_mime(rel_path), content),
            )
            stored += 1

        await db.commit()
        ingested += 1
        logger.info(
            "Stored %d data repo files for run dir %s (job %s, run %s)",
            stored, dir_path, job_id, run_pk,
        )

    if deferred:
        logger.info(
            "%d run dir(s) deferred to a later cycle (cap is %d/cycle)",
            deferred, _MAX_NEW_RUN_DIRS_PER_CYCLE,
        )


async def _ingest_legacy(
    db,
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    pipeline: dict,
    run_id: int,
    latest_sha: str,
) -> None:
    """Whole-repo ingestion for timestamp-layout data repos."""
    pipeline_id = pipeline["id"]
    results_repo = pipeline.get("slug", pipeline_id)

    tree: list[dict] = []
    page = 1
    while page <= _MAX_TREE_PAGES:
        resp = await client.get(
            f"/projects/{encoded_path}/repository/tree",
            params={
                "recursive": "true", "per_page": 100, "page": page,
                "ref": default_branch,
            },
        )
        if resp.status_code != 200:
            raise CollectionError(
                f"Failed to fetch tree for data repo {results_repo} "
                f"(page {page}): HTTP {resp.status_code}"
            )
        page_data = resp.json()
        if not isinstance(page_data, list) or not page_data:
            break
        tree.extend(page_data)
        if len(page_data) < 100:
            break
        page += 1

    files = [entry for entry in tree if entry["type"] == "blob"]
    logger.info("Data repo %s: %d files in tree", results_repo, len(files))

    if len(files) > _MAX_FILES:
        logger.warning(
            "Data repo %s has %d files — limiting to newest %d",
            results_repo, len(files), _MAX_FILES,
        )
        files = files[-_MAX_FILES:]

    # The full replacement set is in hand; only now drop the old artifacts.
    await db.execute(
        """DELETE FROM job_artifacts WHERE source = 'data_repo' AND pipeline_run_id IN (
            SELECT id FROM pipeline_runs WHERE pipeline_id = ?
        )""",
        (pipeline_id,),
    )

    stored = 0
    for entry in files:
        file_path = entry["path"]
        content = await _fetch_raw(client, encoded_path, file_path, default_branch)
        if content is None:
            continue
        if len(content) > MAX_FILE_SIZE:
            logger.debug("Skipping %s (%d bytes, exceeds limit)", file_path, len(content))
            continue
        await db.execute(
            """INSERT INTO job_artifacts
                (pipeline_run_id, source, source_ref, file_path, file_size, mime_type, content)
            VALUES (?, 'data_repo', ?, ?, ?, ?, ?)""",
            (run_id, latest_sha[:12], file_path, len(content),
             _guess_mime(file_path), content),
        )
        stored += 1

    await db.commit()
    logger.info(
        "Stored %d data repo files for pipeline %s (sha=%s)",
        stored, pipeline.get("slug"), latest_sha[:8],
    )


async def collect_data_repo(db, pipeline: dict) -> None:
    """Fetch files from a pipeline's data repo and store in job_artifacts."""
    results_repo = None
    pipeline_id = pipeline["id"]

    cursor = await db.execute(
        "SELECT results_repo FROM pipeline_artifact_config WHERE pipeline_id = ? AND status = 'active'",
        (pipeline_id,),
    )
    row = await cursor.fetchone()
    if row:
        results_repo = row[0]

    if not results_repo:
        return

    token = None
    try:
        from backend.crud.credentials import get_credential_for_pipeline
        token = await get_credential_for_pipeline(db, pipeline)
    except Exception:
        pass

    if not token:
        token = backend.config.settings.gitlab_token

    if not token:
        raise CollectionError(
            f"No token available for data repo {results_repo} "
            "(no DB credential, OBSERVATORY_GITLAB_TOKEN unset)"
        )

    encoded_path = quote_plus(_project_path(results_repo))

    async with httpx.AsyncClient(
        base_url=_api_base(results_repo),
        headers={"PRIVATE-TOKEN": token},
        timeout=30.0,
        verify=backend.config.settings.ssl_verify,
        follow_redirects=True,
    ) as client:
        default_branch = await _resolve_default_branch(
            client, encoded_path, results_repo
        )
        latest_sha = await _latest_commit_sha(
            client, encoded_path, default_branch, results_repo
        )
        if latest_sha is None:
            return

        # Get the most recent pipeline run to link artifacts to
        cursor = await db.execute(
            "SELECT id FROM pipeline_runs WHERE pipeline_id = ? ORDER BY started_at DESC LIMIT 1",
            (pipeline_id,),
        )
        run_row = await cursor.fetchone()
        if not run_row:
            logger.debug("No runs for pipeline %s — skipping data repo", pipeline.get("slug"))
            return
        run_id = run_row[0]

        run_dirs = await _list_run_dirs(client, encoded_path, default_branch)
        if run_dirs:
            await _ingest_run_dirs(
                db, client, encoded_path, default_branch, pipeline, run_dirs
            )
            await _set_data_repo_sha(db, pipeline_id, latest_sha)
            return

        # Legacy whole-repo layout, gated on the last processed commit.
        cursor = await db.execute(
            "SELECT last_data_repo_sha FROM collector_state WHERE pipeline_id = ?",
            (pipeline_id,),
        )
        state = await cursor.fetchone()
        if state and state[0] == latest_sha:
            # SHA unchanged — re-link existing artifacts to the latest run
            # so they stay visible as new pipeline runs are created
            await db.execute(
                """UPDATE job_artifacts SET pipeline_run_id = ?
                WHERE source = 'data_repo' AND pipeline_run_id IN (
                    SELECT id FROM pipeline_runs WHERE pipeline_id = ?
                ) AND pipeline_run_id != ?""",
                (run_id, pipeline_id, run_id),
            )
            await db.commit()
            logger.debug(
                "Data repo %s unchanged (sha=%s), re-linked to run %s",
                results_repo, latest_sha[:8], run_id,
            )
            return

        await _ingest_legacy(
            db, client, encoded_path, default_branch, pipeline, run_id, latest_sha
        )
        await _set_data_repo_sha(db, pipeline_id, latest_sha)
