"""Collect artifact files from GitLab data/results repositories.

Two repository layouts are supported:

- **Run-dir layout** (``strat-publication-v1``): each pipeline job publishes
  its outputs under ``<root>/run-gitlab-job-<gitlab job id>/`` together with a
  ``.publication.json`` manifest listing every file and its sha256 checksum.
  Directories are linked to the pipeline run that produced them (matched via
  the GitLab job id recorded on ``ci_job`` artifacts) and ingested
  incrementally — already-stored run dirs are skipped, so ingestion is
  idempotent and survives partial failures.
- **Directory-unit layout** (legacy timestamp repos): each top-level
  timestamp directory is ingested as one unit, newest first, linked to the
  pipeline's latest run. Timestamp directories live either at the repository
  root or under a single grouping directory (e.g. ``RHAISTRAT/``).

Both modes are incremental and idempotent (presence-keyed on the directory),
bounded per cycle, and never delete previously stored artifacts. Fetch
failures raise ``CollectionError`` so the scheduler can surface them;
``last_data_repo_sha`` is only advanced after a successful cycle.
"""

import asyncio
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

# Root-level files (README, summary.json, …) are stored once under this
# source_ref; directory paths can never be empty, so it cannot collide.
_ROOT_SOURCE_REF = ""

# Bounds on API usage per cycle.
_MAX_LIST_PAGES = 20
_MAX_ROOT_DESCENTS = 5
# Unit trees paginate up to this many pages (100 entries each); a unit
# larger than this is stored partially and logged. Sized so the known
# ~3.5k-file units of rfe-assess-data fit completely.
_MAX_TREE_PAGES = 100
_MAX_NEW_RUN_DIRS_PER_CYCLE = 25
_MAX_FILES_PER_CYCLE = 10000

# Raw file fetches run concurrently (bounded) to keep large backfills
# practical; ~5 in flight stays well under GitLab's per-token rate limit.
_FETCH_CONCURRENCY = 5
_FETCH_CHUNK = 50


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


async def _scan_layout(
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
) -> tuple[dict[str, str], list[str], list[dict]]:
    """Scan the repository's top levels.

    Returns ``(run_dirs, units, root_blobs)``: run dirs keyed by job id,
    directory-unit paths for legacy ingestion, and top-level blob entries.
    Scans the root and (bounded) one level below it, so run dirs and
    timestamp dirs nested under a grouping directory are found without
    paying for a full recursive tree of a huge repo.
    """
    root = await _list_dir(client, encoded_path, default_branch)
    run_dirs: dict[str, str] = {}
    root_dirs: list[str] = []
    root_blobs: list[dict] = []
    for entry in root:
        if entry.get("type") == "blob":
            root_blobs.append(entry)
        elif entry.get("type") == "tree":
            match = _RUN_DIR_RE.match(entry.get("name", ""))
            if match:
                run_dirs[match.group(1)] = entry["path"]
            else:
                root_dirs.append(entry["path"])

    child_blobs: list[dict] = []
    child_dirs: list[str] = []
    for dir_path in root_dirs[:_MAX_ROOT_DESCENTS]:
        children = await _list_dir(client, encoded_path, default_branch, path=dir_path)
        for child in children:
            if child.get("type") == "blob":
                child_blobs.append(child)
            elif child.get("type") == "tree":
                match = _RUN_DIR_RE.match(child.get("name", ""))
                if match:
                    run_dirs[match.group(1)] = child["path"]
                else:
                    child_dirs.append(child["path"])

    # Timestamp directories live either at the root or under a single
    # grouping directory; pick the level that actually holds them. Loose
    # files under a grouping directory are stored as root files; files
    # inside root-level units belong to those units (stored once via their
    # unit tree), so they are not treated as root files.
    if len(root_dirs) == 1:
        units = child_dirs
        root_blobs.extend(child_blobs)
    else:
        units = root_dirs
    return run_dirs, units, root_blobs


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


async def _fetch_files(
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    paths: list[str],
) -> list[bytes | None]:
    """Fetch raw file contents concurrently (bounded); None per 404.
    Raises the first fetch error so a failed cycle makes no progress."""
    sem = asyncio.Semaphore(_FETCH_CONCURRENCY)

    async def _one(path: str) -> bytes | None:
        async with sem:
            return await _fetch_raw(client, encoded_path, path, default_branch)

    results = await asyncio.gather(
        *(_one(p) for p in paths), return_exceptions=True
    )
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return results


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


async def _relink_to_latest_run(db, pipeline_id: int, run_id: int) -> None:
    """Keep legacy-layout artifacts visible on the pipeline's latest run."""
    await db.execute(
        """UPDATE job_artifacts SET pipeline_run_id = ?
        WHERE source = 'data_repo' AND pipeline_run_id IN (
            SELECT id FROM pipeline_runs WHERE pipeline_id = ?
        ) AND pipeline_run_id != ?""",
        (run_id, pipeline_id, run_id),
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


async def _stored_count(db, pipeline_id: int, source_ref: str) -> int:
    cursor = await db.execute(
        """SELECT COUNT(*) FROM job_artifacts ja
        JOIN pipeline_runs pr ON pr.id = ja.pipeline_run_id
        WHERE ja.source = 'data_repo' AND ja.source_ref = ? AND pr.pipeline_id = ?""",
        (source_ref, pipeline_id),
    )
    return (await cursor.fetchone())[0]


async def _store_file(db, run_id: int, source_ref: str, file_path: str, content: bytes) -> None:
    await db.execute(
        """INSERT INTO job_artifacts
            (pipeline_run_id, source, source_ref, file_path, file_size, mime_type, content)
        VALUES (?, 'data_repo', ?, ?, ?, ?, ?)""",
        (run_id, source_ref, file_path, len(content), _guess_mime(file_path), content),
    )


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

        stored_count = await _stored_count(db, pipeline_id, job_id)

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
            await _store_file(db, run_pk, job_id, f"{dir_path}/{rel_path}", content)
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


async def _fetch_unit_tree(
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    unit_path: str,
) -> list[dict]:
    """Fetch a directory unit's recursive tree, paginated."""
    entries: list[dict] = []
    page = 1
    while page <= _MAX_TREE_PAGES:
        resp = await client.get(
            f"/projects/{encoded_path}/repository/tree",
            params={
                "path": unit_path, "recursive": "true",
                "per_page": 100, "page": page, "ref": default_branch,
            },
        )
        if resp.status_code != 200:
            raise CollectionError(
                f"Failed to fetch tree for data repo directory {unit_path} "
                f"(page {page}): HTTP {resp.status_code}"
            )
        page_data = resp.json()
        if not isinstance(page_data, list) or not page_data:
            break
        entries.extend(page_data)
        if len(page_data) < 100:
            break
        page += 1
    if page > _MAX_TREE_PAGES:
        logger.warning(
            "Data repo unit %s exceeds %d tree entries — stored partially",
            unit_path, _MAX_TREE_PAGES * 100,
        )
    return entries


async def _ingest_dir_units(
    db,
    client: httpx.AsyncClient,
    encoded_path: str,
    default_branch: str,
    pipeline: dict,
    run_id: int,
    units: list[str],
    root_blobs: list[dict],
) -> None:
    """Ingest legacy timestamp-layout repos one directory at a time,
    newest first, linked to the pipeline's latest run."""
    pipeline_id = pipeline["id"]
    slug = pipeline.get("slug")
    stored_total = 0

    root_stored = 0
    if root_blobs and await _stored_count(db, pipeline_id, _ROOT_SOURCE_REF) == 0:
        for entry in root_blobs:
            content = await _fetch_raw(
                client, encoded_path, entry["path"], default_branch
            )
            if content is None or len(content) > MAX_FILE_SIZE:
                continue
            await _store_file(db, run_id, _ROOT_SOURCE_REF, entry["path"], content)
            root_stored += 1
        await db.commit()
        if root_stored:
            logger.info(
                "Stored %d root data repo files for pipeline %s", root_stored, slug
            )

    deferred = 0
    for unit_path in sorted(units, reverse=True):
        if stored_total >= _MAX_FILES_PER_CYCLE:
            deferred += 1
            continue
        if await _stored_count(db, pipeline_id, unit_path) > 0:
            continue

        tree = await _fetch_unit_tree(client, encoded_path, default_branch, unit_path)
        blobs = [entry for entry in tree if entry.get("type") == "blob"]
        stored = 0
        for chunk_start in range(0, len(blobs), _FETCH_CHUNK):
            chunk = blobs[chunk_start:chunk_start + _FETCH_CHUNK]
            contents = await _fetch_files(
                client, encoded_path, default_branch,
                [blob["path"] for blob in chunk],
            )
            for blob, content in zip(chunk, contents):
                if content is None or len(content) > MAX_FILE_SIZE:
                    continue
                await _store_file(db, run_id, unit_path, blob["path"], content)
                stored += 1
        await db.commit()
        stored_total += stored
        if stored:
            logger.info(
                "Stored %d data repo files for pipeline %s from %s",
                stored, slug, unit_path,
            )

    if deferred:
        logger.info(
            "%d data repo dir(s) deferred to a later cycle (cap is %d files/cycle)",
            deferred, _MAX_FILES_PER_CYCLE,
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

        run_dirs, units, root_blobs = await _scan_layout(
            client, encoded_path, default_branch
        )
        if run_dirs:
            await _ingest_run_dirs(
                db, client, encoded_path, default_branch, pipeline, run_dirs
            )
            await _set_data_repo_sha(db, pipeline_id, latest_sha)
            return

        # Legacy timestamp layout: presence-keyed like the run-dir layout,
        # so units deferred by the per-cycle cap are picked up on the next
        # cycle even when the repo has not changed.
        await _ingest_dir_units(
            db, client, encoded_path, default_branch, pipeline, run_id,
            units, root_blobs,
        )
        await _relink_to_latest_run(db, pipeline_id, run_id)
        await _set_data_repo_sha(db, pipeline_id, latest_sha)
