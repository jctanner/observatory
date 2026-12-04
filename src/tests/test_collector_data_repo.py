"""Tests for the data repo collector: failure semantics, run-dir layout,
directory-unit (legacy) layout."""

import hashlib
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from backend.collector.base import CollectionError
from backend.collector.data_repo import collect_data_repo
from backend.database import get_db

REPO_URL = "https://gitlab.com/redhat/rhel-ai/agentic-ci/strat-pipeline-data"
ENCODED_PATH = "redhat%2Frhel-ai%2Fagentic-ci%2Fstrat-pipeline-data"


def _resp(status_code=200, json_data=None, content=b""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data if json_data is not None else {}
    resp.content = content
    resp.text = ""
    return resp


def _client(responses):
    mock = AsyncMock()
    mock.get = AsyncMock(side_effect=responses)
    return mock


def _patch_client(mock_client):
    patcher = patch("httpx.AsyncClient")
    mocked = patcher.start()
    mocked.return_value.__aenter__ = AsyncMock(return_value=mock_client)
    mocked.return_value.__aexit__ = AsyncMock(return_value=False)
    return patcher


async def _seed(db, results_repo=REPO_URL):
    """Seed one pipeline with artifact config, two runs, and a ci_job
    artifact mapping job 111 to run 1. Returns (pipeline_dict, run_ids)."""
    cursor = await db.execute(
        """INSERT INTO pipelines (slug, name, repo_url, platform) VALUES (?, 'P', ?, 'gitlab')""",
        ("strat-pipeline", REPO_URL),
    )
    pipeline_id = cursor.lastrowid
    await db.execute(
        "INSERT INTO pipeline_artifact_config (pipeline_id, results_repo, status) VALUES (?, ?, 'active')",
        (pipeline_id, results_repo),
    )
    run_ids = []
    for ext, started in [("300-old", "2026-12-01T10:00:00Z"), ("301-new", "2026-12-02T10:00:00Z")]:
        cursor = await db.execute(
            """INSERT INTO pipeline_runs (pipeline_id, external_id, status, started_at)
            VALUES (?, ?, 'success', ?)""",
            (pipeline_id, ext, started),
        )
        run_ids.append(cursor.lastrowid)
    # ci_job artifact: job 111 belongs to run 1 (the older run)
    await db.execute(
        """INSERT INTO job_artifacts (pipeline_run_id, source, source_ref, file_path, content)
        VALUES (?, 'ci_job', '111', 'fullsend-output/x.log', ?)""",
        (run_ids[0], b"x"),
    )
    await db.execute(
        "INSERT INTO collector_state (pipeline_id) VALUES (?)", (pipeline_id,),
    )
    await db.commit()

    cursor = await db.execute("SELECT * FROM pipelines WHERE id = ?", (pipeline_id,))
    return dict(await cursor.fetchone()), run_ids


def _manifest(files: dict[str, bytes]) -> bytes:
    return json.dumps({
        "contract": "strat-publication-v1",
        "files": {p: hashlib.sha256(c).hexdigest() for p, c in files.items()},
    }).encode()


def _v1_responses(job_id="111", files=None, root="RHAISTRAT", sha="abc123def456"):
    """Response sequence for a happy-path v1 cycle with one run dir."""
    files = files or {
        "pipeline-data.json": b'{"stats": {}}',
        "strat-reviews/STRAT-1-review.md": b"# review",
    }
    manifest = _manifest(files)
    dir_path = f"{root}/run-gitlab-job-{job_id}"
    return [
        _resp(200, {"default_branch": "main"}),                      # project
        _resp(200, [{"id": sha}]),                                   # commits
        _resp(200, [                                                  # root listing
            {"type": "tree", "path": root, "name": root},
            {"type": "blob", "path": "README.md", "name": "README.md"},
        ]),
        _resp(200, [                                                  # RHAISTRAT listing
            {"type": "tree", "path": dir_path, "name": f"run-gitlab-job-{job_id}"},
        ]),
        _resp(200, content=manifest),                                 # .publication.json
        *[_resp(200, content=c) for c in files.values()],             # file contents
    ]


def _legacy_responses():
    """Response sequence for a directory-unit cycle: one grouping dir with
    two timestamp units, one file each, plus one root blob."""
    return [
        _resp(200, {"default_branch": "main"}),                     # project
        _resp(200, [{"id": "deadbeef42"}]),                         # commits
        _resp(200, [                                                  # root listing
            {"type": "tree", "path": "RHAIRFE", "name": "RHAIRFE"},
            {"type": "blob", "path": "README.md", "name": "README.md"},
        ]),
        _resp(200, [                                                  # RHAIRFE children
            {"type": "tree", "path": "RHAIRFE/20260101-000000", "name": "20260101-000000"},
            {"type": "tree", "path": "RHAIRFE/20260102-000000", "name": "20260102-000000"},
        ]),
        _resp(200, content=b"# readme"),                             # root blob
        _resp(200, [                                                  # newest unit tree
            {"type": "blob", "path": "RHAIRFE/20260102-000000/b.result.md"},
        ]),
        _resp(200, content=b"# newest"),                             # newest unit file
        _resp(200, [                                                  # oldest unit tree
            {"type": "blob", "path": "RHAIRFE/20260101-000000/a.result.md"},
        ]),
        _resp(200, content=b"# oldest"),                             # oldest unit file
    ]


async def _artifacts(db):
    cursor = await db.execute(
        "SELECT pipeline_run_id, source, source_ref, file_path FROM job_artifacts "
        "WHERE source = 'data_repo'"
    )
    return [dict(r) for r in await cursor.fetchall()]


@pytest.mark.asyncio
async def test_no_results_repo_is_noop(client):
    db = await get_db()
    cursor = await db.execute(
        "INSERT INTO pipelines (slug, name, repo_url, platform) VALUES ('p', 'P', 'https://gitlab.com/x/y', 'gitlab')"
    )
    pipeline = {"id": cursor.lastrowid, "slug": "p"}
    await collect_data_repo(db, pipeline)  # must not raise or fetch anything


@pytest.mark.asyncio
async def test_missing_token_raises(client):
    db = await get_db()
    pipeline, _ = await _seed(db)
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = ""
        with pytest.raises(CollectionError, match="No token available"):
            await collect_data_repo(db, pipeline)


@pytest.mark.asyncio
async def test_commit_fetch_failure_freezes_sha(client):
    """A 401 on the commits endpoint raises and does not advance the sha."""
    db = await get_db()
    pipeline, _ = await _seed(db)
    mock_client = _client([
        _resp(200, {"default_branch": "main"}),
        _resp(401, {"error": "invalid_token"}),
    ])
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            with pytest.raises(CollectionError, match="commits"):
                await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    cursor = await db.execute(
        "SELECT last_data_repo_sha FROM collector_state WHERE pipeline_id = ?", (pipeline["id"],)
    )
    assert (await cursor.fetchone())[0] is None


@pytest.mark.asyncio
async def test_legacy_tree_failure_keeps_existing_artifacts(client):
    """A unit tree fetch failure must not delete artifacts already stored."""
    db = await get_db()
    pipeline, run_ids = await _seed(db)
    await db.execute(
        """INSERT INTO job_artifacts (pipeline_run_id, source, source_ref, file_path, content)
        VALUES (?, 'data_repo', 'RHAIRFE/20260100-000000', 'RHAIRFE/20260100-000000/old.md', ?)""",
        (run_ids[1], b"old"),
    )
    await db.commit()

    mock_client = _client([
        _resp(200, {"default_branch": "main"}),
        _resp(200, [{"id": "newsha123"}]),
        _resp(200, [  # root: no run dirs, one plain directory
            {"type": "tree", "path": "RHAIRFE", "name": "RHAIRFE"},
        ]),
        _resp(200, [  # RHAIRFE children: no run dirs
            {"type": "tree", "path": "RHAIRFE/20260100-000000", "name": "20260100-000000"},
            {"type": "tree", "path": "RHAIRFE/20260101-000000", "name": "20260101-000000"},
        ]),
        _resp(401),  # newest (un-ingested) unit tree fetch fails
    ])
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            with pytest.raises(CollectionError, match="tree"):
                await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    rows = await _artifacts(db)
    assert len(rows) == 1 and rows[0]["file_path"] == "RHAIRFE/20260100-000000/old.md"


# ---------------------------------------------------------------------------
# Run-dir layout (strat-publication-v1)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_v1_run_dirs_linked_to_matching_run(client):
    """Run dir files land on the run that produced them, with checksums."""
    db = await get_db()
    pipeline, run_ids = await _seed(db)
    mock_client = _client(_v1_responses(job_id="111"))
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    rows = await _artifacts(db)
    assert len(rows) == 2
    assert all(r["pipeline_run_id"] == run_ids[0] for r in rows)  # job 111's run
    assert all(r["source_ref"] == "111" for r in rows)
    paths = {r["file_path"] for r in rows}
    assert paths == {
        "RHAISTRAT/run-gitlab-job-111/pipeline-data.json",
        "RHAISTRAT/run-gitlab-job-111/strat-reviews/STRAT-1-review.md",
    }

    cursor = await db.execute(
        "SELECT last_data_repo_sha FROM collector_state WHERE pipeline_id = ?", (pipeline["id"],)
    )
    assert (await cursor.fetchone())[0] == "abc123def456"


@pytest.mark.asyncio
async def test_v1_idempotent_second_cycle(client):
    """A second cycle with the same run dir stores nothing new."""
    db = await get_db()
    pipeline, _ = await _seed(db)

    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        for _ in range(2):
            mock_client = _client(_v1_responses(job_id="111"))
            patcher = _patch_client(mock_client)
            try:
                await collect_data_repo(db, pipeline)
            finally:
                patcher.stop()

    rows = await _artifacts(db)
    assert len(rows) == 2


@pytest.mark.asyncio
async def test_v1_unmapped_job_id_skipped(client):
    """A run dir whose job id has no collected run is skipped silently."""
    db = await get_db()
    pipeline, _ = await _seed(db)
    mock_client = _client(_v1_responses(job_id="999"))
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    assert await _artifacts(db) == []


@pytest.mark.asyncio
async def test_v1_checksum_mismatch_skips_file(client):
    """Files whose content does not match the manifest checksum are skipped."""
    db = await get_db()
    pipeline, run_ids = await _seed(db)

    files = {"pipeline-data.json": b'{"stats": {}}'}
    responses = _v1_responses(job_id="111", files=files)
    # Corrupt the file content after the manifest was built
    responses[-1] = _resp(200, content=b"tampered")

    mock_client = _client(responses)
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    assert await _artifacts(db) == []


@pytest.mark.asyncio
async def test_v1_partial_dir_is_reingested(client):
    """A partially-stored run dir is deleted and fully re-ingested."""
    db = await get_db()
    pipeline, run_ids = await _seed(db)
    # Simulate a partial prior ingest: one of two files already stored
    await db.execute(
        """INSERT INTO job_artifacts (pipeline_run_id, source, source_ref, file_path, content)
        VALUES (?, 'data_repo', '111', 'RHAISTRAT/run-gitlab-job-111/pipeline-data.json', ?)""",
        (run_ids[0], b"stale"),
    )
    await db.commit()

    mock_client = _client(_v1_responses(job_id="111"))
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    rows = await _artifacts(db)
    assert len(rows) == 2  # full set, stale row replaced


# ---------------------------------------------------------------------------
# Directory-unit layout (legacy timestamp repos)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_legacy_per_dir_stores_units_and_advances_sha(client):
    db = await get_db()
    pipeline, run_ids = await _seed(db)
    mock_client = _client(_legacy_responses())
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    rows = await _artifacts(db)
    by_path = {r["file_path"]: r for r in rows}
    assert set(by_path) == {
        "README.md",
        "RHAIRFE/20260101-000000/a.result.md",
        "RHAIRFE/20260102-000000/b.result.md",
    }
    # all linked to the latest run, keyed by their unit dir
    assert all(r["pipeline_run_id"] == run_ids[1] for r in rows)
    assert by_path["RHAIRFE/20260101-000000/a.result.md"]["source_ref"] == "RHAIRFE/20260101-000000"
    assert by_path["README.md"]["source_ref"] == ""

    cursor = await db.execute(
        "SELECT last_data_repo_sha FROM collector_state WHERE pipeline_id = ?", (pipeline["id"],)
    )
    assert (await cursor.fetchone())[0] == "deadbeef42"


@pytest.mark.asyncio
async def test_legacy_second_cycle_stores_nothing_new(client):
    """A second cycle re-scans (presence-keyed) but stores nothing new."""
    db = await get_db()
    pipeline, run_ids = await _seed(db)

    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(_client(_legacy_responses()))
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    # Second cycle: same sha -> project, commits, listings only
    second = _client(_legacy_responses()[:4])
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(second)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    rows = await _artifacts(db)
    assert len(rows) == 3  # nothing new, nothing lost


@pytest.mark.asyncio
async def test_legacy_file_cap_defers_units(client, monkeypatch):
    """Units beyond the per-cycle file cap are deferred to later cycles."""
    import backend.collector.data_repo as data_repo_mod
    monkeypatch.setattr(data_repo_mod, "_MAX_FILES_PER_CYCLE", 1)

    db = await get_db()
    pipeline, _ = await _seed(db)
    responses = _legacy_responses()
    # newest unit's tree lists two files; cap reached inside it, and the
    # oldest unit must be deferred (its fetches never happen)
    responses[5] = _resp(200, [
        {"type": "blob", "path": "RHAIRFE/20260102-000000/b.result.md"},
        {"type": "blob", "path": "RHAIRFE/20260102-000000/c.result.md"},
    ])
    responses.insert(6, _resp(200, content=b"# second"))
    del responses[8:]  # oldest unit tree + file never fetched

    mock_client = _client(responses)
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    paths = {r["file_path"] for r in await _artifacts(db)}
    # root blob + both files of the newest unit stored; oldest unit deferred
    assert paths == {
        "README.md",
        "RHAIRFE/20260102-000000/b.result.md",
        "RHAIRFE/20260102-000000/c.result.md",
    }


@pytest.mark.asyncio
async def test_legacy_ingests_root_level_timestamp_dirs(client):
    """Timestamp dirs directly at the root are units (no grouping dir)."""
    db = await get_db()
    pipeline, run_ids = await _seed(db)
    mock_client = _client([
        _resp(200, {"default_branch": "main"}),
        _resp(200, [{"id": "cafe123456"}]),
        _resp(200, [  # root: two timestamp dirs + a blob
            {"type": "tree", "path": "2026-05-27T22-56-17Z", "name": "2026-05-27T22-56-17Z"},
            {"type": "tree", "path": "2026-05-28T02-40-27Z", "name": "2026-05-28T02-40-27Z"},
            {"type": "blob", "path": "summary.json", "name": "summary.json"},
        ]),
        # descents into root dirs look for run dirs (none; children are blobs)
        _resp(200, [{"type": "blob", "path": "2026-05-27T22-56-17Z/report.md"}]),
        _resp(200, [{"type": "blob", "path": "2026-05-28T02-40-27Z/report.md"}]),
        # root blob raw fetch
        _resp(200, content=b"{}"),
        # newest unit tree + file
        _resp(200, [{"type": "blob", "path": "2026-05-28T02-40-27Z/report.md"}]),
        _resp(200, content=b"newest report"),
        # oldest unit tree + file
        _resp(200, [{"type": "blob", "path": "2026-05-27T22-56-17Z/report.md"}]),
        _resp(200, content=b"oldest report"),
    ])
    with patch("backend.collector.data_repo.backend.config") as mock_config:
        mock_config.settings.gitlab_token = "fake-token"
        patcher = _patch_client(mock_client)
        try:
            await collect_data_repo(db, pipeline)
        finally:
            patcher.stop()

    paths = {r["file_path"] for r in await _artifacts(db)}
    assert paths == {
        "summary.json",
        "2026-05-27T22-56-17Z/report.md",
        "2026-05-28T02-40-27Z/report.md",
    }
