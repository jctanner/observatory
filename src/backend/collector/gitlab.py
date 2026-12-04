"""GitLab CI pipeline collector."""

import asyncio
import logging
from datetime import datetime
from urllib.parse import quote_plus, urlparse

import httpx

import backend.config
from backend.collector.base import CollectionError, PlatformCollector
from backend.collector.job_filter import has_job_filters, matches_job_filter, parse_job_filters

logger = logging.getLogger(__name__)

# Map GitLab pipeline statuses to our internal statuses.
_STATUS_MAP: dict[str, str] = {
    "success": "success",
    "failed": "failed",
    "running": "running",
    "pending": "running",
    "created": "running",
    "canceled": "canceled",
    "cancelled": "canceled",
    "skipped": "canceled",
    "manual": "running",
    "waiting_for_resource": "running",
    "preparing": "running",
    "scheduled": "running",
}


def _gitlab_base_url(repo_url: str) -> str:
    """Derive the GitLab API v4 base URL from a repository URL.

    For example:
        https://gitlab.com/org/repo  -> https://gitlab.com/api/v4
        https://gitlab.cee.redhat.com/org/repo -> https://gitlab.cee.redhat.com/api/v4
    """
    parsed = urlparse(repo_url)
    return f"{parsed.scheme}://{parsed.netloc}/api/v4"


def _project_path_from_url(repo_url: str) -> str:
    """Extract the project path from a GitLab repo URL.

    E.g. "https://gitlab.com/redhat/rhel-ai/agentic-ci/rfe-autofixer"
         -> "redhat/rhel-ai/agentic-ci/rfe-autofixer"
    """
    parsed = urlparse(repo_url)
    path = parsed.path.strip("/")
    # Remove trailing .git if present
    if path.endswith(".git"):
        path = path[:-4]
    return path


def _parse_iso(ts: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp string to a datetime, or return None."""
    if not ts:
        return None
    try:
        # Handle trailing 'Z' and '+00:00' variants
        ts = ts.replace("Z", "+00:00")
        return datetime.fromisoformat(ts)
    except (ValueError, TypeError):
        return None


def _compute_duration(created_at: str | None, updated_at: str | None) -> int | None:
    """Compute duration in seconds between created_at and updated_at."""
    start = _parse_iso(created_at)
    end = _parse_iso(updated_at)
    if start and end:
        delta = (end - start).total_seconds()
        return max(0, int(delta))
    return None


class GitLabCollector(PlatformCollector):
    """Collects pipeline runs from the GitLab CI API."""

    async def collect_runs(
        self,
        db,
        pipeline: dict,
        *,
        since: datetime | None = None,
        full_scan: bool = False,
    ) -> list[dict]:
        # Try DB credential first, then fall back to env var
        token = None
        try:
            from backend.crud.credentials import get_credential_for_pipeline
            token = await get_credential_for_pipeline(db, pipeline)
        except Exception as exc:
            logger.warning("DB credential lookup failed for pipeline %s: %s",
                           pipeline.get("slug", "?"), exc)

        if not token:
            token = backend.config.settings.gitlab_token

        if not token:
            raise CollectionError(
                "GitLab token is not configured (no DB credential, "
                "OBSERVATORY_GITLAB_TOKEN unset)"
            )

        repo_url = pipeline.get("repo_url", "")
        if not repo_url:
            raise CollectionError(f"Pipeline {pipeline.get('slug', '?')} has no repo_url")

        base_url = _gitlab_base_url(repo_url)
        headers = {"PRIVATE-TOKEN": token}

        async with httpx.AsyncClient(
            base_url=base_url,
            headers=headers,
            timeout=30.0,
            verify=backend.config.settings.ssl_verify,
        ) as client:
            # --- Resolve project ID if missing ---
            project_id = pipeline.get("platform_project_id")
            if not project_id:
                project_id = await self._resolve_project_id(client, pipeline, db)

            # --- Parse job filters ---
            jobs_list, patterns_list = parse_job_filters(pipeline)
            filtering = has_job_filters(jobs_list, patterns_list)

            # --- Fetch recent pipelines ---
            return await self._fetch_pipelines(
                client, project_id, repo_url,
                jobs_list=jobs_list,
                patterns_list=patterns_list,
                filtering=filtering,
                since=since,
                full_scan=full_scan,
            )

    async def _resolve_project_id(
        self,
        client: httpx.AsyncClient,
        pipeline: dict,
        db,
    ) -> str:
        """Resolve and persist the GitLab numeric project ID."""
        repo_url = pipeline["repo_url"]
        project_path = _project_path_from_url(repo_url)
        encoded_path = quote_plus(project_path)

        logger.info(
            "Resolving GitLab project ID for path %r (pipeline %s)",
            project_path,
            pipeline.get("slug", "?"),
        )

        try:
            resp = await client.get(f"/projects/{encoded_path}")
            await self._check_rate_limit(resp)

            if resp.status_code != 200:
                raise CollectionError(
                    f"Failed to resolve GitLab project ID for {project_path!r}: "
                    f"HTTP {resp.status_code} — {resp.text[:200]}"
                )

            data = resp.json()
            try:
                project_id = str(data["id"])
            except (KeyError, TypeError) as exc:
                raise CollectionError(
                    f"Malformed project response for {project_path!r}: missing 'id'"
                ) from exc

            # Persist to the pipelines table
            await db.execute(
                "UPDATE pipelines SET platform_project_id = ? WHERE id = ?",
                (project_id, pipeline["id"]),
            )
            await db.commit()

            logger.info(
                "Resolved project %r to ID %s",
                project_path,
                project_id,
            )
            return project_id

        except CollectionError:
            raise
        except httpx.HTTPError as exc:
            raise CollectionError(
                f"HTTP error resolving GitLab project ID for {project_path!r}: {exc}"
            ) from exc
        except ValueError as exc:
            raise CollectionError(
                f"Malformed JSON resolving GitLab project ID for {project_path!r}: {exc}"
            ) from exc

    async def _fetch_pipelines(
        self,
        client: httpx.AsyncClient,
        project_id: str,
        repo_url: str,
        *,
        jobs_list: list[str] | None = None,
        patterns_list: list[str] | None = None,
        filtering: bool = False,
        since: datetime | None = None,
        full_scan: bool = False,
    ) -> list[dict]:
        """Fetch recent pipelines from the GitLab API and return mapped run dicts."""
        jobs_list = jobs_list or []
        patterns_list = patterns_list or []

        pipelines_data: list[dict] = []

        page = 1
        while True:
            try:
                params = {
                    "ref": "main",
                    "per_page": 100,
                    "page": page,
                    "order_by": "id",
                    "sort": "desc",
                }
                if since is not None:
                    params["updated_after"] = since.isoformat()
                resp = await client.get(
                    f"/projects/{project_id}/pipelines",
                    params=params,
                )
                await self._check_rate_limit(resp)

                if resp.status_code != 200:
                    raise CollectionError(
                        f"Failed to fetch pipelines for project {project_id}: "
                        f"HTTP {resp.status_code} — {resp.text[:200]}"
                    )

                page_data = resp.json()
                if not isinstance(page_data, list):
                    raise CollectionError(
                        "Unexpected response format from GitLab pipelines endpoint: "
                        f"{type(page_data).__name__}"
                    )

                pipelines_data.extend(page_data)
                if not full_scan or len(page_data) < 100:
                    break
                page += 1

            except CollectionError:
                raise
            except httpx.HTTPError as exc:
                raise CollectionError(
                    f"HTTP error fetching pipelines for project {project_id}: {exc}"
                ) from exc
            except ValueError as exc:
                raise CollectionError(
                    f"Malformed JSON from GitLab pipelines endpoint "
                    f"for project {project_id}: {exc}"
                ) from exc

        runs: list[dict] = []
        skipped_count = 0
        for p in pipelines_data:
            try:
                pipeline_id = p["id"]
                gitlab_status = p.get("status", "unknown")
                mapped_status = _STATUS_MAP.get(gitlab_status, "unknown")
                created_at = p.get("created_at")
                updated_at = p.get("updated_at")

                if filtering:
                    matched_jobs = await self._check_pipeline_jobs(
                        client, project_id, pipeline_id,
                        jobs_list, patterns_list,
                    )
                    if not matched_jobs:
                        skipped_count += 1
                        continue
                    for mj in matched_jobs:
                        job_status = _STATUS_MAP.get(mj["status"], mapped_status)
                        job_started = mj.get("started_at") or created_at
                        job_finished = mj.get("finished_at") or (
                            updated_at if job_status in ("success", "failed", "canceled") else None
                        )
                        runs.append({
                            "external_id": f"{pipeline_id}-{mj['name']}",
                            "job": mj["name"],
                            "queued_at": created_at,
                            "started_at": job_started,
                            "finished_at": job_finished,
                            "duration_seconds": _compute_duration(job_started, job_finished),
                            "status": job_status,
                            "ref": p.get("ref"),
                            "web_url": p.get("web_url"),
                        })
                else:
                    if mapped_status == "running":
                        resolved = await self._resolve_pipeline_status_from_detail(
                            client, project_id, pipeline_id,
                        )
                        if resolved:
                            mapped_status = resolved

                    effective_finished = (
                        updated_at if mapped_status in ("success", "failed", "canceled") else None
                    )
                    runs.append({
                        "external_id": str(pipeline_id),
                        "job": p.get("source") or None,
                        "queued_at": created_at,
                        "started_at": created_at,
                        "finished_at": effective_finished,
                        "duration_seconds": _compute_duration(created_at, effective_finished),
                        "status": mapped_status,
                        "ref": p.get("ref"),
                        "web_url": p.get("web_url"),
                    })
            except (KeyError, TypeError) as exc:
                logger.warning("Skipping malformed pipeline entry: %s — %s", exc, p)

        if filtering and skipped_count:
            logger.info(
                "Skipped %d pipeline(s) for project %s due to job filter",
                skipped_count,
                project_id,
            )

        logger.info(
            "Fetched %d pipeline run(s) for project %s",
            len(runs),
            project_id,
        )
        return runs

    async def _check_pipeline_jobs(
        self,
        client: httpx.AsyncClient,
        project_id: str,
        pipeline_id: int,
        jobs_list: list[str],
        patterns_list: list[str],
    ) -> list[dict]:
        """Fetch jobs for a CI pipeline and return all matched job dicts.

        Each returned dict has keys ``name``, ``status``, ``started_at``,
        and ``finished_at`` so callers can use job-level timing and status.
        Returns an empty list when no jobs match; fetch failures raise
        ``CollectionError`` so the caller cannot mistake them for a no-match.
        """
        logger.debug(
            "Checking jobs for pipeline %s against filters: jobs=%s, patterns=%s",
            pipeline_id, jobs_list, patterns_list,
        )
        try:
            resp = await client.get(
                f"/projects/{project_id}/pipelines/{pipeline_id}/jobs",
            )
            await self._check_rate_limit(resp)

            if resp.status_code != 200:
                raise CollectionError(
                    f"Failed to fetch jobs for pipeline {pipeline_id}: "
                    f"HTTP {resp.status_code}"
                )

            jobs_data = resp.json()
            if not isinstance(jobs_data, list):
                raise CollectionError(
                    f"Unexpected response format from GitLab jobs endpoint "
                    f"for pipeline {pipeline_id}: {type(jobs_data).__name__}"
                )

            matched: list[dict] = []
            for job in jobs_data:
                name = job.get("name", "")
                if matches_job_filter(name, jobs_list, patterns_list):
                    logger.debug(
                        "Pipeline %s matched job filter via job %r (status=%s)",
                        pipeline_id, name, job.get("status"),
                    )
                    matched.append({
                        "name": name,
                        "status": job.get("status", "unknown"),
                        "started_at": job.get("started_at"),
                        "finished_at": job.get("finished_at"),
                    })

            if not matched:
                job_names = [j.get("name", "") for j in jobs_data]
                logger.debug(
                    "Pipeline %s: no jobs matched filters. Job names: %s",
                    pipeline_id, job_names,
                )

            return matched

        except CollectionError:
            raise
        except httpx.HTTPError as exc:
            raise CollectionError(
                f"HTTP error fetching jobs for pipeline {pipeline_id}: {exc}"
            ) from exc
        except ValueError as exc:
            raise CollectionError(
                f"Malformed JSON from GitLab jobs endpoint for pipeline {pipeline_id}: {exc}"
            ) from exc

    async def _resolve_pipeline_status_from_detail(
        self,
        client: httpx.AsyncClient,
        project_id: str,
        pipeline_id: int,
    ) -> str | None:
        """For pipelines reporting 'running', check jobs to infer real status.

        GitLab parent pipelines with child/bridge jobs can stay 'running' even
        after all jobs have completed.  We fetch the jobs list and derive the
        aggregate status from the individual job statuses.
        """
        try:
            resp = await client.get(
                f"/projects/{project_id}/pipelines/{pipeline_id}/jobs",
            )
            await self._check_rate_limit(resp)
            if resp.status_code != 200:
                return None

            jobs_data = resp.json()
            if not isinstance(jobs_data, list) or not jobs_data:
                logger.debug("Pipeline %s has no jobs — cannot resolve status", pipeline_id)
                return None

            active = {"running", "pending", "preparing", "waiting_for_resource"}
            statuses = [j.get("status", "unknown") for j in jobs_data]
            logger.debug("Pipeline %s job statuses: %s", pipeline_id, statuses)

            # Skip jobs that were never started (manual, scheduled, created, skipped)
            actionable = [s for s in statuses if s not in ("manual", "scheduled", "skipped", "created")]

            if not actionable:
                return "success"

            if any(s in active for s in actionable):
                return None

            if any(s == "failed" for s in actionable):
                return "failed"
            if any(s in ("canceled", "cancelled") for s in actionable):
                return "canceled"
            return "success"

        except httpx.HTTPError:
            return None

    async def _check_rate_limit(self, resp: httpx.Response) -> None:
        """If the GitLab rate-limit remaining is low, sleep briefly."""
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "60"))
            logger.warning(
                "GitLab rate limit hit (429), sleeping %ds",
                retry_after,
            )
            await asyncio.sleep(retry_after)
            return

        remaining = resp.headers.get("RateLimit-Remaining")
        if remaining is not None:
            try:
                remaining_int = int(remaining)
                if remaining_int < 10:
                    logger.warning(
                        "GitLab rate limit nearly exhausted (%d remaining), sleeping 10s",
                        remaining_int,
                    )
                    await asyncio.sleep(10)
            except ValueError:
                pass
