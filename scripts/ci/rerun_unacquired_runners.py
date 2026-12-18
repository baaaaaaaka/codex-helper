#!/usr/bin/env python3
"""Safely re-run GitHub Actions workflow runs that failed solely due to
unacquired hosted runners (0 steps + GitHub's runner-acquisition failure
annotation).

Real test failures, non-acquisition cancellations (such as manual cancels or
cancel-in-progress), superseded runs, external-fork runs, and runs that already
reached the retry cap are never re-run.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any

UNACQUIRED_MARKER = (
    "the job was not acquired by runner of type hosted even after multiple attempts"
)

# Summary/aggregator jobs whose sole job is checking upstream `needs.*.result`.
# Reusable workflow invocations prefix job names with `<caller_job> / `, so we
# compare against the trailing segment after ` / `.
AGGREGATOR_JOB_NAMES = frozenset(
    {
        "Test",
        "Nightly",
        "Race test (core and channel)",
    }
)

PASSING_CONCLUSIONS = frozenset({"success", "skipped", "neutral"})


@dataclass(frozen=True)
class RerunDecision:
    should_rerun: bool
    reason: str
    unacquired_jobs: tuple[dict[str, Any], ...] = ()
    blocking_jobs: tuple[str, ...] = ()


def is_aggregator_job(name: str) -> bool:
    leaf = name.rsplit(" / ", 1)[-1].strip()
    return leaf in AGGREGATOR_JOB_NAMES


def has_unacquired_annotation(annotations: list[dict[str, Any]]) -> bool:
    for ann in annotations:
        message = str(ann.get("message") or "").lower()
        if UNACQUIRED_MARKER in message:
            return True
    return False


def is_superseded(run: dict[str, Any], peer_runs: list[dict[str, Any]]) -> bool:
    run_id = int(run["id"])
    run_number = int(run.get("run_number") or 0)
    run_event = str(run.get("event") or "")
    run_branch = str(run.get("head_branch") or "")
    for peer in peer_runs:
        if int(peer["id"]) == run_id:
            continue
        if run_event and str(peer.get("event") or "") != run_event:
            continue
        if run_branch and str(peer.get("head_branch") or "") != run_branch:
            continue
        peer_number = int(peer.get("run_number") or 0)
        if peer_number > run_number or (
            peer_number == run_number and int(peer["id"]) > run_id
        ):
            return True
    return False


def decide_rerun(
    *,
    repo: str,
    run: dict[str, Any],
    jobs: list[dict[str, Any]],
    annotations_by_job_id: dict[int, list[dict[str, Any]]],
    peer_runs: list[dict[str, Any]],
    max_attempts: int = 3,
) -> RerunDecision:
    head_repo = ((run.get("head_repository") or {}).get("full_name") or "").strip()
    if head_repo.lower() != repo.strip().lower():
        return RerunDecision(False, f"external_head_repository:{head_repo or 'unknown'}")

    attempt = int(run.get("run_attempt") or 1)
    if attempt >= max_attempts:
        return RerunDecision(False, f"attempt_limit_reached:{attempt}/{max_attempts}")

    conclusion = str(run.get("conclusion") or "").lower()
    if conclusion not in ("failure", "cancelled"):
        return RerunDecision(False, f"non_retryable_conclusion:{conclusion or 'none'}")

    if is_superseded(run, peer_runs):
        return RerunDecision(False, "superseded_by_newer_run")

    if not jobs:
        return RerunDecision(False, "no_jobs_found")

    unacquired: list[dict[str, Any]] = []
    real_failures: list[str] = []
    non_unacquired_cancels: list[str] = []
    aggregator_failures: list[str] = []

    for job in jobs:
        name = str(job.get("name") or f"job-{job.get('id')}")
        job_conclusion = str(job.get("conclusion") or "").lower()
        if job_conclusion in PASSING_CONCLUSIONS:
            continue

        if is_aggregator_job(name):
            if job_conclusion in ("failure", "cancelled"):
                aggregator_failures.append(name)
                continue
            real_failures.append(f"{name} ({job_conclusion or 'unknown'})")
            continue

        if job_conclusion == "cancelled":
            steps = job.get("steps") or []
            job_id = int(job["id"])
            annotations = annotations_by_job_id.get(job_id) or []
            if len(steps) == 0 and has_unacquired_annotation(annotations):
                unacquired.append(job)
            else:
                non_unacquired_cancels.append(name)
            continue

        real_failures.append(f"{name} ({job_conclusion or 'unknown'})")

    if real_failures:
        return RerunDecision(
            False,
            "real_job_failure",
            unacquired_jobs=tuple(unacquired),
            blocking_jobs=tuple(real_failures),
        )

    if non_unacquired_cancels:
        return RerunDecision(
            False,
            "non_unacquired_cancellation",
            unacquired_jobs=tuple(unacquired),
            blocking_jobs=tuple(non_unacquired_cancels),
        )

    if not unacquired:
        return RerunDecision(
            False,
            "no_unacquired_jobs",
            blocking_jobs=tuple(aggregator_failures),
        )

    return RerunDecision(
        True,
        f"unacquired_hosted_runners:{len(unacquired)}",
        unacquired_jobs=tuple(unacquired),
    )


class GitHubClient:
    def __init__(self, token: str, api_url: str = "https://api.github.com") -> None:
        self.token = token
        self.api_url = api_url.rstrip("/")

    def request_json(
        self,
        method: str,
        path: str,
        *,
        retries: int = 4,
    ) -> tuple[int, Any]:
        url = f"{self.api_url}/{path.lstrip('/')}"
        headers = {
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {self.token}",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "codex-helper-rerun-unacquired-runners",
        }
        last_exc: Exception | None = None
        for attempt in range(retries):
            req = urllib.request.Request(url, method=method, headers=headers)
            if method == "POST":
                req.data = b"{}"
                req.add_header("Content-Type", "application/json")
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    raw = resp.read().decode("utf-8").strip()
                    return resp.status, (json.loads(raw) if raw else None)
            except urllib.error.HTTPError as exc:
                body = exc.read().decode("utf-8", errors="replace")
                if exc.code >= 500 and attempt + 1 < retries:
                    time.sleep(2**attempt)
                    last_exc = exc
                    continue
                raise RuntimeError(
                    f"GitHub API {method} {path} failed ({exc.code}): {body[:300]}"
                ) from exc
            except (urllib.error.URLError, TimeoutError) as exc:
                last_exc = exc
                if attempt + 1 < retries:
                    time.sleep(2**attempt)
                    continue
                raise RuntimeError(
                    f"GitHub API {method} {path} network error: {exc}"
                ) from exc
        raise RuntimeError(f"GitHub API {method} {path} failed: {last_exc}")

    def list_attempt_jobs(
        self, repo: str, run_id: int, attempt: int
    ) -> list[dict[str, Any]]:
        jobs: list[dict[str, Any]] = []
        page = 1
        while True:
            _, data = self.request_json(
                "GET",
                f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs"
                f"?per_page=100&page={page}",
            )
            batch = list((data or {}).get("jobs") or [])
            jobs.extend(batch)
            total = int((data or {}).get("total_count") or len(jobs))
            if not batch or len(jobs) >= total or len(batch) < 100:
                break
            page += 1
        return jobs

    def list_peer_runs(self, repo: str, run: dict[str, Any]) -> list[dict[str, Any]]:
        workflow_id = run.get("workflow_id")
        if not workflow_id:
            return []
        params: dict[str, str] = {"per_page": "20"}
        if run.get("head_branch"):
            params["branch"] = str(run["head_branch"])
        if run.get("event"):
            params["event"] = str(run["event"])
        query = urllib.parse.urlencode(params)
        _, data = self.request_json(
            "GET",
            f"repos/{repo}/actions/workflows/{workflow_id}/runs?{query}",
        )
        return list((data or {}).get("workflow_runs") or [])

    def list_annotations(self, repo: str, job_id: int) -> list[dict[str, Any]]:
        _, data = self.request_json(
            "GET",
            f"repos/{repo}/check-runs/{job_id}/annotations?per_page=100",
        )
        return list(data or [])

    def rerun_failed_or_unacquired(
        self,
        repo: str,
        run_id: int,
        unacquired_jobs: tuple[dict[str, Any], ...],
    ) -> str:
        try:
            self.request_json(
                "POST",
                f"repos/{repo}/actions/runs/{run_id}/rerun-failed-jobs",
            )
            return "rerun-failed-jobs"
        except RuntimeError as exc:
            # If GitHub ever reports no failed jobs for a cancelled-only run,
            # fall back to re-running the specific unacquired job(s).
            if "(403)" not in str(exc) and "(422)" not in str(exc):
                raise
            if not unacquired_jobs:
                raise
            for job in unacquired_jobs:
                self.request_json(
                    "POST",
                    f"repos/{repo}/actions/jobs/{int(job['id'])}/rerun",
                )
            return f"rerun-jobs:{len(unacquired_jobs)}"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Re-run a workflow run only when every non-passing leaf job failed to acquire a hosted runner."
    )
    parser.add_argument("--repo", required=True, help="owner/repo")
    parser.add_argument("--run-id", type=int, required=True, help="workflow run ID")
    parser.add_argument(
        "--max-attempts",
        type=int,
        default=3,
        help="maximum total attempts including initial attempt (default: 3)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="evaluate and print decision without triggering a re-run",
    )
    args = parser.parse_args(argv)

    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or ""
    if not token:
        print("GITHUB_TOKEN is required", file=sys.stderr)
        return 2

    api_url = os.environ.get("GITHUB_API_URL") or "https://api.github.com"
    client = GitHubClient(token=token, api_url=api_url)

    _, run = client.request_json("GET", f"repos/{args.repo}/actions/runs/{args.run_id}")
    attempt = int(run.get("run_attempt") or 1)
    jobs = client.list_attempt_jobs(args.repo, args.run_id, attempt)
    peer_runs = client.list_peer_runs(args.repo, run)

    annotations_by_job_id: dict[int, list[dict[str, Any]]] = {}
    for job in jobs:
        name = str(job.get("name") or "")
        if (
            not is_aggregator_job(name)
            and str(job.get("conclusion") or "").lower() == "cancelled"
            and len(job.get("steps") or []) == 0
        ):
            job_id = int(job["id"])
            annotations_by_job_id[job_id] = client.list_annotations(args.repo, job_id)

    decision = decide_rerun(
        repo=args.repo,
        run=run,
        jobs=jobs,
        annotations_by_job_id=annotations_by_job_id,
        peer_runs=peer_runs,
        max_attempts=args.max_attempts,
    )

    print(
        json.dumps(
            {
                "run_id": args.run_id,
                "workflow": run.get("name"),
                "attempt": attempt,
                "should_rerun": decision.should_rerun,
                "reason": decision.reason,
                "unacquired_jobs": [j.get("name") for j in decision.unacquired_jobs],
                "blocking_jobs": list(decision.blocking_jobs),
            },
            sort_keys=True,
        )
    )

    if not decision.should_rerun:
        return 0

    if args.dry_run:
        print("dry-run: skipping API re-run call")
        return 0

    mode = client.rerun_failed_or_unacquired(
        args.repo, args.run_id, decision.unacquired_jobs
    )
    print(f"Triggered automatic re-run via {mode} for run {args.run_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
