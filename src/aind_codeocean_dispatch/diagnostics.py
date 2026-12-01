"""Bounded retrieval of worker-produced failure artifacts.

Install the ``diagnostics`` extra to use this module. Callers supply the stage
and unit rather than teaching the dispatcher their capsule parameter names.
Fetching diagnostics never changes whether a computation succeeded.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from typing import Any

import requests
from codeocean.error import Error as CodeOceanError

from .runner import Outcome

REPORT_LIMIT = 2 * 1024 * 1024
FAILURE_LIMIT = 64 * 1024
_UNAVAILABLE = (CodeOceanError, requests.RequestException, OSError, ValueError, KeyError, TypeError, RecursionError)


@dataclass(frozen=True)
class WorkerFailure:
    """An explanation and optional evidence from one failed computation."""

    computation_id: str
    filename: str
    error: str
    report: dict[str, Any] | None = None

    def render(self) -> str:
        """Include the worker and exact results artifact for follow-up."""
        return f"{self.error}; worker {self.computation_id}; details: {self.filename} in worker results"


def result_json(client: Any, computation_id: str, filename: str, limit: int = REPORT_LIMIT) -> dict[str, Any]:
    """Read a JSON object with bounded download size and request timeout.

    This lower-level function propagates errors for callers that require the
    artifact. Signed download URLs are used for the request and never logged.
    """
    if limit <= 0:
        raise ValueError("An artifact byte limit must be positive")
    urls = client.computations.get_result_file_urls(computation_id, filename)
    with requests.get(urls.download_url, stream=True, timeout=30) as response:
        response.raise_for_status()
        content = bytearray()
        for chunk in response.iter_content(chunk_size=4096):
            content.extend(chunk)
            if len(content) > limit:
                raise ValueError("Worker artifact exceeds limit")
    value = json.loads(content)
    if not isinstance(value, dict):
        raise TypeError("Worker artifact is not an object")
    return value


def worker_diagnostic_report(
    client: Any, computation_id: str, stage: str, unit: str | None, failure: dict[str, Any]
) -> dict[str, Any] | None:
    """Prefer full evidence, retaining a valid summary when detail is unavailable."""
    from aind_code_ocean_pipeline_utils.failure_reporting import diagnostic_path
    from aind_diagnostics import validate_report

    packet = failure.get("diagnostic_summary")
    if not isinstance(packet, dict):
        return None
    try:
        fallback = validate_report({**packet, "diagnostics": []})
    except _UNAVAILABLE:
        return None
    path = (diagnostic_path(stage, unit) / "report.json").as_posix()
    if failure.get("diagnostic_report_file") == path:
        try:
            return validate_report(result_json(client, computation_id, path))
        except _UNAVAILABLE:
            pass
    fallback["facts"]["diagnostic_details_available"] = False
    return fallback


def worker_failure(client: Any, computation_id: str, stage: str, unit: str | None = None) -> WorkerFailure | None:
    """Read new or legacy failure artifacts, returning None when unavailable.

    Only the expected stage/unit report path is fetched. A producer cannot
    redirect the orchestrator to an unrelated result file. Callers retain their
    existing fallback for older workers with no structured artifacts.
    """
    from aind_code_ocean_pipeline_utils.failure_reporting import diagnostic_path, safe_text

    try:
        filename = (diagnostic_path(stage, unit) / "failure.json").as_posix()
        failure = result_json(client, computation_id, filename, FAILURE_LIMIT)
        if type(failure.get("schema_version")) is not int or failure["schema_version"] != 1:
            raise ValueError("Unknown failure report version")
        if not isinstance(failure.get("error"), str):
            raise TypeError("Invalid failure explanation")
        report = worker_diagnostic_report(client, computation_id, stage, unit, failure)
        error = report["summary"] if report is not None else safe_text(failure["error"])
        causes = failure.get("causes") or []
        if report is None and len(causes) > 1:
            cause = causes[-1]
            error += safe_text(f"; caused by {cause['type']}: {cause['message']}")
        return WorkerFailure(computation_id, filename, error, report)
    except _UNAVAILABLE:
        return None


def diagnose_outcome(client: Any, outcome: Outcome, stage: str, unit: str | None = None) -> Outcome:
    """Attach worker evidence without changing status, retry class, or capture state."""
    if outcome.status != "failed" or not outcome.computation_ids:
        return outcome
    failure = worker_failure(client, outcome.computation_ids[-1], stage, unit)
    if failure is None:
        return outcome
    return replace(outcome, error=failure.render(), diagnostic_report=failure.report)
