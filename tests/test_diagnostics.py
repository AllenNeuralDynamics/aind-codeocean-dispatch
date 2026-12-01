import dataclasses
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
from aind_diagnostics import Diagnostic, DiagnosticReport

from aind_codeocean_dispatch.diagnostics import diagnose_outcome, result_json, worker_failure
from aind_codeocean_dispatch.runner import DispatchFailed, Job, Outcome


def report():
    entry = Diagnostic(
        code="new.domain.check",
        message="The input cannot be read.",
        expected="A readable input.",
        observed={"error_type": "PermissionError"},
        next_step="Check access to the input.",
    )
    return DiagnosticReport(diagnostics=(entry,), facts={"progress": 4}).to_dict()


def serve(monkeypatch, files):
    client = Mock()
    client.computations.get_result_file_urls.side_effect = lambda _id, path: SimpleNamespace(download_url=path)

    def get(path, **_kwargs):
        if path not in files:
            raise requests.HTTPError("unavailable https://host/object?credential=secret")
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.iter_content.return_value = [files[path]]
        return response

    monkeypatch.setattr(requests, "get", get)
    return client


def files_for(payload):
    folder = "diagnostics/ephys/unit-u1/"
    failure = {
        "schema_version": 1,
        "error": "generic",
        "diagnostic_summary": {key: value for key, value in payload.items() if key != "diagnostics"},
        "diagnostic_report_file": folder + "report.json",
    }
    return {folder + "failure.json": json.dumps(failure).encode(), folder + "report.json": json.dumps(payload).encode()}


def test_report_is_preserved_without_domain_interpretation(monkeypatch):
    payload = report()
    client = serve(monkeypatch, files_for(payload))
    failure = worker_failure(client, "worker", "ephys", "u1")
    assert failure.report == payload
    assert payload["summary"] in failure.render()
    assert "worker" in failure.render()


@pytest.mark.parametrize("detail", ["missing", "malformed", "oversized", "wrong_namespace"])
def test_unavailable_detail_retains_producer_summary(monkeypatch, detail):
    payload = report()
    files = files_for(payload)
    path = "diagnostics/ephys/unit-u1/report.json"
    if detail == "missing":
        files.pop(path)
    elif detail == "malformed":
        files[path] = b"not json"
    elif detail == "oversized":
        files[path] = b"x" * (2 * 1024 * 1024 + 1)
    else:
        failure_path = "diagnostics/ephys/unit-u1/failure.json"
        header = json.loads(files[failure_path])
        header["diagnostic_report_file"] = "another-unit/report.json"
        files[failure_path] = json.dumps(header).encode()
    client = serve(monkeypatch, files)
    failure = worker_failure(client, "worker", "ephys", "u1")
    assert failure.report["summary"] == payload["summary"]
    assert failure.report["facts"] == {"progress": 4, "diagnostic_details_available": False}
    assert failure.report["diagnostics"] == []
    paths = [call.args[1] for call in client.computations.get_result_file_urls.call_args_list]
    assert "another-unit/report.json" not in paths


@pytest.mark.parametrize("content", [b"not json", b"[]", b"x" * 65537])
def test_bad_header_never_masks_computation_failure(monkeypatch, content):
    client = serve(monkeypatch, {"diagnostics/ephys/unit-u1/failure.json": content})
    assert worker_failure(client, "worker", "ephys", "u1") is None


def test_outcome_evidence_does_not_change_failure_classification(monkeypatch):
    client = serve(monkeypatch, files_for(report()))
    outcome = Outcome(
        job=Job("test", Mock()), status="failed", computation_ids=("worker",), failure="computation", error="original"
    )
    enriched = diagnose_outcome(client, outcome, "ephys", "u1")
    assert enriched.failure == outcome.failure
    assert enriched.status == outcome.status
    assert enriched.diagnostic_report == report()
    assert DispatchFailed([enriched]).diagnostic_report == report()
    assert diagnose_outcome(client, dataclasses.replace(outcome, status="completed"), "ephys").ok


def test_required_artifact_reader_propagates_errors_and_limits(monkeypatch):
    client = serve(monkeypatch, {"file.json": b'{"x": 2}'})
    assert result_json(client, "worker", "file.json") == {"x": 2}
    with pytest.raises(ValueError, match="limit"):
        result_json(client, "worker", "file.json", 1)
