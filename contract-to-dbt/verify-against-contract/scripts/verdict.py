"""Pure verdict logic for dbt builds. No dbt or network import, so it is unit-testable.

No dbt or unknown execution failure means unverified. A clean build is equivalent. Known platform
failures are environment_blocked. Explicit failed or warning tests are divergent.
"""
from __future__ import annotations

import json
from pathlib import Path

# Substrings that mean "the environment is missing/blocked", not "the conversion is wrong".
_ENV_SIGNALS = (
    "table or view not found", "table_or_view_not_found", "does not exist", "no such table",
    "cannot be found", "path does not exist", "permission denied", "permission_denied",
    "not authorized", "insufficient privileges", "unauthorized", "cannot resolve",
    "schema_not_found",
)

# Substrings that identify connection failures in command or result output.
_CONN_SIGNALS = (
    "could not connect", "failed to connect", "ttransport", "connection refused",
    "connection timed out", "no endpoint",
)

_COMMAND_ENV_SIGNALS = _ENV_SIGNALS + _CONN_SIGNALS + (
    "authentication failed", "invalid token", "expired token", "invalid credentials",
    "warehouse not found", "warehouse is stopped", "invalid warehouse",
    "catalog not found", "unknown catalog",
)
_UNRESOLVED_REVIEW_STATUSES = ("proposal", "human_review_required", "deferred")


def validate_result_coverage(manifest_path: str,
                             run_results_path: str) -> tuple[int, int, list[str]]:
    manifest = json.loads(Path(manifest_path).read_text())
    results = json.loads(Path(run_results_path).read_text())
    project_name = manifest.get("metadata", {}).get("project_name")
    expected = {unique_id for unique_id, node in manifest.get("nodes", {}).items()
                if node.get("package_name") == project_name
                and node.get("resource_type") in {"model", "test"}
                and node.get("config", {}).get("enabled", True)
                and not (node.get("resource_type") == "model"
                         and node.get("config", {}).get("materialized") == "ephemeral")}
    actual = {item["unique_id"] for item in results.get("results", [])}
    model_count = sum(unique_id.startswith("model.") for unique_id in expected)
    test_count = sum(unique_id.startswith("test.") for unique_id in expected)
    return model_count, test_count, sorted(expected - actual)


def classify_exec_error(text: str) -> str:
    low = (text or "").lower()
    return "environment" if any(sig in low for sig in _COMMAND_ENV_SIGNALS) else "other"


def dbt_verdict(*, dbt_available: bool, build_ok: bool, errors: list[str]) -> str:
    if not dbt_available:
        return "unverified"
    if build_ok:
        return "equivalent"
    joined = " ".join(errors or []).lower()
    if any(sig in joined for sig in _COMMAND_ENV_SIGNALS):
        return "environment_blocked"
    return "unverified"


def review_counts(review_summary: dict | None) -> dict[str, int]:
    """Return non-negative unresolved review counts from emitted contract evidence."""
    summary = review_summary or {}
    return {status: value for status in _UNRESOLVED_REVIEW_STATUSES
            if isinstance((value := summary.get(status, 0)), int) and value > 0}


def _review_errors(review_summary: dict | None) -> list[str]:
    labels = {"proposal": "proposal", "human_review_required": "human-review-required",
              "deferred": "deferred"}
    counts = review_counts(review_summary)
    if not counts:
        return []
    return ["; ".join(f"{count} {labels[status]} review item{'s' if count != 1 else ''} remain unresolved"
                      for status, count in counts.items())]


def verdict_from_run_results(run_results_path: str, *, dbt_available: bool = True,
                             review_summary: dict | None = None) -> tuple[str, list[str]]:
    """Reduce current dbt results to a verdict; missing or unreadable evidence is unverified."""
    if not dbt_available:
        return "unverified", []
    p = Path(run_results_path)
    if not p.exists():
        return dbt_verdict(dbt_available=dbt_available, build_ok=False,
                           errors=["no run_results.json produced"]), ["no run_results.json"]
    try:
        data = json.loads(p.read_text())
    except (OSError, ValueError) as err:
        return "unverified", [f"unreadable run_results.json: {err}"]
    current_results = [r for r in data.get("results", [])
                       if str(r.get("unique_id", "")).split(".", 1)[0] in {"model", "test"}]
    if not current_results:
        error = "run_results.json has no current model or test result"
        return "unverified", [error]
    failures = [r for r in current_results if r.get("status") == "fail"]
    if failures:
        errors = [r.get("message") or f"{r.get('unique_id')}: fail" for r in failures]
        return "divergent", errors
    execution_errors = [r for r in current_results if r.get("status") == "error"]
    if execution_errors:
        errors = [r.get("message") or f"{r.get('unique_id')}: error" for r in execution_errors]
        return dbt_verdict(dbt_available=dbt_available, build_ok=False, errors=errors), errors
    warnings = [r for r in current_results if r.get("status") == "warn"]
    if warnings:
        errors = [r.get("message") or f"{r.get('unique_id')}: warn" for r in warnings]
        return "divergent", errors
    if any(r.get("status") not in {"success", "pass"} for r in current_results):
        error = "run_results.json contains skipped or unknown model/test results"
        return "unverified", [error]
    errors = _review_errors(review_summary)
    if errors:
        return "review_required", errors
    return dbt_verdict(dbt_available=dbt_available, build_ok=True, errors=[]), []


def build_command_verdict(run_results_path: str, *, returncode: int,
                          stdout: str = "", stderr: str = "") -> tuple[str, list[str]]:
    """Classify a completed dbt build using only evidence from that command."""
    path = Path(run_results_path)
    if path.exists():
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            data = {}
        actionable = any(
            str(result.get("unique_id", "")).split(".", 1)[0] in {"model", "test"}
            and result.get("status") in {"fail", "error", "warn"}
            for result in data.get("results", []))
        if actionable:
            return verdict_from_run_results(str(path), dbt_available=True)
    output = "\n".join(part.strip() for part in (stdout, stderr) if part.strip())
    error = f"dbt build failed with return code {returncode}: {output or 'no output'}"
    status = ("environment_blocked"
              if any(signal in error.lower() for signal in _COMMAND_ENV_SIGNALS)
              else "unverified")
    return status, [error]
