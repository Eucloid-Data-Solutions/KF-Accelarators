"""Prose-convention conformance as a two-pass agent-verdict handshake.

The engine judged prose conventions with an injected FM-API judge. Inside a coding agent the agent
IS that judge: pass 1 collects each model's judging prompt as a pending work-item (keyed by a stable
hash), the agent judges them all in one batch and writes verdicts into a cache file, pass 2 reads
pure cache hits. Only a cached 'fail' is a finding; 'pass', 'unsure', pending, and cache misses are
never findings, so a missing judgment can never launder into a pass. Malformed cache -> empty ->
everything pending again (self-heals, never corrupts). Zero repo/network dependencies.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

# Stable across the two passes so the agent's written keys match on the merge pass. Not a real model
# id - the agent itself is the judge; this only namespaces the cache key.
MODEL_ID = "agent:genie-code"


def build_prompt(model_name: str, code: str, conventions: str) -> str:
    """The judging prompt. The rubric lives in SKILL.md (stated once); this is the per-model input.
    The cache key hashes the FULL prompt, so the displayed work-item can stay compact."""
    return (f"Model: {model_name}\nConventions:\n{conventions}\n\n"
            f"Code:\n{code}\n\nDoes the code obey the conventions? verdict pass|fail|unsure + reason.")


def _key(model_name: str, code: str, conventions: str) -> str:
    prompt = build_prompt(model_name, code, conventions)
    return hashlib.sha1((MODEL_ID + prompt).encode("utf-8")).hexdigest()


def load_cache(cache_path: str) -> dict:
    p = Path(cache_path)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text())
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        # Malformed agent JSON: treat as empty so everything re-collects as pending. Never launder.
        return {}


def collect(models: dict[str, str], conventions: str, cache_path: str, pending_path: str) -> None:
    """Write a compact pending work-item for every model whose verdict is not already cached."""
    cache = load_cache(cache_path)
    pending = []
    for name, code in models.items():
        k = _key(name, code, conventions)
        if k not in cache:
            pending.append({"key": k, "model": name, "code": code})
    Path(pending_path).write_text(json.dumps(pending, indent=2))


def merge(models: dict[str, str], conventions: str, cache_path: str) -> list[dict]:
    """Findings = cached 'fail' verdicts only. Everything else (pass/unsure/pending/miss) is silent."""
    cache = load_cache(cache_path)
    findings = []
    for name, code in models.items():
        entry = cache.get(_key(name, code, conventions))
        if isinstance(entry, dict) and entry.get("verdict") == "fail":
            findings.append({"model": name, "reason": entry.get("reason", "")})
    return findings
