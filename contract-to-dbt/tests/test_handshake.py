"""Two-pass verdict handshake for prose-convention conformance.

Pass 1 (collect): a cache miss is recorded to pending.json for the agent to judge; it never emits a
finding (pending is not a laundered pass). The agent writes {key: {verdict, reason}} into the cache.
Pass 2 (merge): only a cached 'fail' becomes a finding; 'pass'/'unsure'/missing never do. Malformed
cache self-heals to empty (everything pending again), never corrupts, never launders.
"""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path

_C = Path(__file__).resolve().parent.parent / "verify-against-contract" / "scripts" / "conformance_prose.py"
_spec = importlib.util.spec_from_file_location("kf_conf", _C)
conf = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(conf)

_CONV = "Use kingfisher_key for surrogate keys. Never hand-roll xxhash64."
_MODELS = {"users": "select {{ kingfisher_key(['id']) }} as sk"}


def _key(tmp_path):
    conf.collect(_MODELS, _CONV, str(tmp_path / "cache.json"), str(tmp_path / "pending.json"))
    items = json.loads((tmp_path / "pending.json").read_text())
    return items[0]["key"], items


def test_collect_records_pending_and_emits_no_finding(tmp_path):
    key, items = _key(tmp_path)
    assert len(items) == 1 and len(key) == 40  # sha1 hex
    assert conf.merge(_MODELS, _CONV, str(tmp_path / "cache.json")) == []


def test_seeded_fail_becomes_a_finding(tmp_path):
    key, _ = _key(tmp_path)
    (tmp_path / "cache.json").write_text(json.dumps(
        {key: {"verdict": "fail", "reason": "hand-rolled hash instead of kingfisher_key"}}))
    findings = conf.merge(_MODELS, _CONV, str(tmp_path / "cache.json"))
    assert len(findings) == 1
    assert findings[0]["model"] == "users"
    assert "kingfisher_key" in findings[0]["reason"]


def test_seeded_pass_emits_no_finding(tmp_path):
    key, _ = _key(tmp_path)
    (tmp_path / "cache.json").write_text(json.dumps({key: {"verdict": "pass", "reason": "ok"}}))
    assert conf.merge(_MODELS, _CONV, str(tmp_path / "cache.json")) == []


def test_non_dict_cache_entry_does_not_crash(tmp_path):
    """If the agent writes a bare value under a valid key, merge must not raise - self-heal, no launder."""
    key, _ = _key(tmp_path)
    (tmp_path / "cache.json").write_text(json.dumps({key: "fail"}))  # not a dict
    assert conf.merge(_MODELS, _CONV, str(tmp_path / "cache.json")) == []


def test_malformed_cache_self_heals_no_launder(tmp_path):
    (tmp_path / "cache.json").write_text("{ this is not json")
    # collect must not crash and must re-record everything as pending
    conf.collect(_MODELS, _CONV, str(tmp_path / "cache.json"), str(tmp_path / "pending.json"))
    items = json.loads((tmp_path / "pending.json").read_text())
    assert len(items) == 1
    # merge over a malformed cache never invents a pass or a fail
    assert conf.merge(_MODELS, _CONV, str(tmp_path / "cache.json")) == []
