"""Self-containment check: the pack must mention no upstream repository.

A customer installs the folder standalone, so the engine's package name must appear
nowhere in shipped files (any leak means an import or a copied comment slipped through).
"""
from __future__ import annotations

from pathlib import Path

PACK = Path(__file__).resolve().parent.parent
BANNED = "brickify"
_SKIP_DIRS = {"tests", "__pycache__", ".pytest_cache"}
_TEXT_EXT = {".py", ".md", ".sql", ".yml", ".yaml", ".txt", ".sh", ".json", ".cfg"}


def _shipped_files() -> list[Path]:
    out = []
    for p in PACK.rglob("*"):
        if not p.is_file():
            continue
        if any(part in _SKIP_DIRS for part in p.relative_to(PACK).parts):
            continue
        if p.suffix.lower() in _TEXT_EXT:
            out.append(p)
    return out


def test_no_upstream_package_name_in_shipped_files():
    offenders = []
    for p in _shipped_files():
        try:
            text = p.read_text(encoding="utf-8", errors="ignore")
        except OSError:
            continue
        if BANNED in text.lower():
            offenders.append(str(p.relative_to(PACK)))
    assert not offenders, f"{BANNED!r} leaked into shipped pack files: {offenders}"


def test_skill_frontmatter_is_portable():
    """SKILL.md frontmatter must be name+description only (no allowed-tools), so the
    same folder loads in Claude Code, Genie Code and dbt Wizard."""
    offenders = []
    for skill_md in PACK.rglob("SKILL.md"):
        if "tests" in skill_md.relative_to(PACK).parts:
            continue
        text = skill_md.read_text(encoding="utf-8", errors="ignore")
        if "allowed-tools" in text:
            offenders.append(str(skill_md.relative_to(PACK)))
    assert not offenders, f"allowed-tools breaks portability: {offenders}"
