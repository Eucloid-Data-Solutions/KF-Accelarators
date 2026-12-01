"""Deterministic names used for declared external dbt source tables."""
from __future__ import annotations

import re


def source_name_for_relation(relation: str) -> str:
    return re.sub(r"[^A-Za-z0-9_]+", "_", relation).strip("_") or "source"
