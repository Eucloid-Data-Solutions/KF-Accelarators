#!/usr/bin/env python3
"""Compatibility entry point for the generic manifest-driven dbt bundle generator."""
from __future__ import annotations

from generate_dbt_bundle import generate, main  # noqa: F401


if __name__ == "__main__":
    raise SystemExit(main())
