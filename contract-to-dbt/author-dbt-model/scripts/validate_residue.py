#!/usr/bin/env python3
"""Validate and merge an agent residue manifest against its authoring packet."""
from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path


def _planner():
    path = Path(__file__).with_name("plan.py")
    spec = importlib.util.spec_from_file_location("residue_validator_planner", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("authoring_dir")
    parser.add_argument("residue_manifest")
    args = parser.parse_args(argv)
    try:
        merged = _planner().merge_residue(args.authoring_dir, args.residue_manifest)
    except (OSError, TypeError, ValueError, KeyError) as error:
        print(f"residue validation failed: {error}")
        return 1
    print(merged)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
