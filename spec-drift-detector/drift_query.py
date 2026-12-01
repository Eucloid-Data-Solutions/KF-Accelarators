#!/usr/bin/env python3
"""Bounded query helper for the spec-drift-detector skill.

The coding agent (Genie Code) pulls small, targeted slices through this instead of paging large
tool output: a compact index of pending judgments, the full context for named items, or a scoped
grep of the transform source. Every command caps its output so nothing is large enough to trigger
harness truncation - that is the whole point, small responses the agent drives, not big ones it fights.
"""
import argparse
import glob
import json
import os
import re


def _load(pending) -> list:
    try:
        with open(pending) as fh:
            return json.load(fh)
    except (FileNotFoundError, ValueError):
        return []


def cmd_index(a) -> None:
    items = _load(a.pending)
    print(f"{len(items)} pending judgment(s)  [R = resolve-from-source, X = has captured expression]")
    for it in items:
        kind = "R" if "no expression captured" in it.get("code", "") else "X"
        spec = " ".join(it.get("spec", "").split())[:80]
        # Full key, not truncated: this is the exact string you must use to key .drift_cache.json.
        print(f"{it.get('key','')}  {kind}  {spec}")


def cmd_item(a) -> None:
    items = _load(a.pending)
    for want in a.keys:
        hit = next((it for it in items if it.get("key", "").startswith(want)), None)
        if not hit:
            print(f"# no pending item matching {want!r}")
            continue
        # Clear block delimiters so multi-line spec/code stay parseable when several items are dumped.
        print(f"===== ITEM {hit['key']} =====")
        print("--- SPEC ---")
        print(hit.get("spec", ""))
        print("--- CODE ---")
        print(hit.get("code", ""))
        print("===== END ITEM =====\n")


def cmd_grep(a) -> None:
    pat = re.compile(a.pattern, re.I)
    n = 0
    for repo in a.repo:
        for f in sorted(glob.glob(os.path.join(repo, "**", "*.py"), recursive=True)):
            try:
                lines = open(f).read().splitlines()
            except OSError:
                continue
            base = os.path.relpath(f, repo)
            for i, ln in enumerate(lines):
                if pat.search(ln):
                    print(f"{base}:{i + 1}: {ln.strip()[:200]}")
                    n += 1
                    if n >= a.limit:
                        print(f"# stopped at limit {a.limit}; narrow the pattern or raise --limit for more")
                        return
    if n == 0:
        print(f"# no match for {a.pattern!r} in {', '.join(a.repo)}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Bounded queries over a drift run (avoids truncation).")
    ap.add_argument("--pending", default="pending.json", help="pending worklist (default: %(default)s)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("index", help="one compact line per pending judgment")
    pi = sub.add_parser("item", help="full spec+code context for the named key(s) (key prefix ok)")
    pi.add_argument("keys", nargs="+")
    pg = sub.add_parser("grep", help="scoped, capped grep of the transform .py source")
    pg.add_argument("pattern")
    pg.add_argument("--repo", action="append", required=True,
                    help="repo root to search (**/*.py); repeatable to span several repos")
    pg.add_argument("--limit", type=int, default=40, help="max matching lines (default: %(default)s)")
    a = ap.parse_args(argv)
    {"index": cmd_index, "item": cmd_item, "grep": cmd_grep}[a.cmd](a)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
