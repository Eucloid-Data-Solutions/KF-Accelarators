#!/usr/bin/env python3
"""Write a validation config JSON for validate_notebook.

Single pair from the command line, keys taken from contract.yaml (primaryKey) unless given:

  make_config.py --out <config.json> --output-dir <folder for runs> --mode local \
      --source <catalog.schema.table> --target <catalog.schema.table> [--contract contract.yaml] \
      [--key-cols a,b] [--partition-col col] [--scope-filter "<sql>"]

Cross-cloud (Azure source via secret scope):

  make_config.py ... --mode azure --secret-scope azure-validation --source db.table --target cat.schema.table

Add more pairs by running again with --append (same --out).
"""
from __future__ import annotations

import argparse
import json
import os
import sys

try:
    import yaml
except ImportError:  # pragma: no cover
    yaml = None


def contract_keys(path):
    if not path or not os.path.exists(path) or yaml is None:
        return []
    doc = yaml.safe_load(open(path)) or {}
    keys = []
    for obj in doc.get("schema") or []:
        for p in obj.get("properties") or []:
            if p.get("primaryKey"):
                keys.append(p["name"])
    return keys


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True)
    ap.add_argument("--output-dir", required=True)
    ap.add_argument("--mode", choices=["local", "azure"], default="local")
    ap.add_argument("--source", required=True)
    ap.add_argument("--target", required=True)
    ap.add_argument("--contract")
    ap.add_argument("--key-cols")
    ap.add_argument("--partition-col")
    ap.add_argument("--scope-filter")
    ap.add_argument("--secret-scope")
    ap.add_argument("--side-names", help="e.g. 'Production,dbt model'")
    ap.add_argument("--pipeline", help="shown in the report, e.g. 'Campaign (Braze) Cleansed to Presented'")
    ap.add_argument("--layer", help="shown in the report, e.g. 'Presented'")
    ap.add_argument("--load-type", help="shown in the report, e.g. 'SCD1 merge'")
    ap.add_argument("--source-identity", help="online mode: identity used to read the source")
    ap.add_argument("--target-identity", help="online mode: identity used to read the target")
    ap.add_argument("--exclude-cols", help="columns still checked but not blocking sign-off (default: 'Meta_*'); "
                                            "'none' switches exclusions off, e.g. 'Meta_*' "
                                            "or 'Meta_ProcessingSlotId,Meta_SourceSlotId' (run-level)")
    ap.add_argument("--append", action="store_true")
    a = ap.parse_args(argv)

    if a.mode == "azure" and not a.secret_scope:
        ap.error("--mode azure needs --secret-scope")
    cfg = json.load(open(a.out)) if a.append and os.path.exists(a.out) else {}
    cfg.update({"mode": a.mode, "output_dir": a.output_dir,
                "allowed_type_changes": cfg.get("allowed_type_changes", [["int", "bigint"]])})
    if a.secret_scope:
        cfg["secret_scope"] = a.secret_scope
    if a.side_names:
        cfg["side_names"] = [s.strip() for s in a.side_names.split(",")][:2]
    if a.exclude_cols:
        cfg["exclude_columns"] = ([] if a.exclude_cols.strip().lower() == "none"
                                  else [c.strip() for c in a.exclude_cols.split(",") if c.strip()])
    for k in ("source_identity", "target_identity", "pipeline", "layer", "load_type"):
        if getattr(a, k):
            cfg[k] = getattr(a, k)        # run-level default; per-table values below override it
    keys = [k.strip() for k in a.key_cols.split(",")] if a.key_cols else contract_keys(a.contract)
    entry = {"source_table": a.source, "target_table": a.target, "key_cols": keys,
             "partition_col": a.partition_col, "distinct_cols": None, "scope_filter": a.scope_filter,
             "pipeline": a.pipeline, "layer": a.layer, "load_type": a.load_type}
    cfg.setdefault("tables", [])
    cfg["tables"] = [t for t in cfg["tables"] if (t.get("source_table"), t.get("target_table")) != (a.source, a.target)]
    cfg["tables"].append(entry)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    json.dump(cfg, open(a.out, "w"), indent=2)
    print(f"wrote {a.out}: mode={a.mode}, {len(cfg['tables'])} pair(s), keys={keys or 'none'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
