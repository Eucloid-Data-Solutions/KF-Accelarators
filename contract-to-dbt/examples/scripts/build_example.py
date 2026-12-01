"""Generate the legacy and current synthetic mapping examples."""
import argparse
import importlib.util
import json
from pathlib import Path
import sys

import openpyxl
import pandas as pd

HERE = Path(__file__).resolve().parents[1]  # examples/
ROOT = HERE.parent
CURRENT = HERE / "current-mapping-document"
DEFAULT_DRIFT_REPO = ROOT.parent / "spec-drift-detector-generic-mapping-document-e2e"

# Header sheet: preamble rows, then a label row, then the value row (label-anchored).
HEADER = [
    ["Kingfisher Bronze Mapping (SYNTHETIC EXAMPLE)", "", ""],
    ["Prepared by: demo", "", ""],
    ["", "", ""],
    ["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name"],
    ["bronze_demo", "sales", "orders_v1"],
]

# Attributes sheet: preamble, header row, then the column grid.
ATTR_HEADER = ["Bronze Field Name", "Bronze Data Type", "Source Field Name",
               "BronzeTransformation Logic", "BronzeNullable(TRUE/FALSE)",
               "Source Key", "Change Data Capture"]
ATTR_ROWS = [
    ["order_id", "bigint", "id", "", "FALSE", "PK", "Key"],
    ["customer_id", "bigint", "cust.id", "", "FALSE", "FK", "Compare"],
    ["order_ts", "timestamp", "ts", "timestamp_millis(EventDateTime)", "FALSE", "", "Key"],
    ["amount", "double", "amt", "", "TRUE", "", "Compare"],
    ["status", "string", "status", "empty string -> NULL", "TRUE", "", "Compare"],
    ["Meta_ValidFromDateTime", "timestamp", "", "", "FALSE", "", ""],
    ["Meta_ValidToDateTime", "timestamp", "", "", "TRUE", "", ""],
    ["Meta_IsCurrent", "boolean", "", "", "FALSE", "", ""],
]
ATTRS = [["Attribute mapping (SYNTHETIC)", "", "", "", "", "", ""],
         ["", "", "", "", "", "", ""],
         ATTR_HEADER, *ATTR_ROWS]


def _write(path: Path, engine: str) -> None:
    with pd.ExcelWriter(path, engine=engine) as xw:
        pd.DataFrame(HEADER).to_excel(xw, sheet_name="Header", header=False, index=False)
        pd.DataFrame(ATTRS).to_excel(xw, sheet_name="Attributes", header=False, index=False)


def build_presented_workbook(path: Path, relation_suffix: str = "") -> Path:
    suffix = f"_{relation_suffix}" if relation_suffix else ""
    workbook = openpyxl.Workbook()
    base = workbook.active
    base.title = "Base Object to Table Mapping"
    base.append(["Base Object File/Table Name", "Join Type", "Join Condition"])
    base.append(["raw.Campaign", None, None])
    base.append(["Derived/Presented views delivered by this design"])
    base.append(["Table Name", "Join Type", "Join Condition"])
    presented = workbook.create_sheet("Presented")
    rows = [
        {},
        {},
        {2: "Presented Field Name", 3: "Presented Data Type", 4: "Presented Key (PK or FK)",
         5: "Presented Layer table name of FK", 6: "Presented Nullable",
         7: "Transformation Logic", 8: "Presented Database Schema Name",
         9: "Presented Table Name", 10: "View Layer Database Schema",
         11: "View Layer Field Name", 12: "View Layer Data Type",
         13: "View Layer Nullable", 14: "View Layer Table Name"},
        {2: "CampaignKey", 3: "Bigint", 4: "PK", 5: "", 6: "False",
         7: "legacy_campaign_key()",
         8: "nucleus", 9: f"Dim_Campaign{suffix}", 10: "marketing_and_behaviour",
         11: "CampaignKey", 12: "Bigint", 13: "False", 14: f"dim_campaign{suffix}"},
        {2: "CampaignName", 3: "String", 4: "", 5: "", 6: "True",
         7: "legacy_campaign_name()",
         8: "nucleus", 9: f"Dim_Campaign{suffix}", 10: "marketing_and_behaviour",
         11: "CampaignName", 12: "String", 13: "True", 14: f"dim_campaign{suffix}"},
    ]
    for row in rows:
        presented.append([row.get(index) for index in range(15)])
    workbook.save(path)
    return path


def _drift_module(drift_repo: Path):
    module_path = drift_repo / "drift_detector.py"
    spec = importlib.util.spec_from_file_location("current_example_drift", module_path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    sys.path.insert(0, str(drift_repo))
    try:
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(drift_repo))
    return module


def _relative_paths(value):
    if isinstance(value, dict):
        return {key: _relative_paths(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_relative_paths(item) for item in value]
    if isinstance(value, str):
        path = Path(value)
        if path.is_absolute():
            try:
                return path.relative_to(CURRENT).as_posix()
            except ValueError:
                pass
    return value


def _write_relative_manifest(path: Path, payload: dict) -> None:
    path.write_text(json.dumps(_relative_paths(payload), indent=2) + "\n")


def build_current_example(drift_repo: Path = DEFAULT_DRIFT_REPO) -> None:
    drift = _drift_module(drift_repo)
    CURRENT.mkdir(exist_ok=True)
    source = build_presented_workbook(CURRENT / "input.xlsx")
    relation = "nucleus.Dim_Campaign"
    review = drift.ReviewItem(
        "example-review", "HUMAN_REVIEW_REQUIRED", "medium", "deterministic", "all",
        "Presented", "", "", "", "review the synthetic example", None, str(source), relation)
    proposed = drift.run_mapping_document(
        str(source), str(drift_repo / "resources/current_campaign_template.xlsx"),
        out_dir=str(CURRENT), review_items=[review])
    decisions = {
        "review_fingerprint": proposed["review_fingerprint"],
        "source_manifest_sha256": drift._sha256(proposed["manifest"]),
        "decisions": {review.id: {"verdict": "defer"}},
    }
    reviewed = drift.apply_document_decisions(proposed["manifest"], decisions)
    proposed_path = Path(proposed["manifest"])
    reviewed_path = Path(reviewed["manifest"])
    _write_relative_manifest(proposed_path, json.loads(proposed_path.read_text()))
    reviewed_payload = json.loads(reviewed_path.read_text())
    reviewed_payload["source_manifest_sha256"] = drift._sha256(str(proposed_path))
    _write_relative_manifest(reviewed_path, reviewed_payload)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--drift-repo", type=Path, default=DEFAULT_DRIFT_REPO)
    args = parser.parse_args()
    _write(HERE / "sample-mapping.xlsx", "openpyxl")
    _write(HERE / "sample-mapping.ods", "odf")
    build_current_example(args.drift_repo.resolve())
    print("wrote legacy examples and", CURRENT)
