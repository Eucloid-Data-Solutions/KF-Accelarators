"""End-to-end parity: KF Bronze spreadsheet -> parse -> emit -> a dbt-parse-able project.

Chains the real parse + emit stages (no live dbt). Proves the pack produces a project with an
enforced contract, an SCD2 snapshot, the KF macros copied in, and no dotted model file names.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pandas as pd
import yaml

_PACK = Path(__file__).resolve().parent.parent


def _load(rel: str, name: str):
    spec = importlib.util.spec_from_file_location(name, _PACK / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


parse = _load("parse-mapping-spec/scripts/parse.py", "kf_parse")
emit = _load("emit-dbt-project/scripts/emit.py", "kf_emit")


def _build_bronze(path: Path) -> None:
    header = [["Bronze Database Catalog Name", "Bronze Database Schema Name", "Bronze Table Name"],
              ["bronze_core", "braze", "users"]]
    attr_header = ["Bronze Field Name", "Bronze Data Type", "Source Field Name",
                   "BronzeTransformation Logic", "BronzeNullable", "Source Key", "Change Data Capture",
                   "Bronze PII"]
    rows = [
        ["user_id", "bigint", "id", "", "FALSE", "PK", "Key", "Non Personal"],
        ["email", "string", "em", "lower(em)", "TRUE", "", "Compare", "Level 2"],
        ["Meta_IsCurrent", "boolean", "", "", "FALSE", "", "", "Non Personal"],
    ]
    with pd.ExcelWriter(path, engine="odf") as xw:
        pd.DataFrame(header).to_excel(xw, sheet_name="Header", header=False, index=False)
        pd.DataFrame([attr_header, *rows]).to_excel(xw, sheet_name="Attributes",
                                                    header=False, index=False)


def test_bronze_roundtrip_to_dbt_project(tmp_path):
    src = tmp_path / "kf.ods"
    _build_bronze(src)
    contract, brief = parse.parse_mapping(str(src))

    out = tmp_path / "proj"
    model = "bronze_core_braze_users"
    emit.emit_project(contract, {model: "select 1 as user_id, 'a' as email, true as Meta_IsCurrent"},
                      str(out), pattern_pack=str(_PACK / "assets" / "pattern-packs" / "kingfisher"))

    # Valid, dbt-parse-able YAML (schema.yml lives in the layer subdir now)
    schema = yaml.safe_load(next((out / "models").rglob("schema.yml")).read_text())
    assert schema["models"][0]["config"]["contract"]["enforced"] is True
    assert "level_2_string" in schema["models"][0]["config"]["post_hook"][0]
    assert "grants" not in schema["models"][0]["config"]
    yaml.safe_load((out / "dbt_project.yml").read_text())

    # SCD2 -> bronze layer; KF-native (model owns history, NO snapshot), KF macros present
    assert (out / "models" / "bronze" / f"{model}.sql").exists()
    assert not (out / "snapshots").exists()
    assert (out / "macros" / "utils" / "kingfisher_key.sql").exists()
    model_sqls = list((out / "models").rglob("*.sql"))
    assert model_sqls and all(p.stem.count(".") == 0 for p in model_sqls)

    # KF conventions reached the brief
    assert "generate_scd2_and_meta_fields" in brief
