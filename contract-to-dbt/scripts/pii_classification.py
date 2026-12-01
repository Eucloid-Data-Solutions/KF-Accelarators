"""Kingfisher PII classification and governed-tag normalization."""
from __future__ import annotations


_GOVERN_TAGS = {
    "email": "level_2_email",
    "mail": "level_2_email",
    "phone_number": "level_2_fax_phone",
    "fax": "level_2_fax_phone",
    "phone": "level_2_fax_phone",
    "telephone": "level_2_fax_phone",
    "mobile": "level_2_fax_phone",
}

_TYPES = {
    "VARCHAR": "string", "CHAR": "string", "TEXT": "string", "STRING": "string",
    "INTEGER": "bigint", "INT": "bigint", "BIGINT": "bigint",
    "DECIMAL": "decimal", "DATE": "date", "DATETIME": "timestamp",
    "TIMESTAMP": "timestamp", "BOOLEAN": "boolean", "BOOL": "boolean",
    "MAP": "map", "ARRAY": "array", "STRUCT": "struct", "BINARY": "binary",
}


def normalize_dtype(data_type: str) -> str:
    value = str(data_type).upper().strip()
    if value.startswith("DECIMAL"):
        return "decimal"
    if value not in _TYPES:
        raise ValueError(f"Unknown PII data type: {data_type!r}")
    return _TYPES[value]


def normalize_govern_tag(tag: str) -> str:
    return _GOVERN_TAGS.get(tag, tag)


def classify_pii(pii_value: object, data_type: str, uc_tags: object = "") -> dict:
    raw = str(pii_value or "").strip()
    normal = raw.casefold()
    source_tags = [tag.strip() for tag in str(uc_tags or "").split(",") if tag.strip()]
    result = {"state": "non_personal", "spec_value": raw,
              "source_uc_tags": source_tags, "governed_tags": {}}
    if normal in {"", "nan", "non personal", "false", "no"}:
        return result
    if normal in {"limited", "indirect"}:
        result["state"] = "indirect"
        return result
    if normal in {"true", "tbd_needs_review"}:
        result["state"] = "needs_review"
        return result
    if normal not in {"level 1", "level 2", "level 3", "level 4"}:
        result["state"] = "needs_review"
        return result

    pii_level = normal.replace(" ", "_")
    pii_dtype = f"{pii_level}_{normalize_dtype(data_type)}"
    for tag in source_tags:
        normalized = normalize_govern_tag(tag)
        if normalized != tag:
            pii_dtype = normalized
    result["state"] = "classified"
    result["governed_tags"] = {"pii_level": pii_level, "pii_dtype": pii_dtype}
    return result
