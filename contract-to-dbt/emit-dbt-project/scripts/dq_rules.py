"""Parse a mapping's DQ-rule text into dbt tests, deterministically and valid-by-construction.

The `DQ Validation Rule(s)` column is semi-structured free text: lines prefixed `A:`/`F:`, one rule
each. We map the regular majority (not_null, unique, `>= <col>`, `Maps to <estate table>.<field>`)
to well-formed tests, and route everything else (regex, ranges, external FKs, unknown phrasing) to an
`unmapped` list the emitter surfaces as `meta.dq_unmapped` for the agent to finish. We never emit a
malformed test; an unmapped rule is visible, not a broken build.
"""
from __future__ import annotations

import re

_PREFIX = re.compile(r"^\s*[AF]\s*:\s*", re.IGNORECASE)
_IDENTIFIER = r'(?:`[^`]+`|"[^"]+"|\[[^\]]+\]|[A-Za-z_][A-Za-z0-9_]*)'
_CMP = re.compile(rf"^(>=|<=|>|<)\s*({_IDENTIFIER})$")
_FULL_CMP = re.compile(rf"^({_IDENTIFIER})\s*(>=|<=|>|<)\s*({_IDENTIFIER})$")
_MAPS = re.compile(r"^maps\s+to\s+([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)\s*$", re.IGNORECASE)


def _relationship_model(table: str, estate: set[str] | dict[str, set[str]]) -> str | None:
    """Return one emitted model for a DQ table reference, or None when it is absent or ambiguous."""
    names = estate.keys() if isinstance(estate, dict) else estate
    target = table.casefold()
    exact = [name for name in names if name.casefold() == target]
    if len(exact) == 1:
        return exact[0]
    if exact:
        return None
    aliases = [name for name in names if name.rsplit("_", 1)[-1].casefold() == target]
    return aliases[0] if len(aliases) == 1 else None


def _identifier_name(identifier: str) -> str:
    if identifier.startswith(("`", '"', "[")):
        return identifier[1:-1]
    return identifier


def _expression_tail(expression: str, column: str) -> tuple[str, str] | None:
    """Return the dbt-utils operator tail and referenced column for a column-scoped comparison."""
    if match := _CMP.match(expression):
        operator, other = match.groups()
        return f"{operator} {other}", _identifier_name(other)
    if match := _FULL_CMP.match(expression):
        left, operator, other = match.groups()
        if _identifier_name(left) == column:
            return f"{operator} {other}", _identifier_name(other)
    return None


def parse_dq(value: str, column: str, estate: set[str] | dict[str, set[str]],
             columns: set[str] | None = None, *, allow_null: bool = True) -> tuple[list, list[str]]:
    tests: list = []
    unmapped: list[str] = []
    seen: set[str] = set()  # dedup simple string tests

    for raw in (value or "").splitlines():
        line = _PREFIX.sub("", raw).strip()
        if not line:
            continue
        low = line.lower()

        if low in ("not null", "not_null"):
            if allow_null and "not_null" not in seen:
                tests.append("not_null")
                seen.add("not_null")
            elif not allow_null:
                unmapped.append(line)
        elif low in ("unique",):
            if allow_null and "unique" not in seen:
                tests.append("unique")
                seen.add("unique")
            elif not allow_null:
                unmapped.append(line)
        elif comparison := _expression_tail(line, column):
            expression, other = comparison
            if columns is None or other in columns:
                tests.append({"dbt_utils.expression_is_true": {"arguments": {
                    "expression": expression}}})
            else:
                unmapped.append(line)
        elif _MAPS.match(line):
            tbl, field = _MAPS.match(line).groups()
            model = _relationship_model(tbl, estate) if isinstance(estate, dict) else None
            fields = estate.get(model, set()) if model else set()
            if model and field in fields:
                tests.append({"relationships": {"arguments": {
                    "to": f"ref('{model}')", "field": field}}})
            else:
                unmapped.append(line)
        else:
            unmapped.append(line)
    return tests, unmapped
