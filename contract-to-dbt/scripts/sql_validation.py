"""Parse dbt-flavoured Databricks SQL and inventory its executable relations."""
from __future__ import annotations

import re
from typing import NamedTuple

import sqlglot
from sqlglot import expressions as exp
from sqlglot.optimizer.scope import Scope, traverse_scope


_REF = re.compile(r"\{\{\s*ref\(\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
_SOURCE = re.compile(
    r"\{\{\s*source\(\s*['\"]([^'\"]+)['\"]\s*,\s*['\"]([^'\"]+)['\"]\s*\)\s*\}\}")
_JINJA_EXPRESSION = re.compile(r"\{\{.*?\}\}", re.DOTALL)
_JINJA_STATEMENT = re.compile(r"\{%.*?%\}", re.DOTALL)
_KNOWN_MACRO = re.compile(
    r"\{\{\s*(?P<name>config|generate_scd2_and_meta_fields|kingfisher_deduplication|"
    r"kingfisher_key|scd2|var)\s*\(.*?\)\s*\}\}", re.DOTALL)
_UNSAFE_MACRO_CALL = re.compile(
    r"\b(?:adapter|env_var|load_result|modules|run_query|statement)\s*\(", re.IGNORECASE)
_UNSAFE_CONFIG = re.compile(r"\b(?:pre_hook|post_hook)\s*=", re.IGNORECASE)
_JINJA_IN_SQL_COMMENT = re.compile(
    r"--[^\n]*(?:\{\{|\{%)|/\*.*?(?:\{\{|\{%|\{#).*?\*/", re.DOTALL)


class SqlInventory(NamedTuple):
    refs: frozenset[str]
    sources: frozenset[tuple[str, str]]
    physical_relations: frozenset[str]
    output_columns: tuple[str, ...]
    output_types: tuple[tuple[str, str], ...]


def _outside_quotes(text: str, position: int) -> bool:
    quote = ""
    index = 0
    while index < position:
        char = text[index]
        if quote:
            if char == "\\":
                index += 2
                continue
            if char == quote:
                if index + 1 < position and text[index + 1] == quote:
                    index += 2
                    continue
                quote = ""
        elif char in "'\"`":
            quote = char
        index += 1
    return not quote


def _matches_outside_quotes(pattern: re.Pattern, text: str) -> list[re.Match]:
    return [match for match in pattern.finditer(text) if _outside_quotes(text, match.start())]


def _sub_outside_quotes(pattern: re.Pattern, replacement, text: str) -> str:
    output = []
    cursor = 0
    for match in _matches_outside_quotes(pattern, text):
        output.append(text[cursor:match.start()])
        output.append(replacement(match) if callable(replacement) else replacement)
        cursor = match.end()
    output.append(text[cursor:])
    return "".join(output)


def strip_comments(sql: str) -> str:
    output: list[str] = []
    index = 0
    quote = ""
    while index < len(sql):
        char = sql[index]
        if quote:
            output.append(char)
            if char == quote:
                if index + 1 < len(sql) and sql[index + 1] == quote:
                    output.append(sql[index + 1])
                    index += 1
                else:
                    quote = ""
            index += 1
            continue
        if char in "'\"`":
            quote = char
            output.append(char)
            index += 1
            continue
        if sql.startswith("--", index):
            end = sql.find("\n", index)
            if end < 0:
                break
            output.append("\n")
            index = end + 1
            continue
        if sql.startswith("/*", index) or sql.startswith("{#", index):
            close = "*/" if sql.startswith("/*", index) else "#}"
            end = sql.find(close, index + 2)
            index = len(sql) if end < 0 else end + 2
            continue
        output.append(char)
        index += 1
    return "".join(output)


def inspect_sql(sql: str, *, allow_known_macros: bool = False) -> SqlInventory:
    if _JINJA_IN_SQL_COMMENT.search(sql):
        raise ValueError("Jinja inside SQL comments is not allowed")
    sql = strip_comments(sql)
    refs = [match.group(1) for match in _matches_outside_quotes(_REF, sql)]
    sources = [(match.group(1), match.group(2))
               for match in _matches_outside_quotes(_SOURCE, sql)]
    replacements: dict[str, tuple[str, ...]] = {}

    def source_placeholder(match: re.Match) -> str:
        token = f"__dbt_source_{len(replacements)}"
        replacements[token] = ("source", match.group(1), match.group(2))
        return token

    def ref_placeholder(match: re.Match) -> str:
        token = f"__dbt_ref_{len(replacements)}"
        replacements[token] = ("ref", match.group(1))
        return token

    masked = _sub_outside_quotes(_SOURCE, source_placeholder, sql)
    masked = _sub_outside_quotes(_REF, ref_placeholder, masked)
    if allow_known_macros:
        def remove_known_macro(match: re.Match) -> str:
            if (_UNSAFE_MACRO_CALL.search(match.group(0))
                    or _UNSAFE_CONFIG.search(match.group(0))):
                raise ValueError("unsafe call inside allowed dbt macro")
            return {
                "config": " ",
                "scd2": "select 1 as __macro_placeholder",
                "kingfisher_deduplication": "select 1 as __macro_placeholder",
                "generate_scd2_and_meta_fields": "null",
                "kingfisher_key": "null",
                "var": "null",
            }[match.group("name")]
        masked = _sub_outside_quotes(_KNOWN_MACRO, remove_known_macro, masked)
    if (_matches_outside_quotes(_JINJA_EXPRESSION, masked)
            or _matches_outside_quotes(_JINJA_STATEMENT, masked)):
        raise ValueError("unsupported Jinja in executable SQL")
    masked = _JINJA_EXPRESSION.sub(" ", masked)
    masked = _JINJA_STATEMENT.sub(" ", masked).strip()

    physical: set[str] = set()
    output_columns: tuple[str, ...] = ()
    output_types: list[tuple[str, str]] = []
    if masked:
        try:
            statements = sqlglot.parse(masked, dialect="databricks", error_level=sqlglot.ErrorLevel.RAISE)
        except sqlglot.errors.ParseError as error:
            raise ValueError(f"SQL does not parse as Databricks SQL: {error}") from error
        if len(statements) != 1 or not isinstance(statements[0], exp.Query):
            raise ValueError("dbt model SQL must contain exactly one query")
        for statement in statements:
            for scope in traverse_scope(statement):
                for table in scope.tables:
                    token = table.name
                    source = scope.sources.get(table.alias_or_name)
                    if token in replacements or isinstance(source, Scope):
                        continue
                    physical.add(table.sql(dialect="databricks"))
        query = statements[-1] if statements else None
        if query is not None:
            output_columns = tuple(query.named_selects)
            for projection in query.selects:
                name = projection.alias_or_name
                inner = projection.this if isinstance(projection, exp.Alias) else projection
                if isinstance(inner, exp.Cast):
                    output_types.append((name, inner.args["to"].sql(dialect="databricks")))
                elif (isinstance(inner, exp.Anonymous)
                      and inner.name.casefold() == "from_json"
                      and len(inner.expressions) >= 2
                      and isinstance(inner.expressions[1], exp.Literal)):
                    output_types.append((name, inner.expressions[1].this))

    return SqlInventory(
        refs=frozenset(refs), sources=frozenset(sources),
        physical_relations=frozenset(physical), output_columns=output_columns,
        output_types=tuple(output_types))


def validate_relations(sql: str, *, expected_refs: set[str],
                       expected_sources: set[tuple[str, str]],
                       allow_known_macros: bool = False) -> SqlInventory:
    inventory = inspect_sql(sql, allow_known_macros=allow_known_macros)
    if inventory.refs != expected_refs:
        missing = sorted(expected_refs - inventory.refs)
        extra = sorted(inventory.refs - expected_refs)
        detail = f"undeclared ref('{extra[0]}')" if extra else f"missing ref('{missing[0]}')"
        raise ValueError(detail)
    if inventory.sources != expected_sources:
        missing = sorted(expected_sources - inventory.sources)
        extra = sorted(inventory.sources - expected_sources)
        detail = (f"undeclared source{extra[0]!r}" if extra
                  else f"missing source{missing[0]!r}")
        raise ValueError(detail)
    if inventory.physical_relations:
        relation = sorted(inventory.physical_relations)[0]
        raise ValueError(f"direct physical relation '{relation}' is not allowed")
    return inventory
