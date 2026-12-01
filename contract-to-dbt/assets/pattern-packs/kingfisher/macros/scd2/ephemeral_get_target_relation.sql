{%- macro ephemeral_get_target_relation(target_table=none, target_database=none, target_schema=none) -%}
  {#-
    Resolves the load target of an eph_ model so the ephemeral can read its own
    watermark back, e.g.:

        {% set target_table = ephemeral_get_target_relation() %}
        ...
        {% if target_table is not none %}
            WHERE Meta_UpdatedDateTime > (
                SELECT max(Meta_SourceUpdatedDateTime) FROM {{ target_table }}
            )
        {% endif %}

    Deliberately does NOT use ref(): the target already depends on this ephemeral, so a
    ref() will create a dependency cycle.

    The target name comes from meta.target_table in the calling model's yml,
    or from the target_table argument when passed. It must be the target's PHYSICAL table name.

    Returns none:
    - during the parse pass
    - when --full-refresh flag is set
    - before the target table exists (first run).

    Invariant for callers: never put a ref()/source() inside the conditional
    which depends on this marco.
  -#}

  {%- if not execute -%}
    {{ return(none) }}
  {%- endif -%}

  {%- if flags.FULL_REFRESH -%}
    {{ return(none) }}
  {%- endif -%}

  {%- set target_table = target_table if target_table is not none else model.meta.get('target_table') -%}

  {%- if target_table is none or target_table | string | trim == '' -%}
    {{ exceptions.raise_compiler_error(
        "ephemeral_get_target_relation() in " ~ model.name ~ " needs the target's physical table name:"
        ~ " set meta.target_table in the model's yml,"
        ~ " or pass target_table explicitly.") }}
  {%- endif -%}

  {%- if target_table.startswith('eph_') -%}
    {{ exceptions.raise_compiler_error(
        "ephemeral_get_target_relation() in " ~ model.name ~ " was given the ephemeral '"
        ~ target_table ~ "' as its load target; pass the materialized target's name.") }}
  {%- endif -%}

  {%- set target_database = target_database if target_database is not none else this.database -%}
  {%- set target_schema = target_schema if target_schema is not none else this.schema -%}

  {{ return(adapter.get_relation(
      database=target_database,
      schema=target_schema,
      identifier=target_table
  )) }}
{%- endmacro -%}
