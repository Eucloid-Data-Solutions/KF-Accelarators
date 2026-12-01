{%- macro generate_scd2_and_meta_fields(layer="bronze") -%}
  {%- if not execute -%}{{ return('') }}{%- endif -%}

  {%- set scd2_record_cpk_hash = model.meta.get('scd2_record_cpk_hash') -%}
  {%- set scd2_record_version_hash = model.meta.get('scd2_record_version_hash') -%}
  {%- set banner_catalog = model.meta.get('banner_catalog') -%}
  {%- set data_provider_key = model.meta.get('data_provider_key') -%}

  {%- if banner_catalog is none and layer=="bronze" -%}
    {{ exceptions.raise_compiler_error("banner_catalog not set in config for " ~ model.name) }}
  {%- endif -%}

  {%- if data_provider_key is none and layer=="bronze" -%}
    {{ exceptions.raise_compiler_error("data_provider_key not set in config for " ~ model.name) }}
  {%- endif -%}

  {%- if scd2_record_cpk_hash is none -%}
    {{ exceptions.raise_compiler_error("scd2_record_cpk_hash not set in config for " ~ model.name) }}
  {%- endif -%}

  {%- if scd2_record_version_hash is none -%}
    {{ exceptions.raise_compiler_error("scd2_record_version_hash not set in config for " ~ model.name) }}
  {%- endif -%}

  {%- if scd2_record_cpk_hash is string -%}
    {%- set scd2_record_cpk_hash = [scd2_record_cpk_hash] -%}
  {%- endif -%}

  {%- if scd2_record_version_hash is string -%}
    {%- set scd2_record_version_hash = [scd2_record_version_hash] -%}
  {%- endif -%}

  {%- if layer == "bronze" -%}
    '{{ data_provider_key }}' AS Meta_DataProviderKey,
    '{{ banner_catalog }}' AS Meta_BannerCatalog,
  {%- else -%}
    Meta_DataProviderKey,
    Meta_BannerCatalog,
  {%- endif -%}

  {{ kingfisher_key(scd2_record_cpk_hash) }} AS Meta_RecordCPKHash,
  {{ kingfisher_key(scd2_record_version_hash) }} AS Meta_RecordVersionHash

{%- endmacro -%}
