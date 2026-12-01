# Predicted raw source shapes

This directory vendors the generated `raw_sources.yml` manifests from
`kingfisher-migration-automation` commit `ae224d1`.

`verify-against-contract/scripts/seed_sources.py` loads these manifests by default. Pass one or more
explicit `--raw-sources <path>` options to use a different snapshot. The verification notebook uses
the bundled files when its `raw_sources` widget is blank.

The manifests are predictions from V1 schema evidence and native-ingestion patterns. A matched
`predicted: false` source or `schema_evidence: missing` table makes verification `unverified`.
