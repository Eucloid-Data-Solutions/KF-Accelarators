# Changelog

This file records user-visible releases.

## 2026-11-04

### Added

- Portable design and migration origins with checksum-verified SQL-prefix and relational plans.
- Deterministic compilation for direct projections, single-dependency SQL, deduplication, multi-branch unions, lookups, framework fields, and structured joins.
- Explicit verification catalog and disposable source schema inputs for Genie CLI acceptance.

### Changed

- Contract compilation accepts specification packs only. Implementation inspection remains in `spec-drift-detector`.
- Typed fixture samples now follow the physical raw source type.
- Remote verification runs `dbt deps` before parse and build and records its return code.
- Genie doctor normalises `TERM=dumb` and reports the checks that fail.
- SQL validation permits known `var()` expressions only inside checksum-verified plans.

### Verified

- The campaign acceptance corpus produced 59 deterministic models, zero agent-authored models, and zero blocked models.
- Live dbt verification completed 59 models and 483 tests with 160 of 160 typed fixture rows loaded.
- The repository suite completed with 556 passing tests.
