# Changelog

This file records user-visible releases.

## Unreleased

### Added

- Corrected specifications are derived from the implementation with the code-authoritative derivation (`resolve_start_mode.py`) for every confidently paired relation. A derived specification carries every column the code outputs with the code's types, every union branch with its source and expression, the `fact1` framework columns, and the physical table name.
- Served views carry a checksummed authoring plan, so `contract-to-dbt` compiles them deterministically; pipeline relations are authored from their corrected specification.
- Each manifest output records `correction_source` (`code` or `findings`), `authoring` (`plan` or `agent`), and, for derived relations, `code_derivation_changes`.
- Every run writes `run-summary.md`, one row per output relation, listing any relation not derived from code and any PII classification that still needs a level. `--run-log <file>` appends one line per run to a shared log.
- A landing pipeline that reads storage paths takes its raw source from the raw-source manifests `contract-to-dbt` bundles (`citrusad.citrusadcampaign`), so `contract-to-dbt` can build its Cleansed model. `--raw-sources` names other manifests.
- `--pins <file>` pins pipelines per specification in a folder run: one line per pin, the specification's file name and a pipeline, separated by a comma or a tab. `--pipeline` still pins a single-specification run and now says so when given with a folder.
- `--select <text>` runs on a spec export: it searches subfolders for specifications whose file name contains the text, leaves Archive out, and takes a file found under Completed before one under Work in progress. The selection is copied into the run folder.
- `--deliver <folder>` keeps the latest corrected specifications together: each specification's corrected workbook is copied to the same relative path and file name it has in the input, or to a folder of that name when it declares several relations, replacing an earlier delivery; `delivery-index.xlsx` keeps one row per specification with its run, correction, findings and remaining PII gaps.
- `--run-user <name>` records who ran the tool in the run log; on a cluster the workspace identity is the cluster's own.
- `--publish-pii-plain` publishes code-derived relations from `*_pii` schemas under the plain schema (`customer_pii.x` becomes `customer.x`) and points every relation that reads them at the new name, for a platform that masks personal data by credentials on one table. A plain name already used in the run is reported rather than overwritten. Off by default.
- `--inventory <file>` pairs each specification with the pipeline the spec and code inventory names for it ("Spec file" and "yml file" columns, read from whichever sheet holds them, such as the Neutron inventory's Pipeline-wise sheet or the Wave 0 check's "Wave 0 pipelines", or a .csv). Where the inventory lists several pipelines for one specification, such as versions, the one whose columns match best is taken; explicit pins win. Pairing by column names left every specification whose columns the code renamed unpaired: 259 of the 1,128 pipelines with a readable specification in the full Ingestion repository, among them SAP ECC CEPC, CSKS and FAGLFLEXA.

### Changed

- A run over a specification folder needs no `--pipeline` pins. A Presented specification pairs by name, or by output columns when the code abbreviates the name (`dim_canvas_stepseq`); output pairing still requires two shared name words. A Derived specification pairs with its served view by table name when it names the wrong schema.
- A pipeline-built table takes the name its served view reads, and a view references the relation derived in the same run instead of the raw table.
- A column a union branch fills with a literal takes the literal's type. An untyped served column takes the code type of the table it reads.
- A derived column keeps the PII classification its specification declares for that output column, or for the column built from the same sources. Framework columns are non-personal. A declared `True` without a level stays for review.
- Corrections no longer depend on semantic judgments, so the default run omits `--agent`.
- A specification's legacy PII value takes Kingfisher's level in the corrected specification (Nucleus PII Classification): `TRUE` is Level 2 and `LIMITED` or `INDIRECT` is Level 1; `FALSE` stays Non Personal and an explicit level is kept. `TRUE` previously became `TBD_NEEDS_REVIEW` and `LIMITED` stayed untagged, so contract-to-dbt refused or under-tagged those tables.
- A column the specification does not mention at all is Non Personal by default, so it carries no PII tag and contract-to-dbt builds the table, as Kingfisher decided: the designers classify such columns when they review the reconciled specification. `run-summary.md` lists them under "PII defaulted: for designer review" and `delivery-index.xlsx` counts them per specification. They stayed `TBD_NEEDS_REVIEW` and blocked the build (17 SimilarWeb clicks columns, 2 Maersk columns).

### Fixed

- A target cell merged across union branch rows in a Cleansed or Derived workbook no longer drops every branch after the first.
- `fact1` tables include `Meta_FactKeyHash`, which the framework adds after the pipeline's projection.
- A pipeline whose module holds several transform classes is analysed through the class its `transformation:` names, together with the helper functions that class calls. Every pipeline sharing the module previously received the module's largest projection.
- A projection that selects columns by plain name (`.select("CampaignID", ...)`) records those columns, and a transform's `StructType` supplies their types, or the whole projection when it selects through a variable.
- A column's type follows what the transform writes on its data path (a cast, a literal, a `when` chain whose branches agree, or a function of known result type) before the `StructType` a transform declares for empty input, and a derived Cleansed column keeps that base type over a `StructField` declared elsewhere in the module. A `StructField` that disagrees with the data path is reported to the code owners with its file and line, since a load with no source rows writes the other type.
- A transform module copied without its package folders resolves when exactly one file has its name, and the match is reported as `MODULE_RESOLVED_BY_NAME` so a reviewer can confirm it.
- A pipeline whose transform module is not found under `--repo` is reported as `MISSING_MODULE` (high) and never reconciles its spec. It previously read as complete, so a confident or pinned pairing proposed REMOVE for every column the absent module produces. The run summary shows `MODULE_MISSING` instead of `MISSING_TABLE`, naming the unreadable pipelines that may implement a spec that found no code.
- A header cell still holding the template's instruction text (`<< Please replace this text >>`) reads as empty instead of being copied into the corrected workbook, where it failed the workbook audit and aborted the run. It is reported as `TEMPLATE_PLACEHOLDER` so the specification owner can fill it in.
- A relation whose workbook cannot be written no longer stops a folder run: it is listed under `failures`, the run completes as `incomplete`, and `run-summary.md` names the specification, relation and error. A workbook is moved into place only after it passes its audit, so a failed one is never left as an output.
- A run lists each repository root once and reuses that index for module, pipeline and view lookups. Every lookup previously walked the whole tree again; on a Unity Catalog Volume, where each listing goes through FUSE, runs took 40+ minutes. On CitrusAd against a repository with 2,000 extra folders, directory listings fall from 131,222 to 2,145.
- A transform's local helper modules (`from package.module import Name`) travel with it as implementation files, so the code-authoritative derivation can read their class constants; a path the file system rejects, such as one at the top of a Unity Catalog Volume, counts as absent. A helper such as Maersk's `business_key_helpers.py` was refused as "not approved" and blocked every relation that used it.
- A specification the parser cannot read, such as one in an older template, no longer stops a folder run: the analysis skips it, the run completes as `incomplete`, and `run-summary.md` lists it under Failed with the parser's reason.
- A pin holds for every step of a run: the review-item step compares a pinned specification only with its pinned pipelines. It paired again with every candidate, so a Maersk run pinned to one pipeline reported 20 findings against another (`DimContainerShipment_Yusen`).
- Pairing compares column names regardless of case and without the code's framework `Meta_` columns, which the specification side already leaves out. Differences only in case (`Id` / `ID`) and framework columns kept true implementations below the pairing threshold.
- A landing pipeline's columns take the types its generic parse transforms write (`decimal_parse`, `dateparse`, `timestampparse`, `booleanparse`, `integerparse`, `formatDateFieldWithFormat`), including decimal precision and scale. The yml schema describes the raw source, so a column such as Redpoint's `DiscountedAmount` was typed string instead of `decimal(19,6)`.
- A landing pipeline finds its raw source table regardless of separators: `Redpoint_SFX.account.pipeline.yml` matches `redpoint_sfx_account`. The lookup compared names exactly, so contract-to-dbt would have blocked those models.
- `run-summary.md` counts the relations derived from code from the manifest it summarises, and lists specifications that declare the same target under Conflicts. It counted derivations, so two Redpoint SFX specifications declaring one target read as derived although neither was written.
- A column the drift detector renamed to the code's name keeps the PII classification of the specification column it replaces: the one reading the same source field, or else the one with a near-identical name (at least 85% alike, such as the typo `FRCNumber` corrected to `FCRNumber`). Renaming dropped the classification, so contract-to-dbt refused tables whose specification had classified every column (SimilarWeb `EstimatedVisitCount` to `EstimatedVisits`; Maersk `FRCNumber`, `RoutedDistirbutionCentre`).
- A column's type comes from the outermost call of its expression: `to_date(col("Meta_SourceSlotId").cast("string"), "yyyyMMdd")` is a date, not the string the inner cast suggested, and a later transform step that types a column overrides an earlier one. SimilarWeb's `RecordDate` was typed string in all six specifications although the code makes a date.
- A pipeline pinned to one specification is no longer a candidate for the unpinned specifications of the same run. When pipelines share input columns, pinning the two SimilarWeb clicks specifications to the `*_clicks_beta` pipelines also paired the four desktop and mobile specifications with them.
- Corrected workbooks open in Excel without a repair prompt. Saving a workbook renamed the namespace prefixes of the sheets it rewrote (`mc` to `ns1`, `x14ac` to `ns3`) while each sheet's `mc:Ignorable` list still named the originals, so Excel reported every corrected workbook as having content it must repair. The writer now restores the prefixes and declares every prefix `mc:Ignorable` names.
- A pin is resolved as written: as given, then relative to each `--repo` root, then as the end of a pipeline's path. Only when none of those exists does the file name decide, and only when exactly one pipeline has it, with a warning; when several share it, the pin is refused and the candidates listed. A relative pin used to be matched by file name alone and silently took the first match, so a StaticSource run pinned `dim_banner` to `source/StaticSource/dim_banner.pipeline.yml` instead of the target dimension.
- A pipeline whose transformations create no columns (none at all, or steps that only filter or de-duplicate rows) writes the columns its `schema:` block declares, with their types; and a derivation that finds no data columns keeps the specification as written, as findings, instead of replacing it with an empty relation reported as derived from code. StaticSource `seller_name` and `historical_tradepoint_cards` came out with no columns, every specification column removed, labelled "code".
- `--deliver` places every specification under the spec export's own top folder (`Completed/…`, `Work in progress/…`), whatever folder the run was given. Paths were relative to that folder, so a run on the whole export delivered under `completed_2026-11-16/Completed/…` and a run on a subfolder under `Redpoint Redshift (BQ)/…`, two layouts in one delivery folder.
- An unaliased qualified column reference in a projection is named after its last part, as Spark names it: `col("ADDRC_DELI_SERVT.Meta_SourceSlotId")` is the column `Meta_SourceSlotId`. The whole reference was taken as the name, so 33 pipelines in the full Ingestion repository (30 SAP_DI) had misnamed columns, and some, like SAP_DI T685T, read 16 columns instead of their 11.

### Verified

- On the 18 campaign pilot specifications, one run with no pins derives all 30 relations from code and writes one manifest. `contract-to-dbt` plans 18 deterministically and 12 for authoring, none blocked; 8 PII columns await a level from the specification.
- The built pilot validated against the sandbox Presented tables: 18 of 18 ready for sign-off, with differences only in excluded `Meta_` columns.
- `regenerate_code_specs.py` is unchanged.
- The repository suite completed with 416 drift tests and 11 review-notebook tests passing.
- On the 12 CitrusAd Cleansed specifications, all 12 relations derive from code in a flat folder or the repository layout, each paired at 69-97% with its own pipeline and typed from what its transform writes, with 3 empty-input schema conflicts reported; `contract-to-dbt` plans all 12 for authoring, none blocked. The campaign pilot still derives all 30 relations.
- On the 12 CitrusAd specifications selected from a spec export, all 12 derive from code with every column classified, are delivered at their input paths with an index, and the run log records the given user. On Redpoint SFX, the 8 relations derived from code each find their raw table (`redpoint_sfx.redpoint_sfx_account` and so on); the other two have no implementing pipeline or pair below the threshold. The campaign pilot still derives all 30 relations, and with --publish-pii-plain contract-to-dbt plans the renamed relations with none blocked.

## 2026-11-04

### Added

- Checksum-verified portable authoring plans for direct projections, single-dependency SQL, deduplication, two-stage SQL, multi-branch unions, lookups, framework fields, and structured joins.
- A fail-closed rule that prevents rejected `spark.sql()` or `deduplicate_by_slot()` logic from becoming an identity projection.

### Fixed

- Served-view-only reports now count structural drift and produce matching stable review items.
- UNION lineage retains every contributing branch and records the set-operation type.
- Lookup ordering fields remain available inside lookup CTEs without leaking into final outputs.
- Code-authoritative relations retain approved lookup logic only when the selected implementation observes that source.

### Verified

- The screenshot regression reports four `MISSING_COLUMN` findings and four matching `REMOVE` review items.
- The campaign corpus produced 59 portable deterministic plans, zero agent residue, and zero blocked models.
- The repository suite completed with 361 passing tests.
