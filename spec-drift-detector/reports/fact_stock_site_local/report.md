# Drift report

Specs analysed: 1

- site_and_stock.fact_stock_site: 31 drift(s)

_Transform-equivalence (LLM) checks skipped: pass --profile <databricks> or --ollama-model <name>._

## site_and_stock.fact_stock_site

Implemented by 3 per-banner pipeline(s): `fact_stocksite`, `fact_stocksite_OBI`, `fact_stocksite_history`. Each drift's **Pipelines** column shows which it appears in (`all` = every one).

- `fact_stocksite`: `src/databricks/configs/target/facts/fact_stocksite.pipeline.yml`
- `fact_stocksite_OBI`: `src/databricks/configs/target/facts/fact_stocksite_OBI.pipeline.yml`
- `fact_stocksite_history`: `src/databricks/configs/target/facts/fact_stocksite_history.pipeline.yml`

**31 drift(s):** 12 high, 19 medium

| Kind | Column | Spec | Code | Pipelines | Note |
|---|---|---|---|---|---|
| MISSING_COLUMN | AvailableQuantityValue | decimal |  | all | [View] spec column not produced by code |
| MISSING_COLUMN | AvailableFreeQuantityValue | decimal |  | all | [View] spec column not produced by code |
| MISSING_COLUMN | SourceSytem | string |  | all | [View] spec column not produced by code |
| SOURCE_MISSING | bic/azcomstkw00 | bic/azcomstkw00 |  | all | spec joins a source the code does not read |
| SOURCE_MISSING | d_currency | d_currency |  | fact_stocksite, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | d_hold_state | d_hold_state |  | fact_stocksite, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | f_stock | f_stock |  | fact_stocksite, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | v_location_scd | v_location_scd |  | fact_stocksite, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | v_product_scd | v_product_scd |  | fact_stocksite, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | mard | mard |  | fact_stocksite_OBI, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | mska | mska |  | fact_stocksite_OBI, fact_stocksite_history | spec joins a source the code does not read |
| SOURCE_MISSING | t001 | t001 |  | fact_stocksite_OBI, fact_stocksite_history | spec joins a source the code does not read |
| EXTRA_COLUMN | SourceSystem |  | string | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | AvailableFreeStockValue |  | decimal | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | AvailableStockValue |  | decimal | all | [View] code produces a column absent from spec |
| SOURCE_EXTRA | azbiro00100 |  | azbiro00100 | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | dim_banner |  | dim_banner | fact_stocksite, fact_stocksite_history | code reads a source the spec does not list |
| SOURCE_EXTRA | likp |  | likp | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | lips_full |  | lips_full | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | mara |  | mara | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | marc |  | marc | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | mbew |  | mbew | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | mean |  | mean | fact_stocksite, fact_stocksite_history | code reads a source the spec does not list |
| SOURCE_EXTRA | mssa |  | mssa | fact_stocksite | code reads a source the spec does not list |
| SOURCE_EXTRA | t001w |  | t001w | fact_stocksite, fact_stocksite_history | code reads a source the spec does not list |
| SOURCE_EXTRA | vbup |  | vbup | fact_stocksite | code reads a source the spec does not list |
| JOIN_TYPE_DRIFT | - | full |  | fact_stocksite_OBI, fact_stocksite_history | join type in spec absent from code (set comparison) |
| JOIN_TYPE_DRIFT | - | left |  | fact_stocksite_OBI | join type in spec absent from code (set comparison) |
| SOURCE_EXTRA | azcomstkw00 |  | azcomstkw00 | fact_stocksite_history | code reads a source the spec does not list |
| SOURCE_EXTRA | azsalstkw2 |  | azsalstkw2 | fact_stocksite_history | code reads a source the spec does not list |
| SOURCE_EXTRA | dim_date |  | dim_date | fact_stocksite_history | code reads a source the spec does not list |

_Integrated-layer output columns are verified transitively via the served (Presented/View) layer, which is diffed against the code schema; INTEGRATED_LINEAGE confirms each integrated field reaches it. Integrated derivation logic is checked against code as TRANSFORM_DRIFT [Integrated] when a profile is supplied._

### Proposed spec - site_and_stock.fact_stock_site (aligned to code)

Approve to make the spec match what the code produces; decline to treat the code as wrong. 6 change(s); columns already matching are omitted.

| Proposed column | Proposed type | Change | Current spec | Proposed transform (PySpark) |
|---|---|---|---|---|
| AvailableFreeQuantityValue | decimal | REMOVE | code does not produce it |  |
| AvailableQuantityValue | decimal | REMOVE | code does not produce it |  |
| SourceSytem | string | REMOVE | code does not produce it |  |
| AvailableFreeStockValue | decimal | ADD | not in spec |  |
| AvailableStockValue | decimal | ADD | not in spec |  |
| SourceSystem | string | ADD | not in spec |  |
