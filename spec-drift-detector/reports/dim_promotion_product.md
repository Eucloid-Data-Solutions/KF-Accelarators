# Drift report

Specs analysed: 1

- promotions_and_discounts.Dim_Promotion_Product: 32 drift(s)

_Transform-equivalence (LLM) checks skipped: no --profile given._

## promotions_and_discounts.Dim_Promotion_Product

Implemented by 4 per-banner pipeline(s): `atg_bquk`, `atg_cafr`, `atg_capl`, `sap`. Each drift's **Pipelines** column shows which it appears in (`all` = every one).

**32 drift(s):** 12 high, 17 medium, 3 low

| Kind | Column | Spec | Code | Pipelines | Note |
|---|---|---|---|---|---|
| TYPE_MISMATCH | DiscountValue | decimal | double | all | [Presented] |
| TYPE_MISMATCH | SalePriceQuantity | double | decimal | all | [Presented] |
| TYPE_MISMATCH | RequiredQuantity | decimal | double | all | [Presented] |
| TYPE_MISMATCH | RequiredValue | decimal | double | all | [Presented] |
| TYPE_MISMATCH | ConditionQuantity | decimal | double | all | [Presented] |
| TYPE_MISMATCH | DiscountValue | decimal | double | all | [View] |
| MISSING_COLUMN | SalePriceApplicableQuantity | double |  | all | [View] spec column not produced by code |
| TYPE_MISMATCH | RequiredQuantity | decimal | double | all | [View] |
| TYPE_MISMATCH | RequiredValue | decimal | double | all | [View] |
| TYPE_MISMATCH | ConditionQuantity | decimal | double | all | [View] |
| SOURCE_MISSING | dcs_cat_chldprd | dcs_cat_chldprd |  | atg_bquk | spec joins a source the code does not read |
| SOURCE_MISSING | kf_product_auto_keywords | kf_product_auto_keywords |  | atg_bquk | spec joins a source the code does not read |
| EXTRA_COLUMN | ProductEAN14 |  | string | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_DataHash |  | bigint | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_DataProviderKey |  | integer | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_ProcessingSlotId |  | integer | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_SourceSlotId |  | integer | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_SourceSubmissionId |  | integer | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | Banner |  | string | all | [Presented] code produces a column absent from spec |
| EXTRA_COLUMN | ProductEAN14 |  | string | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | SalePriceQuantity |  | decimal | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_DataHash |  | bigint | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_DataProviderKey |  | integer | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_ProcessingSlotId |  | integer | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_SourceSlotId |  | integer | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | Meta_SourceSubmissionId |  | integer | all | [View] code produces a column absent from spec |
| EXTRA_COLUMN | Banner |  | string | all | [View] code produces a column absent from spec |
| JOIN_TYPE_DRIFT | - |  | inner | atg_cafr, atg_capl, sap | join type in code absent from spec (set comparison) |
| JOIN_TYPE_DRIFT | - |  | anti | sap | join type in code absent from spec (set comparison) |
| KEY_DRIFT | ProductEAN | FK | (code name not key-like) | all | [Presented] heuristic: spec marks key, code column name not key-like |
| KEY_DRIFT | ProductEAN | FK | (code name not key-like) | all | [View] heuristic: spec marks key, code column name not key-like |
| SOURCE_INLINE | - | 9 inline-SQL source row(s) |  | all | spec expresses some sources as inline SQL; SOURCE_EXTRA suppressed (cannot co... |

_Integrated-layer code verification is deferred (runtime-schema tier); INTEGRATED_LINEAGE rows are spec-internal consistency checks only._
