# Drift report

Specs analysed: 1

- bronze_capl.synerise.Event_Automation_Client_End_Path_v1: 16 drift(s)

_Transform-equivalence (LLM) checks skipped: no --profile given._

## bronze_capl.synerise.Event_Automation_Client_End_Path_v1

Paired with `event_client_add` (match 0.68).

**16 drift(s):** 10 high, 6 medium

| Kind | Column | Spec | Code | Note |
|---|---|---|---|---|
| FILTER_MISMATCH | - | WHERE lower(Synerise.Event.action) = 'automation.clientEndPath' | client.add | code action filter not found in spec WHERE clause |
| MISSING_COLUMN | ErrorCode | string |  | spec column not produced by code |
| MISSING_COLUMN | ErrorMessage | string |  | spec column not produced by code |
| MISSING_COLUMN | ActivatedNodeId | string |  | spec column not produced by code |
| MISSING_COLUMN | ActivatedNode | string |  | spec column not produced by code |
| MISSING_COLUMN | WorkflowId | string |  | spec column not produced by code |
| MISSING_COLUMN | Workflow | string |  | spec column not produced by code |
| MISSING_COLUMN | JourneyId | string |  | spec column not produced by code |
| MISSING_COLUMN | PathId | integer |  | spec column not produced by code |
| MISSING_COLUMN | EventSortOrder | integer |  | spec column not produced by code |
| EXTRA_COLUMN | TargetCustomerAccountSyneriseId |  | bigint | code produces a column absent from spec |
| EXTRA_COLUMN | slot |  | integer | code produces a column absent from spec |
| EXTRA_COLUMN | submission |  | integer | code produces a column absent from spec |
| EXTRA_COLUMN | Meta_DataProviderKey |  | integer | code produces a column absent from spec |
| EXTRA_COLUMN | Meta_SourceSlotId |  | integer | code produces a column absent from spec |
| EXTRA_COLUMN | Meta_SourceSubmissionId |  | integer | code produces a column absent from spec |
