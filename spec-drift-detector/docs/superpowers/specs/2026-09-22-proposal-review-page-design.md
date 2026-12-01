# Proposal review page: design

Date: 2026-09-22
Status: approved, ready for planning
Repo: spec-drift-detector (github.com/e01n0/drift-detector)

## Problem

A drift run on a single spec can emit hundreds of proposals (fact_stock_site: 244
drifts, 69 proposals). Handing a user a flat spreadsheet of a thousand rows and
asking them to react to each one is not practical. We need a presentation that
makes reacting to a large proposal set fast, and lets the reviewer stop when the
value runs out without hiding anything.

## Decisions locked in brainstorm

- **Medium:** a generated, self-contained web page (HTML), not Excel, not a TUI, not a server.
- **Decision model:** three-way per proposal. Accept (fix the spec to match code),
  Reject (code is wrong, raise it), Defer (needs investigation).
- **Scale strategy:** flat list, ranked + filtered. No auto-clustering that decides
  for the reviewer. The reviewer powers through the top and stops when value runs out.
- **Long-tail disposition:** unreviewed = left alone. Only explicit accepts change the
  spec. Untouched columns stay as current spec and are reported as not reviewed.
- **Output mechanism (approach A):** the page captures decisions and exports a small
  `decisions.json`. A second CLI run, `--apply decisions.json`, reuses the existing
  Python spec writer to produce the artifacts. The page is presentation only; Python
  stays the single writer of specs, so the spec-writing logic is not duplicated in JS.
- **Triage unit = unified finding, not the narrow proposal.** The existing `propose_spec`
  only covers column-shape reconciliation (ADD/REMOVE/RECASE/RETYPE/KEEP) and carries no
  kind/severity/pipeline. It also emits KEEP for a column whose transform logic drifts, so
  reviewing proposals alone would silently drop the high-value `TRANSFORM_DRIFT` /
  `JOIN_CONDITION_DRIFT` findings. The review unit is therefore the **drift finding**: it
  carries kind + severity + pipeline set (so ranking works and transform drifts float up),
  and, when the finding has a mechanical column fix, it carries the attached proposed spec
  change to apply on accept.

## Review item model

One `ReviewItem` per drift finding, built by joining each drift to its proposal (when one
exists for that column). Fields:

- `id` — stable short hash of (pipeline-set, layer, column, kind).
- `kind` — the drift kind (`TRANSFORM_DRIFT`, `MISSING_COLUMN`, `RECASE`, …).
- `severity` — high / med / low (from the drift).
- `confidence` — `deterministic` | `llm-different` | `llm-unsure`.
- `pipelines` — the banner/pipeline set the finding applies to.
- `layer` — Presented / View / Integrated / bronze, when applicable.
- `column`, `spec_value`, `code_value`, `reason` — what the reviewer reads to decide.
- `fix` — the attached `Proposal` (column-shape change) when the finding has a mechanical
  spec fix; `None` for transform/join findings that have no auto-fix.

Accept semantics depend on `fix`: a finding with a `fix` applies that change to the
corrected spec; a finding without one (transform/join logic) records "spec should change"
onto a manual spec-fix list, because the tool cannot mechanically rewrite derivation logic.

## Architecture and data flow

```
drift_detector.py <spec> --repo … --out report          # existing run
        ├─ report.md / report.xlsx                       # existing
        └─ report.review.html   ← NEW self-contained triage page
                │  (open in browser, triage, Export)
                ▼
        decisions.json          ← NEW {id: {verdict, note?}}
                │
drift_detector.py <spec> --repo … --apply decisions.json --out reviewed
                ├─ reviewed.proposed.xlsx     corrected spec (accepts applied, rest left as current)
                ├─ reviewed.code-bugs.md      the rejects (raise with eng)
                └─ reviewed.open-questions.md the defers (investigate)
```

Two runs. The first produces the page. The reviewer triages in the browser and
exports `decisions.json`. The second run applies those decisions.

New code, kept small:

- `write_review_html(path, proposals, meta)` beside the existing `write_proposed_spec`.
  Emits one file: proposals as an embedded JSON blob, inline CSS and vanilla JS, no
  external references, so it stays emailable.
- Each proposal gets a stable `id` = short hash of (pipeline, layer, column, kind).
  The `id` is what `decisions.json` keys on and what lets the page restore state and
  the apply step rejoin decisions to freshly computed proposals.
- `--apply decisions.json`: recompute proposals against current code, join by `id`,
  split by verdict, write three files.

Stale-apply guard: the report and `decisions.json` carry a fingerprint of the spec +
code inputs. On `--apply`, a fingerprint mismatch prints a warning naming how many
`id`s no longer resolve, applies the ones that still match, and lists the orphans. It
never silently applies against a moved target.

## Ranking model

Ranking does the work that clustering is not allowed to do. Two signals.

**1. Value score per proposal.**

- Kind weight (the main lever):
  - highest: `TRANSFORM_DRIFT`, `JOIN_CONDITION_DRIFT` (real logic mismatches)
  - high: `TYPE_MISMATCH`, `RETYPE`
  - mid: `MISSING_COLUMN`, `EXTRA_COLUMN`, `ADD`, `REMOVE`, `SOURCE_MISSING`, `SOURCE_EXTRA`, `JOIN_TYPE_DRIFT`
  - low: `CASE_MISMATCH`, `RECASE` (cosmetic)
  - own band: `TRANSFORM_UNVERIFIED` (tool could not check, needs a human)
- Severity (high/med/low, already computed) and confidence (deterministic = certain,
  LLM `different` = strong, LLM `unsure` = weak) break ties.

**2. Novelty demotion (order only, never decides).**

Proposals sharing a shape signature (same kind + same root-cause note, e.g. "Presented
column not produced by code") are progressively demoted after the first two or three.
Near the top the reviewer sees each distinct story once, not the same story forty times.
The repeats remain individual, individually-actionable rows. They just sink. This never
groups a decision; it only orders.

**Legibility and stop-early.**

- Every row carries a "why here" chip: kind, severity, confidence.
- A diminishing-returns line is rendered in the list ("below: cosmetic + repeated shape")
  as an honest place to stop.

On the fact_stock_site run this floats the 3-4 real transform drifts and the `SourceSytem`
typo into the first ~10 rows and sinks the ~180 layer-mismatch MISSING/EXTRA rows below the
stop line, without hiding any of them.

## The review page (UX)

**Layout.** One scrolling ranked list plus a sticky rail.

- Sticky top bar: progress ("38 / 244 decided, 6 rejected, 2 deferred"), filter facets,
  and the stop-early line rendered inline in the list.
- Right rail (sticky): live per-bucket counts and the Export decisions button.

**A proposal row, collapsed** (default, scannable), one line:

`▸ [kind] [sev] fact_stock_site · Integrated · BlockedStockValue   [Accept] [Reject] [Defer]`

**Expanded** (click or focus): spec side vs code side, the PySpark expression verbatim,
which pipelines it hits, and the LLM reason string when it is an LLM verdict. Everything
needed to decide is in the row. No hunting in another file.

**Keyboard-first**, the main speed multiplier for clearing a long list:
`j`/`k` move, `a`/`r`/`d` accept/reject/defer the focused row, `x` expand, `/` jump to
filter, `u` undo last. A reviewer never has to reach for the mouse.

**Reject and Defer take an optional one-line note** (inline, not a modal), captured into
`decisions.json` so the code-bugs and open-questions lists carry the reasoning downstream.

**Filters/facets:** kind, pipeline, layer (Presented/View/Integrated), severity, source
(deterministic/LLM), decision-state (undecided/accepted/rejected/deferred), plus free-text
column search.

**State:** every action persists to `localStorage`, keyed by the spec+code fingerprint, so a
refresh, a closed tab, or resuming the next day loses nothing. Export serialises that state
to `decisions.json`.

**Zero dependencies:** inline CSS and vanilla JS, no CDN, no build step. It stays a single
file the reviewer can email.

## decisions.json and --apply

Schema:

```json
{
  "fingerprint": "sha1(spec cols + code paths/mtimes)",
  "spec": "site_and_stock.fact_stock_site",
  "generated": "2026-09-22T13:40:00Z",
  "decisions": {
    "a1b2c3": {"verdict": "reject", "note": "BlockedStocked is a code typo"},
    "d4e5f6": {"verdict": "accept"},
    "77aa88": {"verdict": "defer",  "note": "confirm xxhash64 key composition"}
  }
}
```

Only decided rows appear. An absent `id` means unreviewed, which means left alone. The
"unreviewed stays as-is" rule is encoded as "not in the map".

`--apply decisions.json` flow:

1. Recompute `propose_spec()` fresh against current code, get today's proposals + `id`s.
2. Compare fingerprint. Match: proceed. Drift: warn, naming how many `id`s no longer
   resolve, apply the survivors, list the orphans.
3. Split by verdict, and for accepts also by whether the finding has a `fix`:
   - accept + has `fix` → corrected spec via the existing `write_proposed_spec`, applying
     only that accepted `id` set. Everything else stays at current spec.
   - accept + no `fix` (transform/join logic) → `*.spec-fixes.md`: the reviewer agreed the
     spec should change, but the tool cannot rewrite derivation logic, so this is a manual
     spec-edit worklist (column, code logic, spec's current logic, note).
   - reject → `*.code-bugs.md`: table of column, what code does, spec intent, note.
   - defer → `*.open-questions.md`: same shape, the investigate pile.
4. Print a one-line tally, e.g.
   `spec-applied 12, spec-fixes 3, code-bugs 6, open-questions 2, unreviewed 221 (left as-is)`.

New Python here: the splitter and three markdown dumps (`spec-fixes.md`, `code-bugs.md`,
`open-questions.md`). The spec writer is the one shipped in commit 3a0eeaf; it gains one
argument: apply only this `id` set.

## Testing

Assert-based pytest, matching the repo style. No new frameworks.

- **`id` stability** — the same finding yields the same `id` across two independent runs.
  The round-trip breaks if `id`s are not stable, so this is tested first.
- **Review-item join** — a column-shape drift joins to its proposal (`fix` set); a
  `TRANSFORM_DRIFT` on a name+type-matching column produces a review item with `fix = None`
  (proves transform drifts survive into the review set, the whole reason for the model).
- **Ranking order** — a mixed fixture asserts a `TRANSFORM_DRIFT` outranks a `RECASE`, and
  that the 4th identical-shape row sorts below a distinct lower-kind row (novelty demotion
  actually fires).
- **`--apply` splitting** — a `decisions.json` covering each case produces: an accept-with-fix
  in the corrected spec, an accept-without-fix in `spec-fixes.md`, a reject in `code-bugs.md`,
  a defer in `open-questions.md`, and an unlisted `id` untouched in the corrected spec. Core
  correctness path.
- **Fingerprint drift** — an `--apply` whose fingerprint mismatches warns and applies only
  surviving `id`s; assert the orphan is reported, not silently dropped.
- **HTML smoke** — `write_review_html` emits a file with all N proposals in the embedded JSON
  and no external `src=`/`href=` (proves it stays self-contained).

## Reuse and what is genuinely new

Reused, not rebuilt:

- `propose_spec()` and the `Proposal` rows already exist (commit 3a0eeaf).
- `write_proposed_spec` already writes the corrected spec; it gains one argument to apply
  only a given `id` set.

Genuinely new:

- `build_review_items(drifts, proposals)` → `list[ReviewItem]`: joins each drift to its
  proposal by column (attaches `fix`, else `None`), assigns `id`, kind, severity, confidence.
  This is the model the page and `--apply` both consume.
- `write_review_html` (template + embedded JSON, inline CSS/JS).
- stable `id` and the input fingerprint.
- the `--apply` splitter and the three markdown dumps (`spec-fixes.md`, `code-bugs.md`,
  `open-questions.md`).
- two CLI flags: `--apply <decisions.json>`; the review page emits automatically with `--out`.

## Out of scope

- No clustering that makes decisions (explicitly rejected). Novelty demotion is order-only.
- No live server or hosted app (approach C). The page is a static file.
- No client-side spec writing (approach B). Python remains the single spec writer.
- No auto-fixing of code. Rejects produce a worklist for humans; the tool does not patch code.
- No auth, multi-user, or shared review state. One reviewer, one file, `localStorage`.
