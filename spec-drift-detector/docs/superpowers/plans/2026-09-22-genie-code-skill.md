# Design: run the drift detector as a Databricks Genie Code skill

Date: 2026-09-22
Status: BUILT 2026-09-22. All four pieces landed + 82 tests pass + ruff clean.
Validation of the Genie runtime itself is manual-in-UI on an FVM (no API to self-test).

Build delta from the plan: `judge_equivalence` must NOT cache the `{"verdict":"pending"}`
sentinel, or run 2 replays "pending" forever. Guard added there (drift_detector.py, the
`!= "pending"` check before `cache[key] = verdict`). Run 1 also writes the deterministic
report + review.html (does not early-return) so drift is visible before the agent judges.

## Goal

Package `drift_detector.py` as an Agent Skill deployable to Databricks Genie Code,
so the whole thing runs *inside* the Genie Code agent. Keep the deterministic route
exactly as-is. Replace the external LLM (Databricks serving endpoint / local Ollama)
with the Genie Code agent itself as the judge of transform- and join-equivalence.

Non-goals: rewriting the deterministic engine, changing what gets detected, changing
report/review-page output.

## TL;DR of the mechanism

The tool already injects the LLM as a plain callable and gates every call through a
JSON verdict cache. So "the agent is the LLM" is not a rewrite: the agent's answers
*are* the cache. The skill is a three-step loop the SKILL.md drives:

1. Run the script → deterministic findings + a `pending.json` of judgments needed.
2. The agent (Genie Code's own model) answers each pending prompt into the cache.
3. Re-run the script → cached verdicts merge in → full report + review page.

## Sections (filled below)

- Current architecture (the LLM boundary)
- The agent-as-LLM handshake
- Changes to drift_detector.py
- The SKILL.md
- Deployment + inputs (workspace folder)
- The dependency caveat
- Runnable check
- Risks / open questions

## Current architecture (the LLM boundary)

The LLM is not baked in anywhere. It is a single injected callable:

```python
client(spec_text, code_expr) -> {"verdict": "same|different|unsure", "reason": "..."}
```

Only two functions consume it, both routed through one chokepoint that checks the
cache first:

- `apply_transform_checks(...)` → `TRANSFORM_DRIFT` (drift_detector.py:1442)
- `_join_condition_checks(...)` → `JOIN_CONDITION_DRIFT` (drift_detector.py:1353)
- chokepoint: `judge_equivalence(spec_text, code_expr, client, cache)` (drift_detector.py:1418)

```python
def judge_equivalence(spec_text, code_expr, client, cache) -> dict:
    key = _cache_key(getattr(client, "model_id", ""), spec_text, code_expr)
    if key in cache:            # cache hit → client never called
        return cache[key]
    verdict = client(spec_text, code_expr)
    cache[key] = verdict
    return verdict
```

Supporting pieces, all reused unchanged:

- `_verdict_prompt(spec_text, code_expr)` (drift_detector.py:1498) — the strict rubric.
- `_cache_key(model_id, spec_text, code_expr)` (drift_detector.py:1408) — sha1 over
  model id + the full prompt (so prompt or model change → fresh key).
- cache file: `{key: verdict}` JSON via `load_cache` / `save_cache` (drift_detector.py:1474).
- `client=None` → LLM checks skip cleanly, deterministic route still runs whole.

Two existing factories build the callable: `make_fmapi_client` (serving endpoint,
drift_detector.py:1517) and `make_ollama_client` (local, drift_detector.py:1535).
The Genie path adds a third mode.

## The agent-as-LLM handshake

The Genie Code agent cannot be *called* as a function mid-Python-run. It is the loop
around the script. So the LLM step becomes: script emits work, agent answers, script
merges. Because `judge_equivalence` consults the cache before the client, a
pre-seeded cache means the client is never invoked on the merge run.

```
                 run 1: --agent (no verdicts yet)
  drift_detector.py  ───────────────────────────►  report (deterministic only)
                                                     + pending.json  [{key, prompt}, ...]
                          agent reads pending.json
                          answers each (IT is the LLM)
                          writes verdicts into cache.json  {key: {verdict, reason}}
                 run 2: --agent (cache now seeded)
  drift_detector.py  ───────────────────────────►  full report + .review.html
```

- On run 1 the client is a recorder: compute the key, and on a cache miss append
  `{key, prompt}` to a pending list and return a sentinel `{"verdict": "pending"}`.
- `pending` verdicts are dropped from the report (not drift), same shape as the
  current `TRANSFORM_UNVERIFIED` low-severity handling — nothing is fabricated.
- The agent writes `{key: {verdict, reason}}` straight into the cache file. Same key
  function, so run 2 gets pure cache hits.
- `model_id` for the agent client is a fixed string e.g. `"agent:genie-code"`, so
  keys are stable across the two runs of one session.

## Changes to drift_detector.py

Small and additive. The 2000-line engine does not move.

1. New factory, next to the other two (~drift_detector.py:1555):

```python
def make_agent_client(pending: list):
    """Client for the agent-as-LLM path. Records each needed judgment into `pending`
    (the agent answers them into the cache between runs) and returns a sentinel."""
    def _client(spec_text, code_expr):
        pending.append({
            "key": _cache_key("agent:genie-code", spec_text, code_expr),
            "prompt": _verdict_prompt(spec_text, code_expr),
        })
        return {"verdict": "pending", "reason": "awaiting agent judgment"}
    _client.model_id = "agent:genie-code"
    return _client
```

2. CLI: add `--agent` (bool). In the client-select block (drift_detector.py:1965):

```python
pending = []
if args.agent:
    client = make_agent_client(pending)
elif args.ollama_model:
    client = make_ollama_client(args.ollama_model, args.ollama_host)
elif args.profile:
    client = make_fmapi_client(args.profile, args.endpoint)
else:
    client = None
```

3. Drop `pending` verdicts from findings. In `apply_transform_checks` /
   `_join_condition_checks`, treat `verdict == "pending"` like the existing
   `unsure`/skip path so it never becomes a drift row. (One guard at the chokepoint
   is cleaner: if `judge_equivalence` returns `pending`, callers skip.)

4. After the run, write the pending list (only in `--agent` mode, only if non-empty):

```python
if args.agent and pending:
    # de-dup by key; the agent fills these into the cache file, then we re-run
    seen, uniq = set(), []
    for p in pending:
        if p["key"] not in seen:
            seen.add(p["key"]); uniq.append(p)
    with open("pending.json", "w") as fh:
        json.dump(uniq, fh, indent=2)
    print(f"{len(uniq)} judgment(s) pending — see pending.json, then re-run with --agent")
```

The existing `save_cache(args.cache, cache)` at drift_detector.py:2039 stays; the
agent's verdicts are written into that same cache file between runs. `--agent` implies
using the cache (never `--no-cache`, or the seeded verdicts are ignored).

Est. diff: ~40 lines added, 0 removed. `_verdict_prompt`, `_parse_verdict`,
`_cache_key`, `load_cache`, `save_cache`, the whole deterministic route: untouched.

## The SKILL.md

Lives at `skill/SKILL.md` in the repo, deploys to
`Workspace/.assistant/skills/spec-drift-detector/`. Frontmatter is the spec minimum
(portable, no Claude-Code-only fields):

```markdown
---
name: spec-drift-detector
description: Report where a Kingfisher bronze/dimension spec has drifted from its
  implementing pipeline.yml + PySpark transform. Use when asked to check spec-to-code
  drift, review an STTM/Presented-Mapping spec against the kingfisher repo, or produce
  a drift report. Judges transform/join equivalence yourself (no external LLM).
---
```

Body = the three-step loop, written as instructions to the agent:

1. **Run deterministic + collect judgments.**
   `python scripts/drift_detector.py <spec> --repo <repo> --agent --out report.md`
   Reports deterministic drift immediately. If it prints "N judgment(s) pending",
   open `pending.json`.
2. **Judge each pending item — you are the LLM.** For every entry in `pending.json`,
   read `prompt` (it embeds the spec intent and the PySpark code and the rubric),
   decide `same` / `different` / `unsure` under that rubric (strict: any doubt →
   `different`), and write `{"<key>": {"verdict": "...", "reason": "..."}}` for all
   entries into the cache file `.drift_cache.json` (merge, don't clobber existing
   keys). Batch: judge all items in one pass, one JSON write.
3. **Re-run to merge.** Same command again. Cached verdicts fold in; `pending.json`
   is now empty. Deliver `report.md` and the generated `report.review.html`.

Bundled layout (agentskills.io standard):
`SKILL.md`, `scripts/drift_detector.py`, `scripts/requirements.txt`,
`references/` (README extract on what each drift kind means), `assets/` (none needed).

## Deployment + inputs (workspace folder)

Skill lives at `Workspace/.assistant/skills/spec-drift-detector/`. Two ways to land it:

- CLI: `databricks aitools install` writes SKILL.md dirs into agent skill folders
  (Claude Code, Codex, Copilot get the plugin; others get raw skill files). For a
  workspace skill, sync the folder to `Workspace/.assistant/skills/` (Repos/Git folder
  or `databricks workspace import-dir`).
- Manual: in Genie Code → Settings → Workspace Skills → Open Skills Folder, drop the
  folder in.

Inputs (your answer: **workspace folder**). The spec files (`.ods`/`.xlsx`) and the
kingfisher repo live in the workspace, so the agent reads them directly by path. The
SKILL.md takes the spec path and repo path as arguments; nothing is pre-parsed
upstream. Genie Code runs Python/shell, so the in-runtime `pandas`/`odfpy`/`openpyxl`
parse of the binaries stays exactly as the CLI does it today.

## The dependency caveat

This is the one real unknown, flagged by a field report ("Python scripts wouldn't run
out of the box on Databricks") and not resolved by the docs. The script needs
`pandas`, `odfpy`, `pyyaml`, `openpyxl`, and `databricks-sdk` (the last only for the
old serving-endpoint path — droppable in the agent build). Options, laziest first:

1. Assume the Genie Code Python runtime has pandas/openpyxl (likely) and let the agent
   `pip install odfpy pyyaml` on first run. SKILL.md step 0: ensure deps.
2. If the runtime cannot pip-install, vendor pure-python deps into the skill folder and
   run with `PYTHONPATH`. odfpy + pyyaml are pure-python; pandas is not, so this only
   works if pandas is already present.
3. Drop `databricks-sdk` from the agent build entirely (the `--agent` path never calls
   a serving endpoint), shrinking the dep set to pandas/odfpy/pyyaml/openpyxl.

Decision needed once we can see a real Genie Code runtime. Design for (1), keep (3).

**No API to smoke-test against** — Genie Code is workspace-UI only, so we cannot
validate the dep story programmatically. Two consequences:
- Build the script defensive so the *first manual UI run is diagnostic*: a preflight
  that imports each dep and, on ImportError, prints the exact `pip install <pkgs>` line
  and exits 0 (not a traceback). SKILL.md step 0 = run preflight, install what it names.
- Validation is manual in the Genie Code UI on an FVM (as done for the alteryx-convert
  skill), not automated from here. Ship, then eyeball a few rows in-workspace.

## Runnable check

The handshake has real branching (record → seed → merge), so it gets one self-check,
no framework:

- `test_agent_handshake()` in `test_drift_detector.py`: build `make_agent_client`,
  run a transform check that needs a judgment, assert (a) `pending` collected the key,
  (b) the finding is dropped (no `TRANSFORM_DRIFT` row from a pending verdict), (c) after
  seeding the cache with `{key: {"verdict":"different","reason":"x"}}`, the same run
  now emits the `TRANSFORM_DRIFT` row. That proves the two-run merge without any agent.

## Hybrid architecture (2026-09-23) - endpoint for scale + agent for depth

Field verdict after testing: the interactive Genie agent judging all ~60 items is too slow at scale.
Foundation-model endpoint is fast and parallel but judges only from inline context (can't follow a
4-deep helper chain). So split the work, best of each:

- **Part 1 - endpoint, parallel:** fan all judgments out to `databricks-claude-sonnet-4-5` via a
  thread pool (default 8). Resolve items carry the embedded grep context, so the endpoint judges them
  too. Verdict it can't be confident about from inline context = `unsure`.
- **Part 2 - coding agent, depth:** the `unsure` residue routes back to the Genie agent, which reads
  files and follows helper chains.

Handoff mechanism = the shared verdict cache. Rule: **do not cache `unsure`** (we already skip
`pending`). The endpoint pass seeds same/different; a following `--agent` pass finds those cached and
re-collects ONLY the uncached unsure items. The agent worklist becomes the residue (small), fixing the
speed complaint. Runs inside Genie Code: the script calls the endpoint with ambient workspace creds
(`WorkspaceClient()` no profile); the agent finishes the residue.

Build pieces:
1. `judge_equivalence` skips caching `unsure` as well as `pending`.
2. `apply_transform_checks` resolve-from-source gate keys off a `resolves_from_source` client flag
   (not a model_id string), so agent + cache-only-render + hybrid-endpoint all take that branch and
   produce matching cache keys.
3. `resolve_pending_via_endpoint(pending, cache, query_fn, concurrency)` - ThreadPoolExecutor fan-out,
   caches same/different, leaves unsure uncached, per-item try/except.
4. `make_fmapi_client(profile=None)` -> ambient `WorkspaceClient()` when no profile (for in-workspace).
5. `make_cache_only_client()` - render pass, returns cached or `unsure` on miss, no network; shares the
   collect client's model_id so keys match.
6. `_run_specs(...)` extracted from main so the loop runs twice: collect (agent client) then render
   (cache-only). `--concurrency N` (>1) triggers the parallel path; combine with `--agent` for the
   residue handoff.

The one unverified assumption: ambient endpoint auth inside the Genie Code Python runtime. First run confirms.

## Risks / open questions

1. **Python runtime + deps** in Genie Code — the dependency caveat above. Biggest
   unknown; everything else is mechanical.
2. **Two-run UX.** The loop is script → agent judges → script. Fine for an agent
   (it drives both runs), slightly odd for a human running the CLI. Acceptable; the
   `--profile`/`--ollama` paths still exist for one-shot CLI use.
3. **No verdict validation on the agent's writes.** The agent writes JSON into the
   cache directly; a malformed write would break run 2's `load_cache` (it catches
   ValueError → empty cache → everything pending again, so it self-heals, just loops).
   SKILL.md tells the agent to write valid JSON; `_parse_verdict` is available if we
   want the agent to hand back raw text instead and let the script parse.
4. **Cost/latency.** Judgments now run on Genie Code's model inline, no endpoint
   round-trip or Ollama. Batching all pending items in one agent pass keeps it to one
   extra turn regardless of spec size.
5. **Portability bonus.** Same skill folder loads in Claude Code, Codex, dbt Wizard
   (agentskills.io standard), so this is not Genie-only once built.



