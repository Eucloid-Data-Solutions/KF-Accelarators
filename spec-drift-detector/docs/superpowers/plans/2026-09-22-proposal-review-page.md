# Proposal Review Page Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Emit a self-contained, ranked, filterable HTML review page alongside the drift report, and an `--apply decisions.json` run that turns triage decisions into a corrected spec plus worklists.

**Architecture:** A `ReviewItem` model joins each drift finding to its optional column-shape fix. `build_review_items` produces the list; `rank_review_items` orders it; `write_review_html` emits a single dependency-free page that captures three-way triage into `localStorage` and exports `decisions.json`. A second CLI run, `--apply`, recomputes items, joins decisions by stable `id`, and writes the artifacts, reusing the existing `write_proposed_spec`.

**Tech Stack:** Python 3.12 (stdlib + existing deps: pandas, openpyxl, pyyaml), vanilla HTML/CSS/JS (no framework, no CDN), pytest (assert-based, existing style).

**Spec:** `docs/superpowers/specs/2026-09-22-proposal-review-page-design.md`

## Global Constraints

- Python 3.12; no new pip dependencies (stdlib `hashlib`, `json`, `html` only for the new code).
- The review HTML must be self-contained: inline CSS + vanilla JS, no external `src=`/`href=`.
- Python is the single writer of specs. Do not reimplement spec writing in JS.
- Reuse `propose_spec` and `write_proposed_spec` (commit 3a0eeaf); do not clone them.
- Match the repo's assert-based pytest style in `test_drift_detector.py`; no new frameworks.
- Unreviewed decisions are left alone: absent `id` in `decisions.json` = no change.
- British/Irish spelling in any user-facing copy on the page.

---

## Task 1: ReviewItem model, stable id, and build_review_items

**Files:**
- Modify: `drift_detector.py` (add `ReviewItem` dataclass near the other dataclasses ~line 117; add `_review_id`, `_confidence_of`, `_layer_of`, `build_review_items` near `propose_spec` ~line 958)
- Test: `test_drift_detector.py`

**Interfaces:**
- Consumes: `Drift(kind, column, spec_value, code_value, severity, note)` (line 85), `Proposal(column, proposed_type, change, current, transform)` (line 118).
- Produces:
  - `ReviewItem` dataclass with fields: `id: str`, `kind: str`, `severity: str`, `confidence: str`, `pipelines: str`, `layer: str`, `column: str`, `spec_value: str`, `code_value: str`, `reason: str`, `fix: Optional[Proposal]`.
  - `build_review_items(drift_pairs: list[tuple[Drift, str]], proposals: list[Proposal]) -> list[ReviewItem]` where each pair is `(drift, pipelines_label)`.
  - `_review_id(pipelines, layer, column, kind) -> str` (first 8 chars of a sha1 hex).

- [ ] **Step 1: Write the failing test**

```python
def test_review_id_stable_across_runs():
    a = drift_detector._review_id("all", "Presented", "StockUnitPrice", "TYPE_MISMATCH")
    b = drift_detector._review_id("all", "Presented", "StockUnitPrice", "TYPE_MISMATCH")
    assert a == b and len(a) == 8

def test_build_review_items_attaches_fix_and_keeps_transform_drift():
    drifts = [
        (drift_detector.Drift("TYPE_MISMATCH", "StockUnitPrice", "decimal", "double",
                              "medium", "[Presented] type differs"), "all"),
        (drift_detector.Drift("TRANSFORM_DRIFT", "BlockedStockValue", "spec logic",
                              "f.col('BlockedStocked')*x", "high",
                              "[Integrated] different: typo"), "storagelocation"),
    ]
    proposals = [
        drift_detector.Proposal("StockUnitPrice", "double", "RETYPE", "type `decimal`", ""),
        drift_detector.Proposal("BlockedStockValue", "decimal", "KEEP", "matches", "x"),
    ]
    items = drift_detector.build_review_items(drifts, proposals)
    by_col = {i.column: i for i in items}
    assert by_col["StockUnitPrice"].fix is not None            # column-shape drift joins its fix
    assert by_col["StockUnitPrice"].fix.change == "RETYPE"
    assert by_col["BlockedStockValue"].fix is None             # transform drift survives, no auto-fix
    assert by_col["BlockedStockValue"].confidence == "llm-different"
    assert by_col["StockUnitPrice"].confidence == "deterministic"
    assert by_col["BlockedStockValue"].layer == "Integrated"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k review -v`
Expected: FAIL (`AttributeError: module ... has no attribute '_review_id'` / `build_review_items`).

- [ ] **Step 3: Write minimal implementation**

```python
from typing import Optional

@dataclass
class ReviewItem:
    id: str
    kind: str
    severity: str
    confidence: str          # deterministic | llm-different | llm-unsure
    pipelines: str
    layer: str
    column: str
    spec_value: str
    code_value: str
    reason: str
    fix: Optional[Proposal] = None

_LLM_KINDS = {"TRANSFORM_DRIFT", "JOIN_CONDITION_DRIFT", "TRANSFORM_UNVERIFIED"}

def _review_id(pipelines, layer, column, kind) -> str:
    key = "|".join((pipelines or "", layer or "", column or "", kind or ""))
    return hashlib.sha1(key.encode()).hexdigest()[:8]

def _confidence_of(d) -> str:
    if d.kind not in _LLM_KINDS:
        return "deterministic"
    note = (d.note or "").lower()
    if "unsure" in note or d.kind == "TRANSFORM_UNVERIFIED":
        return "llm-unsure"
    return "llm-different"

def _layer_of(d) -> str:
    m = re.match(r"\s*\[(Presented|View|Integrated)\]", d.note or "")
    return m.group(1) if m else ""

def build_review_items(drift_pairs, proposals) -> list:
    # attach a proposal as a fix only when it is a real change (not KEEP), matched by column (case-insensitive)
    fix_by_col = {p.column.lower(): p for p in proposals if p.change != "KEEP"}
    items = []
    for d, pipelines in drift_pairs:
        layer = _layer_of(d)
        items.append(ReviewItem(
            id=_review_id(pipelines, layer, d.column, d.kind),
            kind=d.kind, severity=d.severity, confidence=_confidence_of(d),
            pipelines=pipelines, layer=layer, column=d.column,
            spec_value=d.spec_value, code_value=d.code_value, reason=d.note or "",
            fix=fix_by_col.get((d.column or "").lower()),
        ))
    return items
```

Note: `hashlib` and `re` are already imported in `drift_detector.py`; confirm and add only if missing.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k review -v`
Expected: PASS (both tests).

- [ ] **Step 5: Commit**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat(review): ReviewItem model + build_review_items join"
```

## Task 2: Ranking (value score + novelty demotion)

**Files:**
- Modify: `drift_detector.py` (add `_KIND_WEIGHT`, `_shape_signature`, `rank_review_items` near `build_review_items`)
- Test: `test_drift_detector.py`

**Interfaces:**
- Consumes: `ReviewItem` from Task 1.
- Produces: `rank_review_items(items: list[ReviewItem]) -> list[ReviewItem]` returning a new list sorted best-first, with novelty demotion applied. Ordering is stable for equal keys (Python sort is stable).

- [ ] **Step 1: Write the failing test**

```python
def _item(kind, col, sev="medium", conf="deterministic", note="[Presented] x"):
    return drift_detector.ReviewItem(
        id=drift_detector._review_id("all", "Presented", col, kind),
        kind=kind, severity=sev, confidence=conf, pipelines="all",
        layer="Presented", column=col, spec_value="", code_value="", reason=note)

def test_transform_drift_outranks_recase():
    ranked = drift_detector.rank_review_items([
        _item("CASE_MISMATCH", "AaA", sev="low"),
        _item("TRANSFORM_DRIFT", "Bbb", sev="high", conf="llm-different"),
    ])
    assert ranked[0].kind == "TRANSFORM_DRIFT"

def test_novelty_demotion_sinks_repeated_shape():
    # four identical-shape MISSING rows + one distinct lower-kind row
    missing = [_item("MISSING_COLUMN", f"Col{i}", note="[Presented] spec column not produced by code")
               for i in range(4)]
    distinct = _item("CASE_MISMATCH", "Zzz", sev="low", note="[Presented] case differs")
    ranked = drift_detector.rank_review_items(missing + [distinct])
    # the 4th identical MISSING must sink below the distinct row
    pos_distinct = next(n for n, i in enumerate(ranked) if i.column == "Zzz")
    pos_fourth_missing = max(n for n, i in enumerate(ranked) if i.kind == "MISSING_COLUMN")
    assert pos_fourth_missing > pos_distinct
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k "rank or novelty or outrank" -v`
Expected: FAIL (`no attribute 'rank_review_items'`).

- [ ] **Step 3: Write minimal implementation**

```python
_KIND_WEIGHT = {
    "TRANSFORM_DRIFT": 0, "JOIN_CONDITION_DRIFT": 0,
    "TYPE_MISMATCH": 1, "RETYPE": 1,
    "TRANSFORM_UNVERIFIED": 2,
    "MISSING_COLUMN": 3, "EXTRA_COLUMN": 3, "ADD": 3, "REMOVE": 3,
    "SOURCE_MISSING": 3, "SOURCE_EXTRA": 3, "JOIN_TYPE_DRIFT": 3, "KEY_DRIFT": 3,
    "CASE_MISMATCH": 5, "RECASE": 5,
}
_SEV_RANK = {"high": 0, "medium": 1, "low": 2}
_CONF_RANK = {"llm-different": 0, "deterministic": 0, "llm-unsure": 1}

def _shape_signature(it) -> tuple:
    # same story = same kind + same root-cause phrasing (reason minus the specific column/values)
    reason = re.sub(r"`[^`]*`", "", it.reason or "")
    return (it.kind, it.layer, reason.strip())

def rank_review_items(items) -> list:
    base = sorted(items, key=lambda it: (
        _KIND_WEIGHT.get(it.kind, 4),
        _SEV_RANK.get(it.severity, 3),
        _CONF_RANK.get(it.confidence, 1),
        it.column,
    ))
    # novelty demotion: after the first 3 of a shape, add a growing penalty so repeats sink
    seen, out = {}, []
    for it in base:
        sig = _shape_signature(it)
        n = seen.get(sig, 0)
        seen[sig] = n + 1
        penalty = max(0, n - 2)          # first 3 unpenalised, then +1 per repeat
        out.append((penalty, it))
    out.sort(key=lambda pi: pi[0])       # stable: preserves base order within equal penalty
    return [it for _, it in out]
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k "rank or novelty or outrank" -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat(review): value-score ranking + order-only novelty demotion"
```

## Task 3: Input fingerprint

**Files:**
- Modify: `drift_detector.py` (add `review_fingerprint`)
- Test: `test_drift_detector.py`

**Interfaces:**
- Produces: `review_fingerprint(items: list[ReviewItem]) -> str` — a sha1 over the sorted `id` set. Stable for the same finding set, changes when findings appear/disappear. Content-based, not mtime-based (per spec: mtime is too blunt).

- [ ] **Step 1: Write the failing test**

```python
def test_fingerprint_stable_and_sensitive():
    a = [_item("MISSING_COLUMN", "X"), _item("TYPE_MISMATCH", "Y")]
    b = [_item("TYPE_MISMATCH", "Y"), _item("MISSING_COLUMN", "X")]   # same set, different order
    c = [_item("MISSING_COLUMN", "X")]                                # a finding removed
    assert drift_detector.review_fingerprint(a) == drift_detector.review_fingerprint(b)
    assert drift_detector.review_fingerprint(a) != drift_detector.review_fingerprint(c)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k fingerprint -v`
Expected: FAIL (`no attribute 'review_fingerprint'`).

- [ ] **Step 3: Write minimal implementation**

```python
def review_fingerprint(items) -> str:
    joined = "|".join(sorted(it.id for it in items))
    return hashlib.sha1(joined.encode()).hexdigest()[:12]
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k fingerprint -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat(review): content-based input fingerprint for stale-apply guard"
```

## Task 4: write_review_html (self-contained triage page)

**Files:**
- Modify: `drift_detector.py` (add `_item_to_dict`, `write_review_html`)
- Test: `test_drift_detector.py`

**Interfaces:**
- Consumes: `ReviewItem` (Task 1), `rank_review_items` (Task 2), `review_fingerprint` (Task 3).
- Produces: `write_review_html(path: str, items: list[ReviewItem], meta: dict) -> None`. `meta` carries `{"spec": <fq>, "generated": <iso8601>}`. Writes one self-contained file.

The front-end JS is exercised manually in a browser; the automated check is a smoke test that the emitted file is self-contained and carries every item. Do not add a JS test framework (ponytail: the smoke test is the one runnable check for this task).

- [ ] **Step 1: Write the failing test**

```python
def test_write_review_html_is_self_contained(tmp_path):
    items = drift_detector.rank_review_items([
        _item("TRANSFORM_DRIFT", "Bbb", sev="high", conf="llm-different"),
        _item("MISSING_COLUMN", "Ccc"),
    ])
    out = tmp_path / "r.review.html"
    drift_detector.write_review_html(str(out), items, {"spec": "s.t", "generated": "2026-09-22T10:00:00"})
    html = out.read_text()
    assert "<html" in html.lower()
    assert 'src="http' not in html and "href=\"http" not in html      # no external refs
    assert "Bbb" in html and "Ccc" in html                            # every item embedded
    assert '"fingerprint"' in html                                    # fingerprint stamped for --apply
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k review_html -v`
Expected: FAIL (`no attribute 'write_review_html'`).

- [ ] **Step 3: Write minimal implementation**

```python
def _item_to_dict(it) -> dict:
    fix = None
    if it.fix is not None:
        fix = {"column": it.fix.column, "type": it.fix.proposed_type,
               "change": it.fix.change, "current": it.fix.current, "transform": it.fix.transform}
    return {"id": it.id, "kind": it.kind, "severity": it.severity, "confidence": it.confidence,
            "pipelines": it.pipelines, "layer": it.layer, "column": it.column,
            "spec": it.spec_value, "code": it.code_value, "reason": it.reason, "fix": fix}

_REVIEW_CSS = """
:root{--bg:#fff;--fg:#1a1a1a;--muted:#666;--line:#e2e2e2;--hi:#c0362c;--med:#b8860b;--low:#888;
--acc:#1f7a3d;--rej:#b23;--def:#5560d0;--focus:#e8f0ff}
*{box-sizing:border-box}body{font:14px/1.4 system-ui,sans-serif;margin:0;color:var(--fg);background:var(--bg)}
header{position:sticky;top:0;background:var(--bg);border-bottom:1px solid var(--line);padding:10px 16px;z-index:5}
.bar{display:flex;gap:12px;align-items:center;flex-wrap:wrap}
.counts{margin-left:auto;font-variant-numeric:tabular-nums}
select,input{font:inherit;padding:4px 6px;border:1px solid var(--line);border-radius:4px}
main{padding:8px 16px;max-width:1100px}
.row{border-bottom:1px solid var(--line);padding:8px 6px}
.row.focus{background:var(--focus)}
.row .line{display:flex;gap:8px;align-items:center;cursor:pointer}
.chip{font-size:11px;padding:1px 6px;border-radius:10px;border:1px solid var(--line);white-space:nowrap}
.sev-high{color:var(--hi);border-color:var(--hi)}.sev-medium{color:var(--med)}.sev-low{color:var(--low)}
.col{font-weight:600}.meta{color:var(--muted);font-size:12px}
.actions{margin-left:auto;display:flex;gap:4px}
button.act{border:1px solid var(--line);background:#fafafa;border-radius:4px;padding:3px 8px;cursor:pointer}
button.act.on-accept{background:var(--acc);color:#fff;border-color:var(--acc)}
button.act.on-reject{background:var(--rej);color:#fff;border-color:var(--rej)}
button.act.on-defer{background:var(--def);color:#fff;border-color:var(--def)}
.detail{display:none;margin:6px 0 2px;padding:8px;background:#fafafa;border:1px solid var(--line);border-radius:4px}
.row.open .detail{display:block}
.detail code{background:#eee;padding:1px 4px;border-radius:3px}
.stopline{margin:14px 0;border-top:2px dashed var(--muted);color:var(--muted);text-align:center;font-size:12px}
.note{margin-top:4px;width:100%}
@media (prefers-color-scheme:dark){:root{--bg:#161616;--fg:#eee;--line:#333;--focus:#22314d}
button.act{background:#222;color:#eee} .detail,.row.open .detail{background:#1e1e1e}}
"""

def write_review_html(path, items, meta) -> None:
    data = {"spec": meta.get("spec", ""), "generated": meta.get("generated", ""),
            "fingerprint": review_fingerprint(items),
            "items": [_item_to_dict(it) for it in items]}
    blob = json.dumps(data).replace("</", "<\\/")   # safe to embed in <script>
    html = _REVIEW_HTML_TEMPLATE.replace("/*CSS*/", _REVIEW_CSS).replace('"__DATA__"', blob)
    with open(path, "w") as f:
        f.write(html)
```

And the template constant (place near the other module-level string constants):

```python
_REVIEW_HTML_TEMPLATE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Drift review</title><style>/*CSS*/</style></head><body>
<header><div class="bar">
  <strong id="spec"></strong>
  <select id="f-kind"><option value="">all kinds</option></select>
  <select id="f-pipe"><option value="">all pipelines</option></select>
  <select id="f-state">
    <option value="">any state</option><option value="undecided">undecided</option>
    <option value="accept">accepted</option><option value="reject">rejected</option><option value="defer">deferred</option>
  </select>
  <input id="f-text" placeholder="filter column…" size="14">
  <span class="counts" id="counts"></span>
  <button id="export">Export decisions</button>
</div></header>
<main id="list"></main>
<script>
const DATA = "__DATA__";
const KEY = "driftreview:" + DATA.fingerprint;
let state = {};
try { state = JSON.parse(localStorage.getItem(KEY) || "{}"); } catch(e){ state = {}; }
let focus = 0;
const $ = s => document.querySelector(s);
document.getElementById("spec").textContent = DATA.spec + "  ·  " + DATA.items.length + " findings";
// populate filter dropdowns
const kinds = [...new Set(DATA.items.map(i=>i.kind))].sort();
const pipes = [...new Set(DATA.items.map(i=>i.pipelines))].sort();
for (const k of kinds){ const o=document.createElement("option"); o.value=o.textContent=k; $("#f-kind").appendChild(o); }
for (const p of pipes){ const o=document.createElement("option"); o.value=o.textContent=p; $("#f-pipe").appendChild(o); }
function save(){ try{ localStorage.setItem(KEY, JSON.stringify(state)); }catch(e){} }
function visible(){
  const fk=$("#f-kind").value, fp=$("#f-pipe").value, fs=$("#f-state").value, ft=$("#f-text").value.toLowerCase();
  return DATA.items.filter(i=>{
    if(fk && i.kind!==fk) return false;
    if(fp && i.pipelines!==fp) return false;
    if(ft && !i.column.toLowerCase().includes(ft)) return false;
    const v=(state[i.id]||{}).verdict||"undecided";
    if(fs && v!==fs) return false;
    return true;
  });
}
function setVerdict(id, verdict){
  const cur=(state[id]||{}).verdict;
  if(cur===verdict){ delete state[id]; } else { state[id]=Object.assign(state[id]||{},{verdict}); }
  save(); render();
}
function setNote(id, note){ state[id]=Object.assign(state[id]||{},{note}); save(); }
function counts(){
  let a=0,r=0,d=0,dec=0;
  for(const k in state){ const v=state[k].verdict; if(v==="accept")a++; else if(v==="reject")r++; else if(v==="defer")d++; if(v)dec++; }
  $("#counts").textContent = dec+" / "+DATA.items.length+" decided · "+a+" acc · "+r+" rej · "+d+" def";
}
function render(){
  const list=$("#list"); list.innerHTML=""; const vis=visible();
  vis.forEach((i,idx)=>{
    if(idx>0 && _demoted(i) && !_demoted(vis[idx-1])){
      const s=document.createElement("div"); s.className="stopline"; s.textContent="— below: cosmetic + repeated shape, safe to stop —"; list.appendChild(s);
    }
    const v=(state[i.id]||{}); const row=document.createElement("div");
    row.className="row"+(idx===focus?" focus":"")+(i._open?" open":"");
    row.innerHTML =
      '<div class="line"><span class="chip">'+i.kind+'</span>'+
      '<span class="chip sev-'+i.severity+'">'+i.severity+'</span>'+
      '<span class="col">'+i.column+'</span>'+
      '<span class="meta">'+i.pipelines+(i.layer?" · "+i.layer:"")+' · '+i.confidence+'</span>'+
      '<span class="actions">'+
        btn("accept","Accept",v.verdict)+btn("reject","Reject",v.verdict)+btn("defer","Defer",v.verdict)+
      '</span></div>'+
      '<div class="detail"><div>spec: <code>'+esc(i.spec)+'</code></div>'+
        '<div>code: <code>'+esc(i.code)+'</code></div>'+
        (i.fix?'<div>fix: '+i.fix.change+' → <code>'+esc(i.fix.transform||i.fix.type)+'</code></div>':'<div>(no mechanical spec fix)</div>')+
        (i.reason?'<div class="meta">'+esc(i.reason)+'</div>':'')+
        '<input class="note" placeholder="note (reject/defer)…" value="'+esc(v.note||"")+'">'+
      '</div>';
    row.querySelector(".line").onclick=e=>{ if(e.target.tagName!=="BUTTON"){ i._open=!i._open; render(); } };
    row.querySelectorAll("button.act").forEach(b=>b.onclick=()=>setVerdict(i.id,b.dataset.v));
    row.querySelector(".note").onchange=e=>setNote(i.id,e.target.value);
    list.appendChild(row);
  });
  counts();
}
function _demoted(i){ return (i.kind==="CASE_MISMATCH"||i.kind==="RECASE"); }
function btn(v,label,cur){ return '<button class="act'+(cur===v?" on-"+v:"")+'" data-v="'+v+'">'+label+'</button>'; }
function esc(s){ return (s||"").replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;"}[c])); }
["f-kind","f-pipe","f-state","f-text"].forEach(id=>$("#"+id).addEventListener("input",()=>{focus=0;render();}));
$("#export").onclick=()=>{
  const decisions={}; for(const k in state){ if(state[k].verdict) decisions[k]={verdict:state[k].verdict, note:state[k].note||undefined}; }
  const out={fingerprint:DATA.fingerprint, spec:DATA.spec, generated:DATA.generated, decisions};
  const blob=new Blob([JSON.stringify(out,null,2)],{type:"application/json"});
  const a=document.createElement("a"); a.href=URL.createObjectURL(blob); a.download="decisions.json"; a.click();
};
document.addEventListener("keydown",e=>{
  if(/INPUT|SELECT/.test(document.activeElement.tagName)) return;
  const vis=visible(); if(!vis.length) return;
  if(e.key==="j"){ focus=Math.min(focus+1,vis.length-1); render(); }
  else if(e.key==="k"){ focus=Math.max(focus-1,0); render(); }
  else if(e.key==="a"){ setVerdict(vis[focus].id,"accept"); }
  else if(e.key==="r"){ setVerdict(vis[focus].id,"reject"); }
  else if(e.key==="d"){ setVerdict(vis[focus].id,"defer"); }
  else if(e.key==="x"){ vis[focus]._open=!vis[focus]._open; render(); }
  else if(e.key==="/"){ e.preventDefault(); $("#f-text").focus(); }
});
render();
</script></body></html>"""
```

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k review_html -v`
Expected: PASS.

Facet coverage: this implements kind, pipeline, decision-state, and free-text column
filters. The spec also lists layer, severity, and source facets; those are the same
`<select>` + filter-predicate pattern and are a trivial follow-on. `# ponytail: three
more facets are copy-paste of the kind facet; add when a reviewer asks.`

- [ ] **Step 5: Manual browser smoke (once)**

Generate a page from a real run and open it: triage a few rows with `j`/`k`/`a`/`r`/`d`, refresh (state persists), Export, confirm `decisions.json` downloads with only decided ids. Not automated.

- [ ] **Step 6: Commit**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat(review): self-contained HTML triage page (ranked, filterable, keyboard)"
```

## Task 5: --apply splitter and worklist writers

**Files:**
- Modify: `drift_detector.py` (add `split_decisions`, `write_reviewed_spec`, `_write_worklist`)
- Test: `test_drift_detector.py`

**Interfaces:**
- Consumes: `ReviewItem` (Task 1), `Proposal` (line 118), decisions dict `{id: {"verdict": str, "note": str}}`.
- Produces:
  - `split_decisions(items, decisions) -> dict` with keys: `apply_fixes: list[ReviewItem]` (accept + has fix), `spec_fixes: list[ReviewItem]` (accept + no fix), `code_bugs: list[ReviewItem]` (reject), `open_questions: list[ReviewItem]` (defer), `decision_by_id: dict[str,str]`, `orphans: list[str]` (decision ids not in items).
  - `write_reviewed_spec(path, items, decision_by_id) -> None` — the code-truth spec with an added Decision column.
  - `_write_worklist(path, title, items, note_by_id) -> None` — a markdown table for spec-fixes / code-bugs / open-questions, with the reviewer's note per row.

**Design note (first pass, ponytail):** the corrected spec is the full code-truth column set annotated with each column's decision (applied / rejected / deferred / unreviewed), not a mechanically reverted hybrid. True hybrid reconstruction needs structured original-spec values the `Proposal` does not carry; deferred to a harden pass. `# ponytail: annotate decisions, not hybrid-revert; add structured spec_name/spec_type to Proposal when hybrid output is needed.`

- [ ] **Step 1: Write the failing test**

```python
def test_split_decisions_buckets_each_verdict_and_flags_orphans():
    fix = drift_detector.Proposal("Col", "int", "RETYPE", "type `str`", "")
    it_fix   = drift_detector.ReviewItem("id1","TYPE_MISMATCH","med","deterministic","all","Presented","Col","str","int","",fix)
    it_tx    = drift_detector.ReviewItem("id2","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","B","s","c","diff",None)
    it_bug   = drift_detector.ReviewItem("id3","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","D","s","c","diff",None)
    it_defer = drift_detector.ReviewItem("id4","JOIN_CONDITION_DRIFT","med","llm-unsure","p1","","J","s","c","?",None)
    items = [it_fix, it_tx, it_bug, it_defer]
    decisions = {"id1":{"verdict":"accept"}, "id2":{"verdict":"accept"},
                 "id3":{"verdict":"reject","note":"typo"}, "id4":{"verdict":"defer"},
                 "id9":{"verdict":"accept"}}          # orphan
    r = drift_detector.split_decisions(items, decisions)
    assert [i.id for i in r["apply_fixes"]] == ["id1"]
    assert [i.id for i in r["spec_fixes"]] == ["id2"]     # accepted but no mechanical fix
    assert [i.id for i in r["code_bugs"]] == ["id3"]
    assert [i.id for i in r["open_questions"]] == ["id4"]
    assert r["orphans"] == ["id9"]

def test_write_reviewed_spec_marks_decisions(tmp_path):
    import openpyxl
    fix = drift_detector.Proposal("Col", "int", "RETYPE", "type `str`", "")
    it  = drift_detector.ReviewItem("id1","TYPE_MISMATCH","med","deterministic","all","Presented","Col","str","int","",fix)
    out = tmp_path / "reviewed.proposed.xlsx"
    drift_detector.write_reviewed_spec(str(out), [it], {"id1":"accept"})
    wb = openpyxl.load_workbook(out); ws = wb.active
    headers = [c.value for c in ws[1]]
    assert "Decision" in headers
    row2 = {h: c.value for h, c in zip(headers, ws[2])}
    assert row2["Decision"] == "accept" and row2["Column"] == "Col"
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k "split_decisions or reviewed_spec" -v`
Expected: FAIL (`no attribute 'split_decisions'`).

- [ ] **Step 3: Write minimal implementation**

```python
def split_decisions(items, decisions) -> dict:
    by_id = {it.id: it for it in items}
    apply_fixes, spec_fixes, code_bugs, open_questions = [], [], [], []
    decision_by_id = {}
    for iid, d in decisions.items():
        v = d.get("verdict")
        if not v:
            continue
        decision_by_id[iid] = v
        it = by_id.get(iid)
        if it is None:
            continue
        if v == "accept":
            (apply_fixes if it.fix is not None else spec_fixes).append(it)
        elif v == "reject":
            code_bugs.append(it)
        elif v == "defer":
            open_questions.append(it)
    orphans = [iid for iid in decisions if iid not in by_id and decisions[iid].get("verdict")]
    return {"apply_fixes": apply_fixes, "spec_fixes": spec_fixes, "code_bugs": code_bugs,
            "open_questions": open_questions, "decision_by_id": decision_by_id, "orphans": orphans}

_REVIEWED_COLUMNS = _PROPOSAL_COLUMNS + ["Decision"]

def write_reviewed_spec(path, items, decision_by_id) -> None:
    from openpyxl import Workbook
    from openpyxl.styles import Font
    wb = Workbook(); ws = wb.active; ws.title = "Reviewed Spec"
    ws.append(_REVIEWED_COLUMNS)
    for c in ws[1]:
        c.font = Font(bold=True)
    for it in items:
        p = it.fix
        ws.append([it.pipelines, it.column, (p.proposed_type if p else ""),
                   (p.change if p else it.kind), (p.current if p else it.reason),
                   (p.transform if p else it.code_value),
                   decision_by_id.get(it.id, "unreviewed")])
    ws.freeze_panes = "A2"
    wb.save(path)

def _write_worklist(path, title, items, note_by_id) -> None:
    lines = [f"# {title}", "", f"{len(items)} item(s).", "",
             "| Column | Pipelines | Code | Spec | Note |", "|---|---|---|---|---|"]
    for it in items:
        lines.append(f"| {it.column} | {it.pipelines} | {_md(it.code_value)} | "
                     f"{_md(it.spec_value)} | {_md(note_by_id.get(it.id, ''))} |")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
```

Note: `write_reviewed_spec` takes the full ranked `items` list so unreviewed columns still appear (marked "unreviewed"), honouring "unreviewed = left alone".

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k "split_decisions or reviewed_spec" -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat(review): decision splitter + reviewed-spec and worklist writers"
```

## Task 6: CLI wiring (--apply flag, auto-emit review page)

**Files:**
- Modify: `drift_detector.py` (`main`: accumulate `all_items`; add `--apply`; emit review page on `--out`; add `run_apply`)
- Test: `test_drift_detector.py`

**Interfaces:**
- Consumes: `build_review_items`, `rank_review_items`, `write_review_html` (Tasks 1-4), `split_decisions`, `write_reviewed_spec`, `_write_worklist` (Task 5).
- Produces:
  - `run_apply(items, decisions, out_stem) -> str` — writes `<out_stem>.proposed.xlsx` (reviewed spec), `<out_stem>.spec-fixes.md`, `<out_stem>.code-bugs.md`, `<out_stem>.open-questions.md`, and returns the tally string.
  - CLI: `--apply <decisions.json>`; the review page is emitted as `<out_stem>.review.html` whenever `--out` is given.

**Wiring `main` (integration glue, verified by manual smoke):**
- Add `all_items = []` alongside `all_rows`/`all_proposals`. In both the dimension branch (after `props = propose_spec(view, …)`) and the bronze branch (after `props = propose_spec(spec, code)`), accumulate:
  - dimension: `pairs = [(d, "all" if set(b)==all_set else ", ".join(b)) for d, b in grouped]`
  - bronze: `pairs = [(d, code.name if code else "") for d in drifts]`
  - then `all_items += build_review_items(pairs, props)`.
- After the loop, `all_items = rank_review_items(all_items)`.
- Add arg: `ap.add_argument("--apply", default=None, help="apply a decisions.json from the review page")`.
- Derive `out_stem` from `--out` by stripping a known report suffix: `re.sub(r"\.(md|xlsx)$", "", args.out)`.
- If `args.apply`: load `decisions = json.load(open(args.apply))["decisions"]`; warn if `json.load(...)["fingerprint"] != review_fingerprint(all_items)` naming the count of orphans; `print(run_apply(all_items, decisions, out_stem))`; `return 0` (skip normal report writing).
- Else if `args.out`: after writing md/xlsx as today, also `write_review_html(out_stem + ".review.html", all_items, {"spec": ", ".join(n for n,_ in roll), "generated": datetime.datetime.now().isoformat(timespec="seconds")})` and `print(f"wrote {out_stem}.review.html ({len(all_items)} finding(s))")`.

- [ ] **Step 1: Write the failing test**

```python
def test_run_apply_writes_all_artifacts_and_tally(tmp_path):
    fix = drift_detector.Proposal("Col", "int", "RETYPE", "type `str`", "")
    items = [
        drift_detector.ReviewItem("id1","TYPE_MISMATCH","med","deterministic","all","Presented","Col","str","int","",fix),
        drift_detector.ReviewItem("id2","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","B","s","c","diff",None),
        drift_detector.ReviewItem("id3","TRANSFORM_DRIFT","high","llm-different","p1","Integrated","D","s","c","diff",None),
        drift_detector.ReviewItem("id4","JOIN_CONDITION_DRIFT","med","llm-unsure","p1","","J","s","c","?",None),
        drift_detector.ReviewItem("id5","MISSING_COLUMN","low","deterministic","all","Presented","E","x","","",None),  # unreviewed
    ]
    decisions = {"id1":{"verdict":"accept"}, "id2":{"verdict":"accept"},
                 "id3":{"verdict":"reject","note":"typo"}, "id4":{"verdict":"defer","note":"check keys"}}
    stem = str(tmp_path / "reviewed")
    tally = drift_detector.run_apply(items, decisions, stem)
    import os
    assert os.path.exists(stem + ".proposed.xlsx")
    assert os.path.exists(stem + ".spec-fixes.md")
    assert os.path.exists(stem + ".code-bugs.md")
    assert os.path.exists(stem + ".open-questions.md")
    assert "spec-applied 1" in tally and "spec-fixes 1" in tally
    assert "code-bugs 1" in tally and "open-questions 1" in tally
    assert "unreviewed 1" in tally
    # the reject note reaches the code-bugs worklist
    assert "typo" in open(stem + ".code-bugs.md").read()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k run_apply -v`
Expected: FAIL (`no attribute 'run_apply'`).

- [ ] **Step 3: Write minimal implementation**

```python
def run_apply(items, decisions, out_stem) -> str:
    r = split_decisions(items, decisions)
    note_by_id = {iid: d.get("note", "") for iid, d in decisions.items()}
    write_reviewed_spec(out_stem + ".proposed.xlsx", items, r["decision_by_id"])
    _write_worklist(out_stem + ".spec-fixes.md", "Spec fixes needed (manual)", r["spec_fixes"], note_by_id)
    _write_worklist(out_stem + ".code-bugs.md", "Code bugs to raise", r["code_bugs"], note_by_id)
    _write_worklist(out_stem + ".open-questions.md", "Open questions", r["open_questions"], note_by_id)
    reviewed = len(r["decision_by_id"])
    unreviewed = len(items) - sum(1 for it in items if it.id in r["decision_by_id"])
    tally = (f"spec-applied {len(r['apply_fixes'])}, spec-fixes {len(r['spec_fixes'])}, "
             f"code-bugs {len(r['code_bugs'])}, open-questions {len(r['open_questions'])}, "
             f"unreviewed {unreviewed} (left as-is)")
    if r["orphans"]:
        tally += f"\nwarning: {len(r['orphans'])} decision(s) no longer match any finding (ignored): {', '.join(r['orphans'])}"
    return tally
```

Then wire `main` per the "Wiring `main`" notes above.

- [ ] **Step 4: Run test to verify it passes**

Run: `.venv/bin/python -m pytest test_drift_detector.py -k run_apply -v`
Expected: PASS.

- [ ] **Step 5: Full suite + real end-to-end**

Run: `.venv/bin/python -m pytest test_drift_detector.py -q` (all green, including the pre-existing 71).
Then a real round-trip:
```bash
.venv/bin/python drift_detector.py "<a real spec>.xlsx" --repo /Users/eoin/git/kingfisher --out /tmp/r.md
# open /tmp/r.review.html, triage, Export decisions.json to /tmp
.venv/bin/python drift_detector.py "<same spec>.xlsx" --repo /Users/eoin/git/kingfisher --apply /tmp/decisions.json --out /tmp/r.md
ls /tmp/r.proposed.xlsx /tmp/r.spec-fixes.md /tmp/r.code-bugs.md /tmp/r.open-questions.md
```

- [ ] **Step 6: Commit**

```bash
git add drift_detector.py test_drift_detector.py
git commit -m "feat(review): wire --apply + auto-emit review page from --out"
```
