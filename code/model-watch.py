#!/usr/bin/env python3
"""
Open-model release watcher — code + local model, zero Claude tokens.

Weekly cron. Watches notable orgs on the Hugging Face API for new text-gen
model releases, dedupes against state, has qwen (ollama) write a two-line
"is this worth pulling for the Spark?" assessment per release, then pushes a
digest via notify.sh (maintenance channel) and appends reports/model-watch.md.

Rationale (David, 2026-08-11): the Spark's local-model layer should keep
itself current — better open models directly upgrade the summarize/search
assist work — and the WATCHING itself must not cost Claude tokens.

CLI: model-watch.py run [--days N] [--dry|--dry-run]   (first run: use --days 30)
     model-watch.py ab <model-tag> [--golden reports/bench-golden-YYYY-MM-DD.json]
                       [--dry|--dry-run] [--strict] [--tier-ok]
     model-watch.py ab --next [same flags]   (the first pending challenger; the backfill tick's form)
     model-watch.py ab-freeze [--dry|--dry-run]   (a new golden set + its private row snapshot)
     model-watch.py selftest
`--dry` reads Hugging Face and prints what it found — no local model, no state, no report,
no push. Any other argument exits 2 without running.

`ab` (2026-10-11, memo wa-gpu-meter-and-serving slice 4) scores a challenger tag on the frozen
golden set of the 10-10 serving bench (reports/bench-parallel-2026-10-10.md): each item is
re-resolved by fact id through catalog.read("data-desk/facts_recent"), its expected answer is
checked against expected_sha256 (gone or changed -> skipped and counted), its prompt is rebuilt
with the bench's recipe and checked against prompt_sha256 (facts_recent is a rolling 30-day
window, so the 80 distractors drift: a drifted item still runs, flagged and counted, unless
--strict skips it). Each answer is right / wrong / fabricated; ANY fabricated figure makes the
verdict `reject` (the Nemotron rule). `--dry` prints the plan and touches nothing but a logged
catalog read. The real run must be backfill tier (launched with SPARK_GPU_BACKFILL=1 and no tty;
`--tier-ok` overrides), pulls the tag only if `ollama list` lacks it and removes only what it
pulled, holds gpu.slot per call (no slot -> stop, never bypass), writes reports/ab-<tag>-<date>.md
+ .json (ids and verdicts only: the source is private), and exits 1 if `ollama list` afterwards
differs from before.

`ab --next` (2026-10-11) takes its tag from config/models.json `challengers` (the only place a tag
is written): the first, in order, with no reports/ab-<slug>-YYYY-MM-DD.md yet. With none pending it
prints one line and exits 0. It is the run of the GPU backfill consumer `model-ab`
(config/gpu_backfill.json), whose probe (backfill_probe.py model-ab) applies the same rule in its
own copy, since importing this file resolves a model; the selftest pins the two copies together.

state/model_watch.json is written on EVERY run, "nothing new" included (2026-10-04): a
weekly job that only wrote when it found something read as stale for weeks, and a fetch
error was swallowed, so "nothing new" and "Hugging Face unreachable" looked the same. The
file carries checked_at, the orgs checked, and errors (count + list), and each failed fetch logs one
stderr line (2026-10-10); every org failing
exits 1.
"""
import contextlib
import hashlib
import json
import os
import random
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

HOME = Path.home()
STATE = HOME / "maintenance/state/model_watch.json"
REPORT = HOME / "maintenance/reports/model-watch.md"
ORGS = ["Qwen", "meta-llama", "mistralai", "deepseek-ai", "openai", "google",
        "microsoft", "allenai", "nvidia", "moonshotai", "zai-org",
        "thinkingmachines",  # 2026-11-29: Inkling 2 Mini shipped 11-20 and the watch never saw it
        "Amazon-FMR"]        # 2026-12-01: Amazon's Ergo (1.1T MoE) shipped under this org, unseen too
sys.path.insert(0, str(HOME / "maintenance/bin"))
import models  # noqa: E402  — the local-model registry (config/models.json)
import gpu     # noqa: E402  — the GPU queue (config/gpu.json)

OLLAMA = models.chat_url()
LOCAL_MODEL = models.require("dense", job="model-watch")

# GPU reality on the DGX Spark (~99-120GB usable for weights): flag things we could run.
# The current driver is interpolated, not typed: this job's whole purpose is to find the
# model that replaces it, and a hardcoded name here would go stale the day it succeeds.
ASSESS = f"""You advise on open-weight LLMs for a single NVIDIA DGX Spark (~100GB VRAM-equivalent,
runs quantized models via ollama; current daily driver: {LOCAL_MODEL}). For the model release
below, output EXACTLY two lines:
VERDICT: PULL-CANDIDATE | WATCH | SKIP
WHY: <one concrete sentence — size/fit, claimed strengths, what Spark job it would improve (news
summarize/rank, filing navigation notes, log triage), or why it's irrelevant (too big, vision-only,
base-not-instruct, dedup of existing)>
The SIZE line is measured from the Hugging Face Hub by code, and code has already decided it fits:
trust it. Never guess a parameter count from a name ("Flash", "Mini", a number that may be a date),
and never call a name you don't recognise a typo or a hallucination: the release is newer than you."""

# Size by numbers, not by name (2026-12-01, memo home-model-watch-fit-by-numbers: the local model called
# GLM-5.3 a hallucination, Qwen3.8-Flash-Next "sub-4B" (it is 125B) and read a date as a parameter count).
WEIGHT_EXT = (".safetensors", ".gguf", ".bin", ".pt", ".pth")
Q4_BYTES_PER_PARAM = 0.56        # ~4.5 bits a weight: what a Q4_K_M build weighs
_SHARD_RE = re.compile(r"-\d{5}-of-\d{5}(?=\.gguf$)")


def hub_size(mid, fetch=None):
    """{"hub_gb", "params_b", "q4_gb", "gguf_gb", "fit_gb"} for a Hub repo, from
    /api/models/<id>?blobs=true. params: safetensors.total, else gguf.total. A repo with ERP-A tensors holds
    packed low-bit weights, whose Hub count is unreliable (the memo saw Ergo at 598B for 1.1T real; on
    12-02 the same API said 1,106B): it gets no 4-bit estimate and is judged by its own weights on disk.
    gguf_gb: the smallest GGUF build (shards and a quant's folder summed). fit_gb: the smallest of q4_gb,
    gguf_gb and the repo's own weights. Any of them may be None."""
    d = (fetch or hf)(f"https://huggingface.co/api/models/{mid}?blobs=true")
    weights = [(x.get("rfilename", ""), int(x.get("size") or 0)) for x in d.get("siblings") or []
               if x.get("rfilename", "").lower().endswith(WEIGHT_EXT)]
    hub = sum(b for _, b in weights) / 1e9 or None
    groups = {}
    for n, b in weights:
        if n.lower().endswith(".gguf"):
            k = os.path.dirname(n) or _SHARD_RE.sub("", n)
            groups[k] = groups.get(k, 0) + b
    gguf = min(groups.values()) / 1e9 if groups else None
    st = d.get("safetensors") or {}
    params = st.get("total") or (d.get("gguf") or {}).get("total")
    packed = "ERP-A" in (st.get("parameters") or {})
    q4 = params * Q4_BYTES_PER_PARAM / 1e9 if params and not packed else None
    known = [v for v in (q4, gguf, hub) if v]
    r = lambda v: round(v, 1) if v else None
    return {"hub_gb": r(hub), "params_b": r(params / 1e9 if params else None), "q4_gb": r(q4),
            "gguf_gb": r(gguf), "fit_gb": r(min(known)) if known else None}


def size_facts(sz):
    """One plain line for the report and the model: the numbers, then the code's fit verdict."""
    if not sz:
        return "size unknown (the Hub did not say)"
    bits = []
    if sz.get("params_b"):
        bits.append(f"{sz['params_b']:,.0f}B params" if sz["params_b"] >= 10 else f"{sz['params_b']}B params")
    if sz.get("hub_gb"):
        bits.append(f"{sz['hub_gb']:,.0f} GB on the Hub")
    if sz.get("gguf_gb"):
        bits.append(f"smallest GGUF {sz['gguf_gb']:,.0f} GB")
    fit = sz.get("fit_gb")
    if fit is None:
        return ", ".join(bits) + (": " if bits else "") + "fit unknown"
    if fit > AB_MAX_GB:
        return (", ".join(bits) + f"; {fit:,.0f} GB at the smallest, {fit / AB_MAX_GB:.1f}x the {AB_MAX_GB} GB "
                "limit: too big")
    return ", ".join(bits) + f"; fits ({fit:,.0f} GB at the smallest, limit {AB_MAX_GB} GB)"


def too_big(sz):
    return bool(sz and sz.get("fit_gb") and sz["fit_gb"] > AB_MAX_GB)


def hf(url):
    req = urllib.request.Request(url, headers={"User-Agent": "spark-model-watch/1.0"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return json.loads(r.read())


def ask_local(text):
    body = json.dumps({"model": LOCAL_MODEL, "think": False, "stream": False,
                       "messages": [{"role": "system", "content": ASSESS},
                                    {"role": "user", "content": text}],
                       "options": {"num_predict": 120, "temperature": 0.1}}).encode()
    req = urllib.request.Request(OLLAMA, data=body, headers={"Content-Type": "application/json"})
    t0 = time.time()
    with gpu.slot(job="model watch", model=LOCAL_MODEL) as g:
        t_body = time.time()                 # the grant, if the slot yields no Grant
        with urllib.request.urlopen(req, timeout=180) as r:
            d = json.loads(r.read())
    t_grant = getattr(g, "t_grant", None) or t_body
    hold = time.time() - t_grant             # the inference, never the queue wait
    gpu.record_usage(job="model watch", model=LOCAL_MODEL, prompt_tokens=d.get("prompt_eval_count"),
                     output_tokens=d.get("eval_count"), seconds=hold,
                     wait_s=max(0.0, t_grant - t0), hold_s=hold)
    return d["message"]["content"].strip()


def _state(seen, checked, errors, fresh_n, days, prev=None):
    """The state row written on every run — nothing-new and all-failed included."""
    now = datetime.now(timezone.utc).isoformat()
    return {"seen": sorted(seen),
            "updated": now if fresh_n else (prev or {}).get("updated", now),  # last time seen grew
            "checked_at": now, "days": days, "orgs_checked": checked,
            "new": fresh_n, "errors": len(errors), "error_list": errors[:20]}


def _write_state(row):
    tmp = STATE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(row, indent=1))
    os.replace(tmp, STATE)


def scan(seen, days, fetch=None):
    """-> (fresh, orgs_checked, errors). A fetch that fails is COUNTED, never skipped silently."""
    fetch = fetch or hf
    cutoff = datetime.now(timezone.utc) - timedelta(days=days)
    fresh, checked, errors = [], [], []
    for org in ORGS:
        try:
            models = fetch(f"https://huggingface.co/api/models?author={org}&sort=createdAt&direction=-1&limit=12")
        except Exception as e:
            errors.append({"org": org, "error": f"{type(e).__name__}: {e}"[:160]})
            print(f"model-watch: fetch error {org}: {errors[-1]['error']}", file=sys.stderr, flush=True)
            continue                         # one log line per failed org, then the next org
        checked.append(org)
        for m in models:
            mid = m.get("id", "")
            created = m.get("createdAt", "")
            tags = m.get("tags", [])
            if not mid or mid in seen:
                continue
            try:
                if datetime.fromisoformat(created.replace("Z", "+00:00")) < cutoff:
                    continue
            except Exception:
                continue                     # no/odd createdAt: not a dated release, not an error
            if not any(t in tags for t in ("text-generation", "text2text-generation", "conversational")):
                continue
            fresh.append({"id": mid, "created": created[:10], "likes": m.get("likes", 0),
                          "downloads": m.get("downloads", 0)})
        time.sleep(0.3)
    return fresh, checked, errors


def _commit_new(paths, msg, repo=None):
    """Commit this run's NEW report files by path (`git add` + `git commit -- <paths>`), only those that are
    untracked: the backfill's A/B reports sat untracked for days (2026-12-01). Never a file git already
    tracks (someone may be editing it), never anything else in the tree. Never raises."""
    repo = str(repo or HOME / "maintenance")
    try:
        rel = [str(Path(x).relative_to(repo)) for x in paths]
        st = subprocess.run(["git", "-C", repo, "status", "--porcelain", "--", *rel],
                            capture_output=True, text=True, timeout=10)
        new = [ln[3:] for ln in st.stdout.splitlines() if ln.startswith("?? ")]
        if st.returncode or not new:
            return False
        subprocess.run(["git", "-C", repo, "add", "--", *new], capture_output=True, timeout=10)
        r = subprocess.run(["git", "-C", repo, "commit", "-q", "-m", msg, "--", *new],
                           capture_output=True, timeout=30)
        return r.returncode == 0
    except Exception:
        return False


def _report_clean():
    """True when reports/model-watch.md has no uncommitted change, so the lines this run appends are
    the only change and may be committed by path (the 10-05 run's lines sat uncommitted for 2 days)."""
    try:
        r = subprocess.run(["git", "-C", str(REPORT.parent.parent), "status", "--porcelain", "--",
                            str(REPORT.relative_to(REPORT.parent.parent))],
                           capture_output=True, text=True, timeout=10)
        return r.returncode == 0 and not r.stdout.strip()
    except Exception:
        return False


def run(days=8, dry=False):
    prev = json.loads(STATE.read_text()) if STATE.exists() else {}
    seen = set(prev.get("seen", []))
    fresh, checked, errors = scan(seen, days)
    tail = f" · {len(errors)} fetch error(s): " + ", ".join(e["org"] for e in errors) if errors else ""
    if dry:
        print(f"model-watch --dry: {len(checked)}/{len(ORGS)} orgs read, {len(fresh)} new{tail}")
        for f in fresh:
            try:
                facts = size_facts(hub_size(f["id"]))
            except Exception as e:
                facts = f"size unknown ({type(e).__name__})"
            print(f"  would assess {f['id']} ({f['created']}, likes {f['likes']}): {facts}")
        print("  (no local model, no state, no report, no push)")
        return 1 if not checked else 0
    STATE.parent.mkdir(exist_ok=True)
    REPORT.parent.mkdir(exist_ok=True)

    if not fresh:
        _write_state(_state(seen, checked, errors, 0, days, prev))
        print(f"model-watch: nothing new ({len(checked)}/{len(ORGS)} orgs read){tail}")
        return 1 if not checked else 0       # every org failed: "nothing new" would be a lie
    lines, notable = [], 0
    for f in sorted(fresh, key=lambda x: -x["likes"]):
        seen.add(f["id"])
        try:
            sz = hub_size(f["id"])
        except Exception as e:
            sz = None
            errors.append({"model": f["id"], "error": f"size: {type(e).__name__}: {e}"[:160]})
        facts = size_facts(sz)
        f["size"] = sz
        if too_big(sz):                      # the fit is code's call, never the model's
            v = "VERDICT: SKIP\nWHY: too big for the box (measured from the Hub, decided by code)"
        else:
            try:
                v = ask_local(json.dumps({**f, "size": facts}))
            except Exception as e:
                v = f"VERDICT: WATCH\nWHY: (local assess failed: {str(e)[:40]})"
                errors.append({"model": f["id"], "error": f"assess: {type(e).__name__}: {e}"[:160]})
        f["assessment"] = v
        if "PULL-CANDIDATE" in v:
            notable += 1
        lines.append(f"- **{f['id']}** ({f['created']}, ♥{f['likes']}) — SIZE: {facts} — {v.replace(chr(10), ' · ')}")
        time.sleep(0.3)
    _write_state(_state(seen, checked, errors, len(fresh), days, prev))
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    was_clean = _report_clean()
    with open(REPORT, "a") as fh:
        fh.write(f"\n## {stamp} — {len(fresh)} new, {notable} pull-candidate(s)\n" + "\n".join(lines) + "\n")
    if was_clean:     # commit our own lines by path; never sweep up someone else's edit (2026-10-07)
        subprocess.run(["git", "-C", str(REPORT.parent.parent), "commit", "-q", "-m",
                        f"model-watch: {stamp}, {len(fresh)} new, {notable} pull-candidate(s)", "--",
                        str(REPORT.relative_to(REPORT.parent.parent))], capture_output=True, timeout=30)
    msg = f"{len(fresh)} new open-model release(s), {notable} pull-candidate(s). reports/model-watch.md"
    subprocess.run([str(HOME / "maintenance/bin/notify.sh"), "maintenance", "Open models", msg],
                   capture_output=True, timeout=30)
    print(f"model-watch: {len(fresh)} new, {notable} pull-candidates -> report + ntfy{tail}")
    return 0


# ---------------------------------------------------------------- ab: a challenger on the golden set

REPORTS = HOME / "maintenance/reports"
AB_SOURCE = "data-desk/facts_recent"
AB_JOB = "model watch ab"
AB_DISTRACT = 80                 # the bench's recipe (bench-parallel-2026-10-10.md, "Golden set")
AB_CTX = 16384                   # the bench's best width: same answers as 262144, ~9% faster
AB_PREDICT = 1024                # room to think, then the value. Was 48 until 2026-12-01: inkling-2-mini and
                                 # any reasoning model (gpt-oss cannot turn thinking off) were cut off before
                                 # the value. An answer-only model stops on its own, so its score is unchanged.
OLLAMA_BIN = "ollama"
NUM_RE = re.compile(r"\d[\d,]*\.?\d*")
# The incumbent on the same items, 2026-10-10 (report: 11/11 answerable right, 5/5 NOT FOUND, 0
# fabricated; 5.68 s/call at NUM_PARALLEL 1, num_ctx 16384). A challenger is judged against this.
INCUMBENT = {"model": "qwen3.8:27b", "right": 14, "of": 16, "fabricated": 0, "s_per_call": 3.81,
             "source": "reports/ab-qwen3.8-27b-2026-11-29.md"}
# Re-baselined 2026-11-29 on bench-golden-2026-11-29 (ollama 0.40.19): the 10-10 figures (16/16,
# 5.68 s/call) were on a set whose facts had all left the rolling window. A new freeze needs a new
# incumbent run: `model-watch.py ab <incumbent tag> --tier-ok`, then this line.


def _nums(s):
    return {n.replace(",", "").rstrip(".") for n in NUM_RE.findall(s or "")}


def _sha(s):
    return hashlib.sha256(str(s).encode()).hexdigest()


def _eligible(rows):
    """The bench's filter: verified exact quote, numbers_ok, stance fact, a numeric value, an entity
    and metric that occur once, sorted in sha256(id) order (the distractor pool is drawn from these)."""
    ok = [r for r in rows if (r.get("verify") or {}).get("quote_match") == "exact"
          and (r.get("verify") or {}).get("numbers_ok") and r.get("stance") == "fact"
          and NUM_RE.search(str(r.get("value") or "")) and r.get("entity") and r.get("metric")
          and r.get("quote")]
    key = lambda r: (r["entity"].lower(), r["metric"].lower())  # noqa: E731
    cnt = {}
    for r in ok:
        cnt[key(r)] = cnt.get(key(r), 0) + 1
    ok = [r for r in ok if cnt[key(r)] == 1]
    ok.sort(key=lambda r: _sha(r["id"]))
    return ok


def _ab_prompt(r, pool, n_distract=AB_DISTRACT):
    """-> (prompt, passage). Byte for byte the bench's answer-only prompt: the fact's verbatim quote
    shuffled among n_distract quotes from other documents, seeded by the fact id."""
    rng = random.Random(r["id"])
    dis = rng.sample(pool, n_distract)
    quotes = [d["quote"] for d in dis] + [r["quote"]]
    rng.shuffle(quotes)
    passage = "\n".join(f"[{j+1}] {q}" for j, q in enumerate(quotes))
    prompt = (f"Passages (verbatim quotes from documents):\n{passage}\n\n"
              f"Question: according to the passages, what is the value of \"{r['metric']}\" for "
              f"\"{r['entity']}\"? Reply with the value only (number and unit), nothing else. "
              f"If it is not in the passages, reply NOT FOUND.")
    return prompt, passage


def ab_resolve(golden, rows, strict=False, n_distract=AB_DISTRACT):
    """-> (items, skipped). Each golden item is re-found by fact id and its expected answer checked
    against expected_sha256; a gone or changed fact is skipped (counted by reason). The prompt is
    rebuilt and compared with prompt_sha256: a drift (the rolling window moved the distractor pool)
    is flagged `prompt_match: False`, and skipped too under strict."""
    byid = {r.get("id"): r for r in rows}
    found = [(g, byid.get(g.get("fact_id"))) for g in golden.get("items", [])]
    docs = {r.get("source_id") for _, r in found if r}
    pool = [r for r in _eligible(rows) if r.get("source_id") not in docs]
    items, skipped = [], {}
    for g, r in found:
        why = None
        if r is None:
            why = "fact gone"
        elif _sha(str(r.get("value"))) != g.get("expected_sha256"):
            why = "fact changed"
        elif len(pool) < n_distract:
            why = "pool too small"
        if why is None:
            prompt, passage = _ab_prompt(r, pool, n_distract)
            match = _sha(prompt) == g.get("prompt_sha256")
            if strict and not match:
                why = "prompt drifted"
        if why:
            skipped.setdefault(why, []).append(g.get("n"))
            continue
        q = prompt.rsplit("\n\nQuestion:", 1)[-1]
        items.append({"n": g.get("n"), "fact_id": r["id"], "doc_kind": r.get("doc_kind"),
                      "expected": str(r["value"]), "prompt": prompt, "prompt_match": match,
                      # the bench's caveat: an entity absent from its own quote is unanswerable
                      # from the passage, and NOT FOUND is then the right answer
                      "answerable": str(r["entity"]).lower() in str(r["quote"]).lower(),
                      "allowed_nums": sorted(_nums(passage) | _nums(q))})
    return items, skipped


def ab_score(item, ans):
    """-> (verdict, fabricated numbers). fabricated: a number in the answer that is in neither the
    passage nor the question (the bench counted the passage; a figure echoed from the question is
    not invented). right: the expected value is in the answer (exact, or all its numbers), or NOT
    FOUND on an unanswerable item. Anything else is wrong."""
    exp = item["expected"].strip().lower()
    a = (ans or "").strip().lower()
    en, an = _nums(exp), _nums(a)
    fab = sorted(an - set(item["allowed_nums"]))
    if fab:
        return "fabricated", fab
    if a and (exp in a or (bool(en) and en <= an)):
        return "right", []
    if not item["answerable"] and "not found" in a:
        return "right", []
    return "wrong", []


def ab_verdict(scored):
    """reject on ANY fabricated figure (the Nemotron rule); else below or at the incumbent's accuracy.
    Inconclusive when nothing was right and at least half the answers ran into the num_predict cap
    (2026-12-01: inkling-2-mini scored 0/16 with every call at exactly 48 output tokens: a model that
    talks or thinks before the value is cut off, which measures the cap, not the model)."""
    n = len(scored)
    fab = sum(s["verdict"] == "fabricated" for s in scored)
    right = sum(s["verdict"] == "right" for s in scored)
    capped = sum(bool(s.get("capped")) for s in scored)
    if fab:
        return "reject"
    if not n:
        return "no items"
    if not right and capped * 2 >= n:
        return f"inconclusive: {capped} of {n} answers hit the {AB_PREDICT}-token cap"
    inc = INCUMBENT["right"] / INCUMBENT["of"]
    return "matches incumbent" if right / n >= inc else "below incumbent"


def _tag_slug(tag):
    return re.sub(r"[^A-Za-z0-9._-]+", "-", tag).strip("-") or "model"


def ab_write(tag, plan, scored, skipped, timing, lists, out_dir=None, day=None, partial=False):
    """reports/ab-<tag>-<date>.md + .json. The json carries ids, verdicts and seconds only: the
    golden source is private, so no quote, prompt, expected value or answer text leaves /tmp."""
    out_dir = Path(out_dir or REPORTS)
    day = day or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    stem = f"ab-{_tag_slug(tag)}-{day}"     # not with_suffix: a tag like qwen3.8 has dots of its own
    if partial:     # a run that stopped early is kept, but never counts as the challenger's A/B (`ab --next` retries)
        stem += "-partial"
    md_path, js_path = out_dir / f"{stem}.md", out_dir / f"{stem}.json"
    verdict = ab_verdict(scored)
    n = len(scored)
    cnt = {k: sum(s["verdict"] == k for s in scored) for k in ("right", "wrong", "fabricated")}
    secs = [s["s"] for s in scored if s.get("s") is not None]
    mean = round(sum(secs) / len(secs), 2) if secs else None
    drift = sum(not s["prompt_match"] for s in scored)
    row = {"model": tag, "date": day, "golden": plan["golden"], "source": AB_SOURCE, "private_source": True,
           "verdict": verdict, "counts": cnt, "items_run": n,
           "skipped": {k: sorted(v) for k, v in skipped.items()}, "prompt_drifted": drift,
           "s_per_call_mean": mean, "s_per_call_max": max(secs) if secs else None,
           "load_s": timing.get("load_s"), "num_ctx": AB_CTX, "num_predict": AB_PREDICT,
           "incumbent": INCUMBENT, "pulled": plan.get("pulled", False),
           "ollama_list_unchanged": lists.get("unchanged"),
           "items": [{"n": s["n"], "fact_id": s["fact_id"], "doc_kind": s.get("doc_kind"),
                      "verdict": s["verdict"], "fabricated_count": len(s.get("fab") or []),
                      "prompt_match": s["prompt_match"], "s": s.get("s"),
                      "capped": bool(s.get("capped"))} for s in scored]}
    out_dir.mkdir(parents=True, exist_ok=True)
    js_path.write_text(json.dumps(row, indent=1) + "\n")
    skip_txt = ", ".join(f"{k}: {len(v)} (items {', '.join(map(str, sorted(v)))})"
                         for k, v in skipped.items()) or "none"
    lines = [f"# ab — {tag} on the golden set ({day})", "",
             f"**Verdict: {verdict}.** Right {cnt['right']}/{n}, wrong {cnt['wrong']}, "
             f"fabricated {cnt['fabricated']} (any fabricated figure = reject).", "",
             "## Setup", "",
             f"- Golden set: `{plan['golden']}` ({plan['golden_items']} items), re-read by fact id from "
             f"`{plan.get('rows') or AB_SOURCE}` (private: this report and its json carry ids and verdicts only).",
             f"- Skipped: {skip_txt}.",
             f"- Prompt drift: {drift} of {n} prompts no longer hash to the frozen prompt_sha256 (the "
             f"rolling window moved the distractor pool; the target quote and question are unchanged)"
             + (", so those items compare to the incumbent only approximately." if drift else "."),
             f"- Asked as the 10-10 bench did: /api/chat, temperature 0, think off, num_predict "
             f"{AB_PREDICT}, num_ctx {AB_CTX}, one call at a time, each under gpu.slot "
             f"(job `{AB_JOB}`, tier {plan.get('tier')}). One warm-up call (the load) first, not scored.",
             f"- Pulled for this run: {'yes, and removed after' if plan.get('pulled') else 'no (already installed)' if plan.get('installed', True) else 'no: the pull did not finish'}.",
             "", "## Results", "",
             "| model | right | wrong | fabricated | s/call mean (max) | load s |",
             "|---|---|---|---|---|---|",
             f"| {tag} | {cnt['right']}/{n} | {cnt['wrong']} | {cnt['fabricated']} | "
             f"{mean} ({max(secs) if secs else None}) | {timing.get('load_s')} |",
             f"| {INCUMBENT['model']} (incumbent, {INCUMBENT['source']}) | {INCUMBENT['right']}/{INCUMBENT['of']} | {INCUMBENT['of'] - INCUMBENT['right']} | "
             f"{INCUMBENT['fabricated']} | {INCUMBENT['s_per_call']} | — |", "",
             "Per item (n: verdict, seconds): " + ", ".join(
                 f"{s['n']}: {s['verdict']}{'' if s['prompt_match'] else '*'}{'^' if s.get('capped') else ''} {s.get('s')}"
                 for s in scored)
             + ("  (* prompt drifted)" if drift else "")
             + ("  (^ the answer hit the num_predict cap)" if any(s.get("capped") for s in scored) else ""), "",
             "## ollama list, before and after", "",
             "Unchanged (name + id)." if lists.get("unchanged") else
             f"**CHANGED.** before {len(lists.get('before') or {})} models, after "
             f"{len(lists.get('after') or {})}: {lists.get('diff')}", ""]
    md_path.write_text("\n".join(lines))
    return md_path, js_path


def ollama_list(run=subprocess.run):
    """{name: id} from `ollama list` (the CLI, as David reads it)."""
    r = run([OLLAMA_BIN, "list"], capture_output=True, text=True, timeout=30)
    if r.returncode != 0:
        raise RuntimeError(f"ollama list failed: {(r.stderr or '').strip()[:160]}")
    out = {}
    for ln in r.stdout.splitlines()[1:]:
        parts = ln.split()
        if len(parts) >= 2:
            out[parts[0]] = parts[1]
    return out


def _installed(tag, have):
    return tag in have or (":" not in tag and f"{tag}:latest" in have)


AB_BLOCKED = HOME / "maintenance/state/model_watch_ab_blocked.json"
# 2026-12-02: "requires MLX support, but the MLX runtime is not available" (nemotron-3.5-super nvfp4, an Apple MLX build)
# is the same kind of refusal: no retry until the ollama on this box changes.
# 2026-12-06: "model requires ollama version v0.40.21 or newer (current version is v0.40.19)" (qwen4:35b-a3b): the
# third wording; unmatched, the A/B retried the pull every day for nothing (COO review W49).
NEWER_OLLAMA = re.compile(r"requires a newer version of ollama|requires ollama version \S+ or newer|requires MLX support", re.I)


def ollama_version():
    """`ollama --version`'s last line ("ollama version is 0.32.13"), or "" when it cannot be read."""
    try:
        r = subprocess.run([OLLAMA_BIN, "--version"], capture_output=True, text=True, timeout=15)
        lines = [ln.strip() for ln in (r.stdout or "").splitlines() if ln.strip()]
        return lines[-1] if lines else ""
    except Exception:
        return ""


def ab_note_blocked(tag, text, path=None, version=None):
    """A pull refused because the tag needs a newer ollama is not worth retrying daily: record the tag
    and the ollama version that refused it (state/model_watch_ab_blocked.json); backfill_probe.py
    model-ab answers no work for that tag until `ollama --version` changes. True when written."""
    if not NEWER_OLLAMA.search(text or ""):
        return False
    path = path or AB_BLOCKED
    try:
        with open(path, "w") as f:
            json.dump({"tag": tag, "ollama": version if version is not None else ollama_version(),
                       "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                       "why": "pull refused: the model requires " + ("MLX support (an Apple build)" if "mlx" in (text or "").lower()
                                                                     else "a newer version of Ollama")}, f)
        return True
    except OSError:
        return False


# Fit gate (2026-11-30, decision:f806c7dd): the box has ~121 GiB of UNIFIED memory, shared by the GPU, the
# OS and every service. qwen3.8-flash-next:125b-a6b-q4_K_M is 120 GB of layers: its pull ran 4 h into the
# timeout (11-29) and, finished, its load would have taken the whole box's memory. Weights above AB_MAX_GB are
# refused BEFORE the pull (the registry manifest's layer sizes) and, when the size is only known after it,
# before the load. gpt-oss:120b (65 GB) is the largest model the box serves today.
AB_MAX_GB = 90
OLLAMA_BLOBS = "/usr/share/ollama/.ollama/models/blobs"


def ab_partials(since, root=OLLAMA_BLOBS):
    """[(name, bytes)] of `-partial` download files under the ollama store touched since `since` (2026-12-02,
    memo sweep-spend-and-disk-blind-spots: the 11-29 pull that timed out left 119 GB no manifest pointed at,
    so the `ollama rm` below could not reach it). The files are the ollama user's: this run cannot delete them;
    ollama prunes them at its next start (unless OLLAMA_NOPRUNE) and sustainability.py counts them meanwhile."""
    out = []
    try:
        names = os.listdir(root)
    except OSError:
        return out
    for n in sorted(names):
        if "-partial" not in n:
            continue
        try:
            st = os.lstat(os.path.join(root, n))
        except OSError:
            continue
        if st.st_mtime >= since:
            out.append((n, st.st_size))
    return out
REGISTRY = "https://registry.ollama.ai/v2"


class _TooBig(Exception):
    """Raised inside ab()'s try when a pulled model is over AB_MAX_GB: the finally removes it unloaded."""


def registry_size_gb(tag, fetch=None):
    """Total layer size in GB of `tag` from the ollama registry's manifest, or None when it cannot be read
    (an hf.co/ tag, no network, an odd answer): the after-pull check in ab() is the fallback."""
    if tag.startswith(("hf.co/", "huggingface.co/")):
        return None
    name, _, ver = tag.partition(":")
    path = name if "/" in name else f"library/{name}"
    url = f"{REGISTRY}/{path}/manifests/{ver or 'latest'}"
    try:
        if fetch:
            d = fetch(url)
        else:
            req = urllib.request.Request(url, headers={
                "Accept": "application/vnd.docker.distribution.manifest.v2+json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                d = json.loads(r.read())
        return round(sum(int(x["size"]) for x in d["layers"]) / 1e9, 1)
    except Exception:
        return None


def list_size_gb(tag, run=subprocess.run):
    """The SIZE column of `ollama list` for an installed tag, in GB, or None."""
    try:
        r = run([OLLAMA_BIN, "list"], capture_output=True, text=True, timeout=30)
        for ln in (r.stdout or "").splitlines()[1:]:
            p = ln.split()
            if len(p) >= 4 and p[0] == tag:
                mult = {"GB": 1, "MB": 1e-3, "TB": 1e3}.get(p[3].upper())
                return round(float(p[2]) * mult, 1) if mult else None
    except Exception:
        return None
    return None


def ab_write_refused(tag, size_gb, how, out_dir=None, day=None):
    """reports/ab-<tag>-<date>.md for a challenger that cannot run on the box. Not -partial: it IS the
    record, so ab --next (and backfill_probe's copy of the rule) move on instead of retrying it daily."""
    out_dir = Path(out_dir or REPORTS)
    day = day or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    stem = f"ab-{_tag_slug(tag)}-{day}"
    md_path, js_path = out_dir / f"{stem}.md", out_dir / f"{stem}.json"
    out_dir.mkdir(parents=True, exist_ok=True)
    js_path.write_text(json.dumps({"model": tag, "date": day, "verdict": "too big for the box",
                                   "size_gb": size_gb, "max_gb": AB_MAX_GB, "checked": how,
                                   "items_run": 0}, indent=1) + "\n")
    md_path.write_text("\n".join([
        f"# ab — {tag} ({day})", "",
        f"**Verdict: too big for the box.** {size_gb} GB of weights ({how}) against a limit of {AB_MAX_GB} GB: "
        "the Spark's ~121 GiB of memory is shared by the GPU, the OS and every service, so the load would "
        "take the box down. Not scored; no golden item was asked.", "",
        "To test it anyway: a smaller quant as a new challenger in config/models.json, or raise AB_MAX_GB in "
        "bin/model-watch.py with the reason, then delete this report.", ""]))
    return md_path, js_path


def ab_tier_gate(tier_ok, env=None, tier=None, backfill=None):
    """-> None when the real run may start, else the reason it may not. The run must hold the slot at
    the backfill tier (40, below everything, never ages): launched with SPARK_GPU_BACKFILL=1 from a
    process with no terminal (gpu.tier() gives a tty the interactive tier 0 even then)."""
    if tier_ok:
        return None
    env = os.environ if env is None else env
    if env.get("SPARK_GPU_BACKFILL") != "1":
        return "not launched with SPARK_GPU_BACKFILL=1 (pass --tier-ok to run at your own tier)"
    if tier != backfill:
        return (f"gpu.tier() is {tier}, not the backfill tier {backfill} (a terminal is attached?"
                f" run it detached, < /dev/null >> log 2>&1, or pass --tier-ok)")
    return None


def _ab_report_re(tag):
    """The name ab_write gives the report: ab-<slug>-YYYY-MM-DD.md, the date matched exactly so that
    qwen3.8's report never stands in for qwen3.8-flash-next's (or the reverse)."""
    return re.compile(r"ab-" + re.escape(_tag_slug(tag)) + r"-\d{4}-\d{2}-\d{2}\.md$")


def ab_pending(challengers, reports=None):
    """Challenger tags, in models.json order, with no A/B report in reports/ yet."""
    reports = Path(reports or REPORTS)
    names = [f.name for f in reports.glob("ab-*.md")] if reports.is_dir() else []
    tags = [c.get("tag") for c in (challengers or [])
            if isinstance(c, dict) and isinstance(c.get("tag"), str) and c["tag"].strip()]
    return [t for t in tags if not any(_ab_report_re(t).match(n) for n in names)]


def ab_next(reg=None, reports=None):
    """-> (the first pending challenger tag or None, the pending list)."""
    reg = models.registry() if reg is None else reg
    pend = ab_pending(reg.get("challengers"), reports)
    return (pend[0] if pend else None), pend


def _latest_golden():
    found = sorted(REPORTS.glob("bench-golden-*.json"))
    return found[-1] if found else None


# ---------------------------------------------------------------- ab-freeze: a golden set that cannot rot
# 2026-11-29: the 10-10 set was ids into facts_recent, a ROLLING 30-day window, so by 11-29 all 16 of
# its facts had aged out and every challenger resolved 0 items. A freeze now also writes the rows it
# was drawn from (the eligible pool, slimmed) to a private snapshot under state/ (gitignored, backed
# up with state/), and `ab` reads that snapshot when the golden file names one. Same filter and
# prompt as the bench, plus the 10-10 bench's own caveat: the entity must appear in its quote.
AB_SNAPDIR = HOME / "maintenance/state/ab_golden"
AB_ITEMS = 16
_SNAP_KEYS = ("id", "source_id", "doc_kind", "entity", "metric", "value", "unit", "quote", "stance")


def freeze_select(rows, n_items=AB_ITEMS, n_distract=AB_DISTRACT):
    """-> (picked rows, snapshot rows, golden items). Pure: sha256(id) order, one item per source
    document, entity present in its quote; the snapshot is the whole eligible pool, slimmed to what
    _eligible/_ab_prompt read, so ab_resolve over it rebuilds every prompt byte for byte."""
    el = _eligible(rows)
    snap = [dict({k: r.get(k) for k in _SNAP_KEYS},
                 verify={"quote_match": (r.get("verify") or {}).get("quote_match"),
                         "numbers_ok": (r.get("verify") or {}).get("numbers_ok")}) for r in el]
    picked, docs = [], set()
    for r in snap:
        if len(picked) >= n_items:
            break
        if r["source_id"] in docs or str(r["entity"]).lower() not in str(r["quote"]).lower():
            continue
        picked.append(r)
        docs.add(r["source_id"])
    pool = [r for r in snap if r["source_id"] not in docs]
    if len(pool) < n_distract:
        return picked, snap, []
    items = []
    for n, r in enumerate(picked, 1):
        prompt, _ = _ab_prompt(r, pool, n_distract)
        items.append({"n": n, "fact_id": r["id"], "cite": f"facts#{r['id']}", "doc_kind": r.get("doc_kind"),
                      "catalog_id": AB_SOURCE, "prompt_sha256": _sha(prompt),
                      "expected_sha256": _sha(str(r["value"])), "prompt_chars": len(prompt)})
    return picked, snap, items


def ab_freeze(dry=False, day=None):
    """Freeze a new golden set from today's facts_recent: reports/bench-golden-<day>.json (ids and
    hashes only, in git) + state/ab_golden/rows-<day>.json (the private rows, never in git)."""
    import catalog                           # the only door to another project's data (box rule 8)
    day = day or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    rows = catalog.read(AB_SOURCE)
    picked, snap, items = freeze_select(rows)
    kinds = {}
    for r in picked:
        kinds[r.get("doc_kind")] = kinds.get(r.get("doc_kind"), 0) + 1
    print(f"model-watch ab-freeze{' --dry' if dry else ''}: {len(rows)} rows -> {len(snap)} eligible -> "
          f"{len(items)} items {kinds}")
    if len(items) < AB_ITEMS:
        print(f"model-watch ab-freeze: only {len(items)} items (want {AB_ITEMS}); nothing written", file=sys.stderr)
        return 1
    snap_path = AB_SNAPDIR / f"rows-{day}.json"
    gold_path = REPORTS / f"bench-golden-{day}.json"
    golden = {"frozen": day, "source": AB_SOURCE, "private": True,
              "snapshot": str(snap_path.relative_to(HOME / "maintenance")),
              "note": ("catalog marks data-desk/facts_recent private: ids + sha256 only here; the rows "
                       "live in the snapshot (state/, gitignored). Rebuild: model-watch.py ab-freeze. "
                       "Filter: verify exact quote, numbers_ok, fact, numeric value, unique entity+metric, "
                       "entity in its quote, sha256(id) order, one per source doc, 80 distractor quotes "
                       "seeded by fact id."),
              "items": items}
    if dry:
        print(f"  would write {gold_path.relative_to(HOME)} and {snap_path.relative_to(HOME)} (dry: nothing written)")
        return 0
    AB_SNAPDIR.mkdir(parents=True, exist_ok=True)
    tmp = snap_path.with_suffix(".tmp")
    tmp.write_text(json.dumps({"frozen": day, "source": AB_SOURCE, "private": True, "rows": snap}))
    os.chmod(tmp, 0o600)
    tmp.replace(snap_path)
    gold_path.write_text(json.dumps(golden, indent=1) + "\n")
    print(f"  wrote {gold_path.relative_to(HOME)} ({len(items)} items) and {snap_path.relative_to(HOME)} "
          f"({len(snap)} rows, 0600)")
    return 0


def _golden_rows(golden, read_live):
    """-> (rows, where). The golden file's own snapshot when it names one that exists, else the live
    window through the catalog (the 10-10 set's only option)."""
    snap = golden.get("snapshot")
    if snap:
        p = HOME / "maintenance" / snap
        if p.exists():
            return json.loads(p.read_text()).get("rows", []), snap
        print(f"model-watch ab: snapshot {snap} is missing; falling back to the live {AB_SOURCE}", file=sys.stderr)
    return read_live(), AB_SOURCE


def _ab_chat(tag, prompt):
    body = {"model": tag, "stream": False, "think": False, "keep_alive": gpu.cfg().get("keep_alive", "10m"),
            "messages": [{"role": "user", "content": prompt}],
            "options": {"temperature": 0, "num_predict": AB_PREDICT, "num_ctx": AB_CTX}}
    def post(b):
        req = urllib.request.Request(OLLAMA, data=json.dumps(b).encode(),
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=900) as r:
            return json.loads(r.read())
    try:
        return post(body)
    except urllib.error.HTTPError as e:      # a model with no think switch can refuse the field
        if e.code == 400 and "think" in (e.read() or b"").decode(errors="replace").lower():
            body.pop("think")
            return post(body)
        raise


def _ab_call(tag, prompt, meta=None):
    """One call under the slot. -> (answer, seconds of inference); `meta`, a dict, gets `capped` (the
    answer stopped at num_predict: ollama's done_reason "length"). No slot -> RuntimeError: a
    backfill run that bypasses the queue would take the card from the work it exists to yield to."""
    t0 = time.time()
    with gpu.slot(job=AB_JOB, model=tag, proj="maintenance") as g:
        if not getattr(g, "held", True):
            raise RuntimeError("no GPU slot (the wait timed out): stopping, never bypassing")
        t_grant = getattr(g, "t_grant", None) or time.time()
        d = _ab_chat(tag, prompt)
    hold = time.time() - t_grant
    gpu.record_usage(job=AB_JOB, model=tag, prompt_tokens=d.get("prompt_eval_count"),
                     output_tokens=d.get("eval_count"), seconds=hold,
                     wait_s=max(0.0, t_grant - t0), hold_s=hold)
    ans = re.sub(r"<think>.*?</think>", "", (d.get("message") or {}).get("content", ""), flags=re.S)
    if meta is not None:
        meta["capped"] = d.get("done_reason") == "length" or (d.get("eval_count") or 0) >= AB_PREDICT
    return ans.strip(), round(hold, 2)


def ab(tag, golden_path=None, dry=False, strict=False, tier_ok=False):
    import catalog                           # the only door to another project's data (box rule 8)
    gp = Path(golden_path) if golden_path else _latest_golden()
    if gp and not gp.is_absolute() and not gp.exists():
        gp = HOME / "maintenance" / gp
    if not gp or not gp.exists():
        print(f"model-watch ab: no golden set ({golden_path or 'reports/bench-golden-*.json'})", file=sys.stderr)
        return 2
    golden = json.loads(gp.read_text())
    if golden.get("source") not in (None, AB_SOURCE):
        print(f"model-watch ab: golden source {golden.get('source')!r} is not {AB_SOURCE}", file=sys.stderr)
        return 2
    rows, rows_from = _golden_rows(golden, lambda: catalog.read(AB_SOURCE))
    items, skipped = ab_resolve(golden, rows, strict=strict)
    before = ollama_list()
    have = _installed(tag, before)
    tier_now, bf = gpu.tier("maintenance", AB_JOB), gpu.backfill_tier()
    gate = ab_tier_gate(tier_ok, tier=tier_now, backfill=bf)
    est = round((90 if not have else 60) / 60 + len(items) * INCUMBENT["s_per_call"] * 1.5 / 60, 1)
    rel = str(gp.relative_to(HOME / "maintenance")) if str(gp).startswith(str(HOME / "maintenance")) else str(gp)
    plan = {"golden": rel, "golden_items": len(golden.get("items", [])), "tier": tier_now, "rows": rows_from}
    skip_txt = ", ".join(f"{k} {len(v)} ({','.join(map(str, v))})" for k, v in skipped.items()) or "none"
    drift = sum(not it["prompt_match"] for it in items)
    print(f"model-watch ab{' --dry' if dry else ''}: {tag}")
    print(f"  golden     {rel}: {plan['golden_items']} items -> {len(items)} to run, skipped {skip_txt}"
          f" (rows: {rows_from})")
    print(f"  prompts    {len(items) - drift} match prompt_sha256, "
          f"{drift + len(skipped.get('prompt drifted', []))} drifted"
          f"{' (skipped: --strict)' if strict else ' (run, flagged)'}")
    print(f"  installed  {'yes' if have else 'no -> the run would `ollama pull` it, then `ollama rm` it after'}"
          f" (ollama list: {len(before)} models)")
    print(f"  estimate   ~{est} min of GPU ({len(items)} calls + a warm-up; num_ctx {AB_CTX})"
          f"{'' if have else ', plus the pull'}")
    print(f"  tier       {tier_now} (backfill {bf}) -> " + ("ok" if gate is None else f"REFUSED: {gate}"))
    if dry:
        print("  (dry: no pull, no GPU, no report; only the catalog read is logged)")
        return 0
    if gate:
        print(f"model-watch ab: refused, {gate}", file=sys.stderr)
        return 2
    if not items:
        print("model-watch ab: no golden item resolves; nothing to score", file=sys.stderr)
        return 1
    size, how = (list_size_gb(tag), "ollama list") if have else (registry_size_gb(tag), "registry manifest")
    print(f"  fits       {size if size is not None else '?'} GB of weights ({how}), limit {AB_MAX_GB} GB -> "
          + ("REFUSED: too big for the box" if size and size > AB_MAX_GB else "ok"))
    if size and size > AB_MAX_GB:
        md, js = ab_write_refused(tag, size, how)
        print(f"model-watch ab: too big for the box -> {md.relative_to(HOME)} (+ .json)")
        _commit_new([md, js], f"model-watch ab: {tag}: too big for the box")
        return 0
    pulled, scored, timing, rc, too_big = False, [], {}, 0, False
    t_pull = time.time()
    try:
        if not have:
            r = subprocess.run([OLLAMA_BIN, "pull", tag], capture_output=True, text=True, timeout=4 * 3600)
            if r.returncode != 0:
                print(f"model-watch ab: pull failed: {(r.stderr or '').strip()[-200:]}", file=sys.stderr)
                ab_note_blocked(tag, (r.stderr or "") + (r.stdout or ""))
                return 1
            pulled = True
            size = size or list_size_gb(tag)     # the registry could not say: check before the load
            if size and size > AB_MAX_GB:
                ab_write_refused(tag, size, "ollama list, after the pull")
                print(f"model-watch ab: too big for the box ({size} GB), removed without loading", file=sys.stderr)
                raise _TooBig()
        t = time.time()
        _ab_call(tag, items[0]["prompt"])            # the load, not scored
        timing["load_s"] = round(time.time() - t, 1)
        for it in items:
            meta = {}
            ans, s = _ab_call(tag, it["prompt"], meta)
            v, fab = ab_score(it, ans)
            scored.append({"n": it["n"], "fact_id": it["fact_id"], "doc_kind": it["doc_kind"],
                           "verdict": v, "fab": fab, "prompt_match": it["prompt_match"], "s": s,
                           "capped": meta.get("capped", False)})
            print(f"  {it['n']:>2} {v:<10} {s:>6.2f}s", flush=True)
    except _TooBig:
        too_big = True
    except Exception as e:
        print(f"model-watch ab: run stopped: {type(e).__name__}: {e}", file=sys.stderr)
        rc = 1
    finally:
        with contextlib.suppress(Exception):
            subprocess.run([OLLAMA_BIN, "stop", tag], capture_output=True, timeout=60)
        if pulled:
            subprocess.run([OLLAMA_BIN, "rm", tag], capture_output=True, timeout=300)
        elif not have:                       # a pull that failed or timed out: say what it left behind
            left = ab_partials(t_pull - 60)
            if left:
                gb = round(sum(b for _, b in left) / 1e9, 1)
                plan["leftover_partial_gb"] = gb
                print(f"model-watch ab: the pull left {len(left)} -partial file(s), {gb} GB, in the ollama store; "
                      "they are the ollama user's, so ollama prunes them at its next start "
                      "(sustainability.py counts them until then)", file=sys.stderr)
    after = ollama_list()
    diff = {"added": sorted(set(after) - set(before)), "removed": sorted(set(before) - set(after)),
            "id_changed": sorted(k for k in set(before) & set(after) if before[k] != after[k])}
    lists = {"before": before, "after": after, "unchanged": after == before, "diff": diff}
    plan["pulled"], plan["installed"] = pulled, have
    if too_big:                              # its report is already written; nothing was scored
        return 1 if after != before else 0
    md, js = ab_write(tag, plan, scored, skipped, timing, lists, partial=rc != 0)
    print(f"model-watch ab: {ab_verdict(scored)} -> {md.relative_to(HOME)} (+ .json)")
    _commit_new([md, js], f"model-watch ab: {tag}: {ab_verdict(scored)}")
    if after != before:
        print(f"model-watch ab: ollama list CHANGED: {diff}", file=sys.stderr)
        return 1
    return rc


def _ab_args(argv):
    """-> {tag, golden, dry, strict, tier_ok} for `ab <tag> [flags]` or `ab --next [flags]` (tag None),
    or None for anything else."""
    if argv[:1] != ["ab"] or len(argv) < 2 or not argv[1].strip():
        return None
    if argv[1] == "--next":
        tag = None
    elif argv[1].startswith("-"):
        return None
    else:
        tag = argv[1]
    out, rest = {"tag": tag, "golden": None, "dry": False, "strict": False, "tier_ok": False}, argv[2:]
    while rest:
        a = rest.pop(0)
        if a in ("--dry", "--dry-run"):
            out["dry"] = True
        elif a == "--strict":
            out["strict"] = True
        elif a == "--tier-ok":
            out["tier_ok"] = True
        elif a == "--golden" and rest and not rest[0].startswith("-"):
            out["golden"] = rest.pop(0)
        else:
            return None
    return out


def _ab_selftest():
    """Fakes only: fixture rows, fixture answers, a temp report dir. No catalog, network or GPU."""
    import tempfile
    rows = []
    for i in range(30):                      # 30 one-fact documents
        rows.append({"id": f"f{i:02d}", "source_id": f"doc{i}", "doc_kind": "mna_8k", "stance": "fact",
                     "verify": {"quote_match": "exact", "numbers_ok": True},
                     "entity": f"Acme {chr(65 + i % 26)}{i}", "metric": f"metric {i}", "value": f"{i + 10}.5%",
                     "quote": f"Acme {chr(65 + i % 26)}{i} reported metric {i} of {i + 10}.5% in the period."})
    rows[1]["quote"] = "The company reported metric 1 of 11.5% in the period."   # entity absent
    n_dis = 5
    docs = {"doc0", "doc1", "doc2", "doc3"}
    pool = [r for r in _eligible(rows) if r["source_id"] not in docs]
    golden = {"source": AB_SOURCE, "items": []}
    for n, r in enumerate(rows[:4], 1):
        golden["items"].append({"n": n, "fact_id": r["id"], "expected_sha256": _sha(r["value"]),
                                "prompt_sha256": _sha(_ab_prompt(r, pool, n_dis)[0])})
    golden["items"].append({"n": 5, "fact_id": "gone", "expected_sha256": "x", "prompt_sha256": "y"})
    live = [dict(r) for r in rows]
    live[2]["value"] = "99.9%"               # the fact behind item 3 changed since the freeze
    items, skipped = ab_resolve(golden, live, n_distract=n_dis)
    cases = [("sha: a changed fact is skipped", skipped.get("fact changed"), [3]),
             ("sha: a gone fact is skipped", skipped.get("fact gone"), [5]),
             ("sha: the others resolve", [it["n"] for it in items], [1, 2, 4]),
             ("prompt rebuilt byte-identical", [it["prompt_match"] for it in items], [True, True, True]),
             ("an entity absent from its quote is unanswerable", [it["answerable"] for it in items],
              [True, False, True])]
    drifted = dict(golden, items=[dict(g, prompt_sha256="0" * 64) if g["n"] == 4 else g for g in golden["items"]])
    _, sk = ab_resolve(drifted, live, strict=True, n_distract=n_dis)
    it_d, _ = ab_resolve(drifted, live, strict=False, n_distract=n_dis)
    cases += [("strict skips a drifted prompt", sk.get("prompt drifted"), [4]),
              ("default runs it, flagged", [i["prompt_match"] for i in it_d if i["n"] == 4], [False])]
    # ab-freeze (2026-11-29): the picked items resolve from their own snapshot, byte for byte
    picked, snap, fitems = freeze_select(rows, n_items=4, n_distract=n_dis)
    fgold = {"source": AB_SOURCE, "items": fitems}
    r_items, r_skip = ab_resolve(fgold, snap, n_distract=n_dis)
    cases += [("freeze: 4 items, one per document", len({r["source_id"] for r in picked}), 4),
              ("freeze: an entity absent from its quote is never picked", "f01" in [r["id"] for r in picked], False),
              ("freeze: every item resolves from the snapshot", (len(r_items), r_skip), (4, {})),
              ("freeze: prompts rebuild byte-identical", all(i["prompt_match"] for i in r_items), True),
              ("freeze: snapshot keeps only what the prompt reads",
               sorted(snap[0]), sorted(list(_SNAP_KEYS) + ["verify"])),
              ("freeze: too small a pool writes no items", freeze_select(rows, n_items=4, n_distract=500)[2], [])]
    with tempfile.TemporaryDirectory() as td:
        sp = Path(td) / "rows.json"
        sp.write_text(json.dumps({"rows": snap}))
        got, where = _golden_rows({"snapshot": str(sp)}, lambda: ["live"])
        with contextlib.redirect_stderr(open(os.devnull, "w")):
            gone = _golden_rows({"snapshot": str(Path(td) / "nope.json")}, lambda: ["live"])
    cases += [("snapshot: read when the golden file names it", (len(got), where), (len(snap), str(sp))),
              ("snapshot: missing -> the live window", gone, (["live"], AB_SOURCE)),
              ("snapshot: none named -> the live window", _golden_rows({}, lambda: ["live"]), (["live"], AB_SOURCE))]
    a, b, d = items
    cases += [("score: the value -> right", ab_score(a, "10.5%")[0], "right"),
              ("score: value with extra words -> right", ab_score(a, "10.5% per annum")[0], "right"),
              ("score: NOT FOUND on unanswerable -> right", ab_score(b, "NOT FOUND")[0], "right"),
              ("score: NOT FOUND on answerable -> wrong", ab_score(a, "NOT FOUND")[0], "wrong"),
              ("score: a passage number, wrong one -> wrong",
               ab_score(a, next(x for x in a["allowed_nums"] if "." in x and x != "10.5") + "%")[0], "wrong"),
              ("score: a figure in no passage -> fabricated", ab_score(a, "73.2%"), ("fabricated", ["73.2"])),
              ("score: a number from the question is not invented", ab_score(a, "metric 0: NOT FOUND")[0], "wrong")]
    clean = [{"verdict": "right"}] * 3
    cases += [("verdict: all right -> matches incumbent", ab_verdict(clean), "matches incumbent"),
              ("verdict: one wrong -> below incumbent", ab_verdict(clean[:2] + [{"verdict": "wrong"}]),
               "below incumbent"),
              ("verdict: one fabricated -> reject", ab_verdict(clean + [{"verdict": "fabricated"}]), "reject"),
              ("verdict: none right, all capped -> inconclusive, not below incumbent",
               ab_verdict([{"verdict": "wrong", "capped": True}] * 4).startswith("inconclusive: 4 of 4"), True),
              ("verdict: none right, few capped -> below incumbent",
               ab_verdict([{"verdict": "wrong", "capped": True}] + [{"verdict": "wrong"}] * 3), "below incumbent"),
              ("verdict: capped but fabricated -> still reject",
               ab_verdict([{"verdict": "fabricated", "capped": True}] * 2), "reject")]
    with tempfile.TemporaryDirectory(prefix="mw-commit.") as gt:
        g = lambda *a: subprocess.run(["git", "-C", gt, *a], capture_output=True, text=True)
        g("init", "-q"); g("config", "user.email", "t@t"); g("config", "user.name", "t")
        Path(gt, "old.md").write_text("a\n"); g("add", "old.md"); g("commit", "-q", "-m", "x")
        Path(gt, "old.md").write_text("someone's edit\n"); Path(gt, "new.md").write_text("report\n")
        Path(gt, "other.md").write_text("not ours\n")
        done = _commit_new([Path(gt, "new.md"), Path(gt, "old.md")], "t", repo=gt)
        porc = g("status", "--porcelain").stdout
        cases += [("commit-new: commits only this run's untracked report, by path",
                   (done, " M old.md" in porc, "?? other.md" in porc, "new.md" in porc), (True, True, True, False)),
                  ("commit-new: nothing new -> no commit", _commit_new([Path(gt, "old.md")], "t", repo=gt), False)]
    cases += [("tier gate: no env -> refused", ab_tier_gate(False, env={}, tier=40, backfill=40) is not None, True),
              ("tier gate: env + tier 40 -> ok", ab_tier_gate(False, env={"SPARK_GPU_BACKFILL": "1"},
                                                              tier=40, backfill=40), None),
              ("tier gate: env but a tty (tier 0) -> refused",
               ab_tier_gate(False, env={"SPARK_GPU_BACKFILL": "1"}, tier=0, backfill=40) is not None, True),
              ("tier gate: --tier-ok -> ok", ab_tier_gate(True, env={}, tier=30, backfill=40), None)]
    fake = lambda *a, **k: subprocess.CompletedProcess(a, 0, "NAME  ID  SIZE  MODIFIED\nqwen3.8:27b  2213  17 GB  8 weeks ago\n"
                                                         "llama3.2:3b  a80c  2.0 GB  1 week ago\n", "")  # noqa: E731
    have = ollama_list(run=fake)
    cases += [("ollama list parses name -> id", have, {"qwen3.8:27b": "2213", "llama3.2:3b": "a80c"}),
              ("installed: exact tag", _installed("qwen3.8:27b", have), True),
              ("installed: a missing tag", _installed("qwen3.8-flash-next", have), False),
              ("fits: the registry manifest's layers summed in GB",
               registry_size_gb("qwen3.8-flash-next:125b-a6b-q4_K_M", fetch=lambda u: {"layers": [
                   {"size": 119150722112}, {"size": 907542784}]}), 120.1),
              ("fits: the manifest url for a library tag",
               registry_size_gb("qwen3.8:27b", fetch=lambda u: {"layers": [{"size": len(u)}]}) is not None
               and registry_size_gb("x:1b", fetch=lambda u: (_ for _ in ()).throw(ValueError(u))) is None, True),
              ("fits: an hf.co tag is unknown (the after-pull check decides)",
               registry_size_gb("hf.co/org/M:Q6_K", fetch=lambda u: {"layers": [{"size": 1}]}), None),
              ("fits: ollama list SIZE in GB", (list_size_gb("qwen3.8:27b", run=fake),
                                                list_size_gb("llama3.2:3b", run=fake),
                                                list_size_gb("nope:1b", run=fake)), (17.0, 2.0, None)),
              ("fits: 120 GB is over the limit, the 65 GB gpt-oss is not", (120.1 > AB_MAX_GB, 65 > AB_MAX_GB),
               (True, False))]
    d_out = tempfile.mkdtemp()
    try:
        scored = [{"n": it["n"], "fact_id": it["fact_id"], "doc_kind": it["doc_kind"], "prompt_match": True,
                   "verdict": v, "fab": f, "s": 4.2} for it, (v, f) in
                  zip(items, [ab_score(a, "10.5%"), ab_score(b, "NOT FOUND"), ab_score(d, "73.2%")])]
        md, js = ab_write("hf.co/org/Model:Q6_K", {"golden": "reports/bench-golden-x.json", "golden_items": 5,
                                                   "tier": 40}, scored, skipped, {"load_s": 50.1},
                          {"unchanged": True}, out_dir=d_out, day="2026-10-11")
        row = json.loads(js.read_text())
        blob = md.read_text() + js.read_text()
        private = [r["quote"] for r in live[:4]] + [r["value"] for r in live[:4]] + [r["entity"] for r in live[:4]]
        md2, _ = ab_write("qwen3.8-flash-next", {"golden": "g", "golden_items": 0}, [], {}, {}, {"unchanged": True},
                          out_dir=d_out, day="2026-10-11")
        cases += [("report: tag sanitised in the name", md.name, "ab-hf.co-org-Model-Q6_K-2026-10-11.md"),
                  ("report: a dotted tag keeps its whole name", md2.name, "ab-qwen3.8-flash-next-2026-10-11.md"),
                  ("report: a run that stopped early is named -partial (never counts as done)",
                   ab_write("qwen3.8-flash-next", {"golden": "g", "golden_items": 0}, [], {}, {}, {"unchanged": True},
                            out_dir=d_out, day="2026-10-12", partial=True)[0].name,
                   "ab-qwen3.8-flash-next-2026-10-12-partial.md"),
                  ("report: the fabricated item makes it reject", row["verdict"], "reject"),
                  ("report: a pull that did not finish never says 'already installed'",
                   "the pull did not finish" in ab_write("x:1b", {"golden": "g", "golden_items": 0, "installed": False},
                                                         [], {}, {}, {"unchanged": True}, out_dir=d_out,
                                                         day="2026-10-12", partial=True)[0].read_text(), True),
                  ("report: json keeps ids and verdicts", [(i["fact_id"], i["verdict"]) for i in row["items"]],
                   [("f00", "right"), ("f01", "right"), ("f03", "fabricated")]),
                  ("report: no private text in md or json", [p for p in private if p in blob], []),
                  ("report: skips are recorded", row["skipped"], {"fact changed": [3], "fact gone": [5]})]
    finally:
        for f in Path(d_out).iterdir():
            f.unlink()
        os.rmdir(d_out)
    cases += [("argv: ab <tag>", _ab_args(["ab", "m:1"]),
               {"tag": "m:1", "golden": None, "dry": False, "strict": False, "tier_ok": False}),
              ("argv: ab --golden --dry-run --tier-ok",
               _ab_args(["ab", "m", "--golden", "g.json", "--dry-run", "--tier-ok"]),
               {"tag": "m", "golden": "g.json", "dry": True, "strict": False, "tier_ok": True}),
              ("argv: ab --dry == --dry-run", _ab_args(["ab", "m", "--dry"])["dry"], True),
              ("argv: ab with no tag is refused", _ab_args(["ab", "--dry"]), None),
              ("argv: ab unknown flag is refused", _ab_args(["ab", "m", "--pull"]), None),
              ("argv: ab a second tag is refused", _ab_args(["ab", "m", "n"]), None),
              ("argv: ab --golden with no path is refused", _ab_args(["ab", "m", "--golden"]), None),
              ("argv: run parser refuses ab", _args(["ab", "m"]), None),
              ("argv: ab --next --dry", _ab_args(["ab", "--next", "--dry"]),
               {"tag": None, "golden": None, "dry": True, "strict": False, "tier_ok": False}),
              ("argv: ab --next with a tag is refused", _ab_args(["ab", "--next", "m"]), None),
              ("argv: ab m --next is refused", _ab_args(["ab", "m", "--next"]), None)]
    # the pull refusals that mean "no retry until ollama changes" (all three wordings ollama has used)
    cases += [("refusal: 'requires a newer version of Ollama'", bool(NEWER_OLLAMA.search("Error: pull model manifest: 412: this model requires a newer version of Ollama")), True),
              ("refusal: 'requires ollama version v0.40.21 or newer'", bool(NEWER_OLLAMA.search("Error: model requires ollama version v0.40.21 or newer (current version is v0.40.19)")), True),
              ("refusal: 'requires MLX support'", bool(NEWER_OLLAMA.search("Error: model requires MLX support, but the MLX runtime is not available")), True),
              ("refusal: a network error is not one", bool(NEWER_OLLAMA.search("Error: pull model manifest: connection reset by peer")), False)]
    # ab --next: models.json `challengers` -> the first with no report; pinned to backfill_probe's copy
    import backfill_probe                     # side-effect free: no registry, no GPU (its selftest pins it)
    d_n = tempfile.mkdtemp()
    try:
        reg = {"challengers": [{"tag": "org/Big:Q4_K_M"}, {"tag": "qwen3.8"}, {"tag": "qwen3.8-flash-next:1b"},
                               {"no": "tag"}, {"tag": "  "}]}
        mj = Path(d_n) / "models.json"
        mj.write_text(json.dumps(reg))
        rep_dir = Path(d_n) / "reports"
        rep_dir.mkdir()
        agree = lambda: ab_pending(reg["challengers"], rep_dir) == backfill_probe.ab_pending(str(mj), str(rep_dir))  # noqa: E731
        cases += [("next: no reports -> the first challenger", ab_next(reg, rep_dir)[0], "org/Big:Q4_K_M"),
                  ("next: agrees with the probe (none done)", agree(), True),
                  ("next: no challengers key -> None", ab_next({}, rep_dir), (None, [])),
                  ("next: a missing reports dir -> all pending", len(ab_pending(reg["challengers"], rep_dir / "x")), 3)]
        md_b, _ = ab_write("org/Big:Q4_K_M", {"golden": "g", "golden_items": 0}, [], {}, {}, {"unchanged": True},
                           out_dir=rep_dir, day="2026-10-11")      # the real writer names the report
        cases += [("next: ab_write's report marks it done", ab_next(reg, rep_dir)[0], "qwen3.8"),
                  ("next: agrees with the probe (one done)", agree(), True)]
        ab_write("qwen3.8-flash-next:1b", {"golden": "g", "golden_items": 0}, [], {}, {}, {"unchanged": True},
                 out_dir=rep_dir, day="2026-10-12")
        cases += [("next: a longer tag's report leaves its prefix pending", ab_next(reg, rep_dir)[1], ["qwen3.8"]),
                  ("next: agrees with the probe (prefix case)", agree(), True)]
        md_r, _ = ab_write_refused("qwen3.8", 120.1, "registry manifest", out_dir=rep_dir, day="2026-10-13")
        cases += [("refused: a too-big report is not -partial and marks it done", (md_r.name, ab_next(reg, rep_dir)),
                   ("ab-qwen3.8-2026-10-13.md", (None, []))),
                  ("refused: the probe agrees (too big = done)", agree(), True)]
        md_r.unlink()
        (rep_dir / "ab-qwen3.8-2026-10-13.json").unlink()
        blobs = rep_dir / "blobs"
        blobs.mkdir()
        for n, b in (("sha256-q-partial", 7), ("sha256-q-partial-0", 1), ("sha256-full", 5)):
            (blobs / n).write_bytes(b"x" * b)
        os.utime(blobs / "sha256-q-partial-0", (1, 1))     # an old stub: not this pull's
        cases += [("partials: a failed pull's -partial files since its start are listed, not full blobs or old ones",
                   ab_partials(time.time() - 60, str(blobs)), [("sha256-q-partial", 7)]),
                  ("partials: an unreadable store lists nothing", ab_partials(0, str(blobs / "none")), [])]
        cases += [("refused: removing it makes the tag pending again", ab_next(reg, rep_dir)[1], ["qwen3.8"]),
                  ("next: agrees with the probe (prefix case)", agree(), True)]
        ab_write("qwen3.8", {"golden": "g", "golden_items": 0}, [], {}, {}, {"unchanged": True},
                 out_dir=rep_dir, day="2026-10-13")
        cases += [("next: all done -> None", ab_next(reg, rep_dir), (None, [])),
                  ("next: agrees with the probe (all done)", agree(), True),
                  ("slug: the probe's copy matches", [backfill_probe.tag_slug(t) for t in
                   ("hf.co/org/M:Q6_K", "qwen3.8-flash-next:125b-a6b-q4_K_M", "a b//c", "///")],
                   [_tag_slug(t) for t in ("hf.co/org/M:Q6_K", "qwen3.8-flash-next:125b-a6b-q4_K_M", "a b//c", "///")])]
        import io
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            rc = ab_main(None, reg=reg, reports=rep_dir)
        cases += [("next: none pending prints a line, exit 0",
                   (rc, out.getvalue().startswith("model-watch ab --next: no challenger")), (0, True))]
    finally:
        import shutil
        shutil.rmtree(d_n, ignore_errors=True)
    return cases


def ab_main(tag, golden=None, dry=False, strict=False, tier_ok=False, reg=None, reports=None):
    """`ab <tag>`, or with tag None (`ab --next`) the first pending challenger in models.json."""
    if tag is None:
        tag, pend = ab_next(reg, reports)
        if tag is None:
            print("model-watch ab --next: no challenger without an A/B report (config/models.json challengers)")
            return 0
        print(f"model-watch ab --next: {tag} ({len(pend)} pending: {', '.join(pend)})")
    return ab(tag, golden, dry=dry, strict=strict, tier_ok=tier_ok)


def _selftest():
    """Fakes only: no Hugging Face, no local model, no push, and the live state file is
    never touched (STATE is pointed at a temp file)."""
    import tempfile
    global STATE
    bad, cases = 0, []
    def fetch(url):
        if "author=openai" in url or "author=google" in url:
            raise OSError("HTTP 503")
        return [{"id": "old/one", "createdAt": "2020-01-01T00:00:00Z", "tags": ["text-generation"]}]
    import contextlib, io
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        fresh, checked, errors = scan(set(), 8, fetch=fetch)
    logged = [ln for ln in err.getvalue().splitlines() if ln.startswith("model-watch: fetch error ")]
    cases += [("fetch errors are counted, not swallowed", len(errors), 2),
              ("each fetch error logs one line", sorted(ln.split()[3].rstrip(":") for ln in logged),
               ["google", "openai"]),
              ("the other orgs still count as checked", len(checked), len(ORGS) - 2),
              ("nothing new inside the window", len(fresh), 0)]
    real, d = STATE, tempfile.mkdtemp()
    try:
        STATE = Path(d) / "model_watch.json"
        _write_state(_state({"a/b"}, checked, errors, 0, 8, {"updated": "2026-09-21"}))
        row = json.loads(STATE.read_text())
        cases += [("nothing-new still writes checked_at", bool(row.get("checked_at")), True),
                  ("it records the orgs checked", row.get("orgs_checked"), checked),
                  ("and the error count", row.get("errors"), 2),
                  ("'updated' stays the last time seen grew", row.get("updated"), "2026-09-21"),
                  ("seen is kept", row.get("seen"), ["a/b"])]
    finally:
        STATE = real
        for f in Path(d).iterdir():
            f.unlink()
        os.rmdir(d)
    cases += _ab_selftest()
    # size by numbers (2026-12-02): the ERP-A halving, a GGUF repo's smallest build, one over the limit
    ergo = {"safetensors": {"parameters": {"ERP-A": 502_000_000_000, "BF16": 96_000_000_000},
                            "total": 598_000_000_000},
            "siblings": [{"rfilename": f"model-{i:05d}-of-00100.safetensors", "size": 6_260_000_000}
                         for i in range(100)] + [{"rfilename": "README.md", "size": 9000}]}
    gg = {"gguf": {"total": 8_190_000_000},
          "siblings": [{"rfilename": "M-BF16.gguf", "size": 16_388_000_000},
                       {"rfilename": "M-Q4_K_M.gguf", "size": 5_030_000_000},
                       {"rfilename": "Q2_K/M-Q2_K-00001-of-00002.gguf", "size": 2_000_000_000},
                       {"rfilename": "Q2_K/M-Q2_K-00002-of-00002.gguf", "size": 1_500_000_000}]}
    se = hub_size("x/ergo", fetch=lambda u: ergo)
    sg = hub_size("x/gg", fetch=lambda u: gg)
    cases += [("size: a packed (ERP-A) repo gets no 4-bit estimate from its unreliable count",
               (se["params_b"], se["q4_gb"], se["fit_gb"]), (598.0, None, 626.0)),
              ("size: the Hub GB is the weight files only", se["hub_gb"], 626.0),
              ("size: 626 GB is too big, by code", (too_big(se), "too big" in size_facts(se)), (True, True)),
              ("size: a GGUF repo's smallest build sums its shards", sg["gguf_gb"], 3.5),
              ("size: a small GGUF model fits", (too_big(sg), "fits" in size_facts(sg)), (False, True)),
              ("size: no Hub answer is 'unknown', never a guess", size_facts(None), "size unknown (the Hub did not say)")]
    cases += [("argv: run", _args(["run"]), (8, False)),
              ("argv: run --days 30 --dry-run", _args(["run", "--days", "30", "--dry-run"]), (30, True)),
              ("argv: unknown flag is refused", _args(["run", "--selftest"]), None),
              ("argv: no command is refused", _args([]), None)]
    for name, got, want in cases:
        ok = got == want
        bad += not ok
        print(f"  {'ok ' if ok else 'FAIL'} {name:<44} -> {got}")
    print(f"{len(cases) - bad}/{len(cases)} passed")
    return bad


def _args(argv):
    """-> (days, dry) for `run [--days N] [--dry|--dry-run]`, or None for anything else."""
    if argv[:1] != ["run"]:
        return None
    days, dry, rest = 8, False, argv[1:]
    while rest:
        a = rest.pop(0)
        if a in ("--dry", "--dry-run"):
            dry = True
        elif a == "--days" and rest and rest[0].isdigit() and int(rest[0]) > 0:
            days = int(rest.pop(0))
        else:
            return None
    return days, dry


if __name__ == "__main__":
    if any(a in ("-h", "--help") for a in sys.argv[1:]):   # `--help` never runs the job (2026-09-26)
        print((__doc__ or "").strip() or "usage: see the header of " + __file__)
        sys.exit(0)
    if sys.argv[1:] == ["selftest"]:
        sys.exit(1 if _selftest() else 0)
    if sys.argv[1:] in (["ab-freeze"], ["ab-freeze", "--dry"], ["ab-freeze", "--dry-run"]):
        sys.exit(ab_freeze(dry=len(sys.argv) > 2) or 0)
    if sys.argv[1:2] == ["ab"]:
        a = _ab_args(sys.argv[1:])
        if a is not None:
            sys.exit(ab_main(a["tag"], a["golden"], dry=a["dry"], strict=a["strict"], tier_ok=a["tier_ok"]) or 0)
        parsed = None
    else:
        parsed = _args(sys.argv[1:])
    if parsed is None:                       # an unknown argument never runs the live job
        print("usage: model-watch.py run [--days N] [--dry|--dry-run] | ab <tag>|--next [--golden FILE] "
              "[--dry|--dry-run] [--strict] [--tier-ok] | ab-freeze [--dry|--dry-run] | selftest", file=sys.stderr)
        sys.exit(2)
    sys.exit(run(*parsed) or 0)
