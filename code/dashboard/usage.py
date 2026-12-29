#!/usr/bin/env python3
"""Real token usage from Claude Code transcripts (~/.claude/projects/*/*.jsonl).

Covers everything that runs ON THIS BOX: headless cron sessions and interactive
sessions (terminal + claude.ai Remote Control both execute here). claude.ai chat
and cloud-hosted Code sessions never touch this disk and are invisible — say so
in the UI, don't pretend.

Incremental: per-file aggregates cached by (mtime,size) in state/usage_cache.json,
so only new/updated transcripts are re-parsed on each call — and since 2026-09-24 only the
bytes APPENDED to them: an entry remembers how far into its file it has read (`off`), so a
live 50 MB session transcript costs a seek and its newest lines, not a full re-read on every
refresh. The cache is also kept in memory between calls (reloaded only if another process
rewrote the file), instead of re-parsing its 330 KB each time.

Metric: "processed" = input + output + cache_creation (real work; excludes
cache_read, which is bulk-but-cheap replay and reported separately), plus what a server-side
ADVISOR processed for that message (usage.iterations[type=advisor_message], Fable 5.1 since
2026-09-25), also reported apart as `advisor`.

ONE API MESSAGE, COUNTED ONCE (2026-09-26). Claude Code writes an assistant message as one
transcript line per content block (thinking, text, each tool_use), and every one of those lines
repeats the message's full `usage`. Counting per line overstated every figure here by 3-7x
(a Stocks job: 90 lines for 30 messages, output 407k counted for 55k real). Lines of one message
are consecutive, so a line whose message id equals the last one counted is skipped; the last id
is kept with the file's entry so an incremental read that splits a message still counts it once.
Entries from before this rule (no `v`) are re-read from the start once.

WHAT IT WOULD LIST AT (2026-10-01, David: "give a dollar amount of claude tokens ... similar to local
models"). Each day also keeps `m` = {model: [input, output, cache-write 5m, cache-write 1h, cache-read]},
the executor's model and an advisor's (Fable) under its own id, so a day's tokens can be priced at
the rate of the model that actually ran them: Opus 5.5 reads its cache at 0.05x, Fable 5.1 at
0.025x, a 1-hour cache write costs 2x input. Prices live in config/pricing.json `claude`, never here,
and they are applied when totals are built, so a price change re-prices history without a re-read.
The figure is API list price for these tokens, not the bill: the login is a flat-rate plan."""
_V = 5            # 2: one count per message; 3: session ids; 4: Eastern days, page names (09-26); 5: per-model tokens (10-01)
import json, os, re, time, glob, threading

HOME = os.path.expanduser("~")
CACHE = f"{HOME}/maintenance/state/usage_cache.json"
PRICING = f"{HOME}/maintenance/config/pricing.json"

# first-user-message prefix -> job label (order matters, first match wins)
JOB_PREFIXES = [
    ("You are the monthly DB-delta ingest", "clientco-db · wiki ingest"),
    ("# Monthly Spark Maintenance Sweep", "Mission Control · monthly sweep"),
    ("You are a headless maintenance session", "Mission Control · monthly sweep"),
    ("# Weekly Frontier Scan", "Mission Control · frontier scan"),
    ("You are a headless research session", "Mission Control · frontier scan"),
    ("You are writing a DESIGN MEMO", "Mission Control · design memo"),
    ("You are executing the green-lit experiment", "Mission Control · experiment"),
    ("Refresh the weekly candidate board", "Stocks · candidate board"),
    ("You are David's investment strategist", "Stocks · weekly digest"),
    ("You are the autonomous trading agent", "Stocks · trading session"),
    ("READ-ONLY sync of the BrokerB", "Stocks · agent sync"),
]


# job label -> work-type group (what David actually wants totals for)
GROUPS = {
    "Stocks · trading session": "Trading agent",
    "Stocks · agent sync": "Trading agent",
    "Stocks · weekly digest": "Investing research (scheduled)",
    "Stocks · candidate board": "Investing research (scheduled)",
    "clientco-db · wiki ingest": "Factory intelligence",
    "Mission Control · monthly sweep": "Platform upkeep",
    "Mission Control · frontier scan": "Platform upkeep",
    "Mission Control · design memo": "Platform upkeep",
    "Mission Control · experiment": "Platform upkeep",
}


# the project names the page uses everywhere (index.html PROJ): "HBS", "Home (~)", never "hbs",
# "general" (2026-09-26 polish: Usage was the one page that spelled them its own way)
_NICE = {"home": "Home (~)", "general": "Home (~)", "hbs": "HBS", "maintenance": "Mission Control",
         "stocks": "Stocks", "clientco-db": "clientco-db", "poker": "poker", "thesis": "thesis",
         "poker-appstore": "poker-appstore", "data-desk": "Data Desk"}


def _nice(proj):
    return _NICE.get(str(proj).lower(), proj)


def _et_day(ts):
    """The Eastern calendar day of an ISO timestamp — the dashboard reads ET (CLAUDE.md, TIME)."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(ZoneInfo("America/New_York")).strftime("%Y-%m-%d")
    except Exception:
        return ts[:10]


def _et_today(back_days=0):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo
    return (datetime.now(ZoneInfo("America/New_York")) - timedelta(days=back_days)).strftime("%Y-%m-%d")


def _classify(first_user, proj):
    fu = (first_user or "").lstrip()
    for pre, label in JOB_PREFIXES:
        if fu.startswith(pre):
            return "scheduled", label, GROUPS.get(label, "Other scheduled")
    proj = proj.split("--")[0] or "general"
    return "interactive", f"interactive · {proj}", f"Sessions — {_nice(proj)}"


def _model_id(m):
    """'claude-haiku-4-5-20251001' -> 'claude-haiku-4-5'; '' / '<synthetic>' -> None."""
    m = str(m or "").strip()
    if not m.startswith("claude-"):
        return None
    return re.sub(r"-\d{8}$", "", m)


def _add_model(d, mid, u):
    """Add one usage object's tokens to the day's per-model bucket [in, out, cw5m, cw1h, cr]. A usage
    with no TTL split (older transcripts) counts its whole cache write as 5-minute, the cheaper rate."""
    cw = u.get("cache_creation_input_tokens", 0) or 0
    split = u.get("cache_creation") or {}
    c1 = split.get("ephemeral_1h_input_tokens", 0) or 0
    c5 = split.get("ephemeral_5m_input_tokens")
    c5 = max(0, cw - c1) if c5 is None else (c5 or 0)
    row = (u.get("input_tokens", 0) or 0, u.get("output_tokens", 0) or 0, c5, c1,
           u.get("cache_read_input_tokens", 0) or 0)
    if not any(row):
        return
    b = d.setdefault("m", {}).setdefault(mid, [0, 0, 0, 0, 0])
    for i, v in enumerate(row):
        b[i] += v


_PRICE = {"sig": None, "p": None}


def prices():
    """config/pricing.json `claude`, re-read when the file changes."""
    try:
        sig = _file_sig(PRICING)
        if _PRICE["sig"] != sig:
            _PRICE.update(sig=sig, p=json.load(open(PRICING)).get("claude") or {})
    except Exception:
        _PRICE.update(sig=None, p=_PRICE["p"] or {})
    return _PRICE["p"] or {}


def _rate(mid, P):
    """(price row, matched key) for a model id: the longest `models` key that prefixes it, else default."""
    base = mid.split("@")[0]
    M = P.get("models") or {}
    keys = [k for k in M if base == k or base.startswith(k + "-")]
    if keys:
        k = max(keys, key=len)
        return M[k], k
    d = P.get("default")
    return M.get(d, {}), None


def cost_of(mid, b, P):
    """USD at list price for one per-model bucket [in, out, cw5m, cw1h, cr] -> (total, parts, matched)."""
    r, k = _rate(mid, P)
    fx = (P.get("fast") or {}).get(k or "", 1.0) if mid.endswith("@fast") else 1.0
    pin, pout = (r.get("in") or 0) * fx, (r.get("out") or 0) * fx
    pcr = r.get("cr", pin * 0.1)
    parts = {"input": b[0] * pin / 1e6, "output": b[1] * pout / 1e6,
             "cache_write": (b[2] * pin * P.get("cache_write_5m", 1.25) + b[3] * pin * P.get("cache_write_1h", 2.0)) / 1e6,
             "cache_read": b[4] * pcr / 1e6}
    return sum(parts.values()), parts, k


def _day_cost(u, P):
    """A day bucket's list price. A bucket from before per-model counting (no `m`, from a transcript
    since deleted) is priced at the default model and flagged by the caller."""
    if "m" in u:
        return sum(cost_of(mid, b, P)[0] for mid, b in u["m"].items())
    return cost_of(P.get("default") or "unknown",
                   [u.get("in", 0), u.get("out", 0), u.get("cc", 0), 0, u.get("cr", 0)], P)[0]


def _parse_file(path, proj, prev=None):
    """-> {'kind','label','group','days':{date:{'in','out','cc','cr','adv','msgs'}},'off','fu','lid','v'}

    With `prev` (this file's entry, parsed up to prev['off']), only the bytes after it are
    read. `fu` says whether the first user message has been seen: the classification is fixed
    by it, so once it is, the label never changes. `lid` is the last message id counted (one
    message = one count, see the module doc). Only complete lines are read; a line still being
    written is picked up on the next call."""
    days, fu, cls, off, lid = {}, False, None, 0, None
    if prev and "off" in prev and isinstance(prev.get("days"), dict):
        off = prev["off"]
        days = {d: dict(u) for d, u in prev["days"].items()}
        fu = bool(prev.get("fu"))
        lid = prev.get("lid")
        if fu:
            cls = (prev.get("kind"), prev.get("label"), prev.get("group"))
    first_user = None
    try:
        with open(path, "rb") as fh:
            fh.seek(off)
            data = fh.read()
    except Exception:
        data = b""
    nl = data.rfind(b"\n")
    body = data[:nl + 1] if nl >= 0 else b""
    for raw in body.split(b"\n"):
        if not raw.strip():
            continue
        try:
            j = json.loads(raw.decode("utf-8", "replace"))
        except Exception:
            continue
        try:
            t = j.get("type")
            if t == "user" and not fu:
                c = j.get("message", {}).get("content")
                if isinstance(c, list):
                    c = " ".join(b.get("text", "") for b in c if isinstance(b, dict))
                first_user = (c or "")[:120]
                fu = True
            elif t == "assistant":
                m = j.get("message", {}) or {}
                u = m.get("usage") or {}
                if not u:
                    continue
                mid = m.get("id")
                if mid and mid == lid:
                    continue                      # another content block of a message already counted
                lid = mid or lid
                ts = j.get("timestamp")
                try:
                    day = _et_day(ts) if isinstance(ts, str) else _et_today()
                except Exception:
                    day = time.strftime("%Y-%m-%d")
                d = days.setdefault(day, {"in": 0, "out": 0, "cc": 0, "cr": 0, "adv": 0, "msgs": 0})
                d["in"] += u.get("input_tokens", 0) or 0
                d["out"] += u.get("output_tokens", 0) or 0
                d["cc"] += u.get("cache_creation_input_tokens", 0) or 0
                d["cr"] += u.get("cache_read_input_tokens", 0) or 0
                fast = "@fast" if u.get("speed") == "fast" else ""
                _add_model(d, (_model_id(m.get("model")) or "unknown") + fast, u)
                for it in u.get("iterations") or ():
                    if isinstance(it, dict) and it.get("type") == "advisor_message":
                        d["adv"] = d.get("adv", 0) + sum(it.get(k, 0) or 0 for k in (
                            "input_tokens", "output_tokens", "cache_creation_input_tokens"))
                        _add_model(d, _model_id(it.get("model")) or "unknown", it)
                d["msgs"] += 1
        except Exception:
            continue
    kind, label, group = cls or _classify(first_user, proj)
    return {"kind": kind, "label": label, "group": group, "days": days,
            "off": off + len(body), "fu": fu, "lid": lid, "v": _V}


_MEM = {"sig": None, "cache": None}
_LOCK = threading.Lock()


def _file_sig(path):
    try:
        st = os.stat(path)
        return (st.st_mtime_ns, st.st_size)
    except OSError:
        return None


def usage(days_back=30):
    with _LOCK:
        return _usage(days_back)


_LEDGER = {"sig": None, "kinds": {}}


def _ledger_kinds():
    """{session id: 'scheduled' | 'interactive'} from the session ledger (claude-session-notify.sh
    writes `headless` for every session since 2026-08-12). Who ran a session is a fact there; the
    prompt-prefix guess in _classify missed every job not in JOB_PREFIXES — 302 headless sessions,
    most of Stocks, were counted as David's own (2026-09-26).

    A session's last row decides, except that a row carrying `remote_control: true` (the RC-parent
    rule, 2026-10-03) makes the session David's for good: a phone session the old argv rule
    ledgered headless and that was later resumed under the new rule is his, not a job's.

    NOTE for anyone reading state/usage_cache.json directly: an entry's stored `kind` is ONLY the
    prompt-prefix guess (_classify), fixed at parse time. The split the page shows is resolved here
    at read time; usage()['split'] reports it, with how many sessions the ledger decided (2026-10-04:
    a review counted the raw cache field, 1,701 interactive / 113 scheduled, and filed the page as
    wrong when the page already agreed with the ledger)."""
    p = f"{HOME}/maintenance/state/claude_sessions.jsonl"
    sig = _file_sig(p)
    if sig and sig == _LEDGER["sig"]:
        return _LEDGER["kinds"]
    kinds, rc = {}, set()
    try:
        with open(p, errors="replace") as fh:
            for line in fh:
                try:
                    r = json.loads(line)
                except Exception:
                    continue
                if not isinstance(r, dict):
                    continue
                sid, h = r.get("session"), r.get("headless")
                if not sid:
                    continue
                if r.get("remote_control") is True:
                    rc.add(sid)
                if isinstance(h, bool):
                    kinds[sid] = "scheduled" if h else "interactive"
    except OSError:
        pass
    for sid in rc:
        kinds[sid] = "interactive"
    _LEDGER.update(sig=sig, kinds=kinds)
    return kinds


def _proj_dir(name):
    """'-home-user-Stocks' -> 'Stocks'; a worktree folder -> its project; the home folder -> 'home'."""
    proj = name.replace("-home-user", "").strip("-") or "home"
    proj = proj.split("--claude-worktrees")[0].strip("-") or "home"
    # a project in a group folder (~/mobile-games/<project>, linked from ~/<project>, 2026-12-28) goes by its own name:
    # Claude Code files its transcripts by the real path, so 'mobile-games-sandhold' is the project 'sandhold'
    for link in glob.glob(f"{HOME}/*"):
        if os.path.islink(link) and os.path.isdir(link):
            t = os.path.realpath(link)
            if os.path.dirname(os.path.dirname(t)) == os.path.realpath(HOME) \
                    and proj == t[len(os.path.realpath(HOME)) + 1:].replace(os.sep, "-"):
                return os.path.basename(link)
    return proj


def _usage(days_back):
    if _MEM["cache"] is not None and _MEM["sig"] == _file_sig(CACHE):
        cache = _MEM["cache"]
    else:
        try:
            cache = json.load(open(CACHE))
        except Exception:
            cache = {}
    changed = False
    # ONE FILE, ONE ENTRY, keyed by its real path (2026-09-26). The 09-24 build ran test servers
    # with HOME set to scratch folders that symlink to the real ~/.claude and ~/maintenance/state,
    # so each wrote the SAME transcripts into the live cache under its own path — 16 copies,
    # 97% of what this page counted. Keys are realpaths now, a file reached twice is read once,
    # and an entry from outside the real projects root is dropped.
    root = os.path.realpath(f"{HOME}/.claude/projects") + os.sep
    for k in [k for k in cache if not k.startswith(root)]:
        del cache[k]
        changed = True
    seen = set()
    for d in glob.glob(f"{HOME}/.claude/projects/*/"):
        proj = _proj_dir(os.path.basename(d.rstrip("/")))
        # the session's own transcript, and (2026-09-26) every subagent and workflow agent it ran:
        # <sid>/subagents/**.jsonl is real Claude work on the same window — 764 MB of transcripts
        # in 30 days against 670 MB of top-level ones, none of it counted before
        for f in glob.glob(d + "*.jsonl") + glob.glob(d + "*/subagents/**/*.jsonl", recursive=True):
            key = os.path.realpath(f)
            if key in seen or not key.startswith(root):
                continue
            seen.add(key)
            try:
                st = os.stat(key)
            except Exception:
                continue
            sig = f"{int(st.st_mtime)}:{st.st_size}"
            prev = cache.get(key) or {}
            if prev.get("sig") != sig or prev.get("v") != _V:
                # grown: carry on from where the last read stopped; shrunk, unknown or counted
                # under the old per-line rule: re-read from the start
                grew = (prev.get("v") == _V and isinstance(prev.get("off"), int)
                        and st.st_size >= prev["off"])
                ent = _parse_file(key, proj, prev if grew else None)
                rel = key[len(root):].split(os.sep)
                ent["sid"] = rel[1] if len(rel) > 2 else rel[-1][:-6]   # a subagent: its session
                ent["sub"] = len(rel) > 2
                cache[key] = {"sig": sig, **ent}
                changed = True
    if changed:
        os.makedirs(os.path.dirname(CACHE), exist_ok=True)
        tmp = f"{CACHE}.{os.getpid()}.tmp"
        with open(tmp, "w") as fh:
            json.dump(cache, fh)
        os.replace(tmp, CACHE)              # a reader never sees half a file
    _MEM.update(sig=_file_sig(CACHE), cache=cache)
    # who ran it: the ledger first (by session id; a subagent inherits its session's), the prompt
    # prefix only for sessions from before the ledger. A subagent is filed under its session's
    # label, so a job's cost includes the agents it ran; it is not a session of its own.
    lk = _ledger_kinds()
    top = {e.get("sid"): e for e in cache.values() if isinstance(e, dict) and not e.get("sub")}

    def who(e, key=""):
        base = top.get(e.get("sid"), e) if e.get("sub") else e
        kind, label, group = base.get("kind"), base.get("label"), base.get("group")
        k = lk.get(e.get("sid"))
        if k == "scheduled" and kind != "scheduled":
            kind = "scheduled"
            label = str(label or "").replace("interactive · ", "headless · ", 1) or "headless"
            group = str(group or "").replace("Sessions — ", "Scheduled — ", 1) or "Other scheduled"
        elif k == "interactive" and kind != "interactive":
            # the ledger says David ran it though its first prompt looks like a job's (he pasted a
            # job prompt, or a phone session): his project's label, not the job's (2026-10-04)
            kind = "interactive"
            p = _proj_dir(key[len(root):].split(os.sep)[0]) if key.startswith(root) else "general"
            p = p.split("--")[0] or "general"
            label, group = f"interactive · {p}", f"Sessions — {_nice(p)}"
        return kind or "interactive", label or "interactive", group, ("ledger" if k else "prompt")
    # aggregate
    # `days_back` Eastern days INCLUDING today — "30 days" means 30 bars, not 31 (2026-09-26 polish)
    cutoff = _et_today(days_back - 1)
    P = prices()
    daily, jobs = {}, {}
    by_model, parts_tot, legacy_usd, legacy_days = {}, {}, 0.0, 0
    split = {"sessions": {"scheduled": 0, "interactive": 0}, "kind_from": {"ledger": 0, "prompt": 0}}
    for key, e in cache.items():
        if not isinstance(e, dict) or "days" not in e:
            continue
        kind, label, _g, src = who(e, key)
        touched = False
        for day, u in e["days"].items():
            if day < cutoff:
                continue
            touched = True
            adv = u.get("adv", 0) or 0
            proc = u["in"] + u["out"] + u["cc"] + adv
            usd = _day_cost(u, P)
            dd = daily.setdefault(day, {"scheduled": 0, "interactive": 0, "cache_read": 0, "advisor": 0,
                                        "usd_scheduled": 0.0, "usd_interactive": 0.0})
            dd[kind] += proc
            dd["cache_read"] += u["cr"]
            dd["advisor"] += adv
            dd["usd_" + kind] += usd
            jj = jobs.setdefault(label, {"kind": kind, "sessions": 0, "proc": 0,
                                         "out": 0, "cr": 0})
            jj["proc"] += proc
            jj["out"] += u["out"]
            jj["cr"] += u["cr"]
            if "m" not in u:            # no per-model split: a zero-token day (synthetic messages only), or a
                if u["in"] or u["out"] or u["cc"] or u["cr"]:   # transcript deleted before v5 read it
                    legacy_usd += usd
                    legacy_days += 1
                continue
            for mid, b in u["m"].items():
                c, parts, k = cost_of(mid, b, P)
                bm = by_model.setdefault(mid, {"model": mid, "priced_as": k, "usd": 0.0,
                                               "in": 0, "out": 0, "cw": 0, "cr": 0})
                bm["usd"] += c
                bm["in"] += b[0]
                bm["out"] += b[1]
                bm["cw"] += b[2] + b[3]
                bm["cr"] += b[4]
                for pk, pv in parts.items():
                    parts_tot[pk] = parts_tot.get(pk, 0.0) + pv
        if touched and not e.get("sub"):
            jobs[label]["sessions"] += 1        # one top-level transcript = one session
            split["sessions"][kind] += 1
            split["kind_from"][src] += 1
    # aggregate labels into work-type groups (cache entries may predate 'group' field)
    groups = {}
    for key, e in cache.items():
        if not isinstance(e, dict) or "days" not in e:
            continue
        recent = {d: u for d, u in e["days"].items() if d >= cutoff}
        if not recent:
            continue
        kind, _l, g, _src = who(e, key)
        g = g or _classify_label_fallback(e)
        gg = groups.setdefault(g, {"kind": kind, "sessions": 0, "proc": 0, "out": 0, "cr": 0, "usd": 0.0})
        gg["sessions"] += 0 if e.get("sub") else 1
        for u in recent.values():
            gg["proc"] += u["in"] + u["out"] + u["cc"] + (u.get("adv", 0) or 0)
            gg["out"] += u["out"]
            gg["cr"] += u["cr"]
            gg["usd"] += _day_cost(u, P)
    group_rows = [{"group": g, **v, "avg": v["proc"] // max(v["sessions"], 1)}
                  for g, v in groups.items()]
    group_rows.sort(key=lambda r: -r["proc"])
    rows = [{"date": k, **v} for k, v in sorted(daily.items())]
    today = _et_today()
    full = [r for r in rows if r["date"] != today]
    usd_s = sum(r["usd_scheduled"] for r in rows)
    usd_i = sum(r["usd_interactive"] for r in rows)
    cost = {
        "basis": "API list price for these tokens, not the bill (the login is a flat-rate plan)",
        "days": days_back, "from": cutoff, "to": today, "today_partial": True,
        "usd": round(usd_s + usd_i, 2), "usd_scheduled": round(usd_s, 2), "usd_interactive": round(usd_i, 2),
        # the average whole Eastern day: the window's days before today (today is still running),
        # counted whether or not anything ran on them
        "per_full_day": round(sum(r["usd_scheduled"] + r["usd_interactive"] for r in full) / max(days_back - 1, 1), 2),
        "full_days": days_back - 1,
        "parts": {k: round(v, 2) for k, v in parts_tot.items()},
        "by_model": sorted(({**v, "usd": round(v["usd"], 2)} for v in by_model.values()), key=lambda r: -r["usd"]),
        "unmatched": sorted(m for m, v in by_model.items() if not v["priced_as"]),
        "legacy_usd": round(legacy_usd, 2), "legacy_days": legacy_days,
        "prices": {"source": P.get("source"), "default": P.get("default"),
                   "cache_write_5m": P.get("cache_write_5m"), "cache_write_1h": P.get("cache_write_1h"),
                   "models": P.get("models") or {}},
    }
    for r in rows:
        r["usd_scheduled"] = round(r["usd_scheduled"], 2)
        r["usd_interactive"] = round(r["usd_interactive"], 2)
    # the interactive/scheduled split in sessions, and who decided it: the ledger's headless flag, or
    # the prompt-prefix guess for a session the ledger never saw (before 2026-08-12)
    split["usd"] = {"scheduled": round(usd_s, 2), "interactive": round(usd_i, 2)}
    return {"daily": rows, "groups": group_rows, "cost": cost, "split": split, "generated_at": int(time.time())}


def _classify_label_fallback(e):
    label = e.get("label", "")
    if e.get("kind") == "scheduled":
        return GROUPS.get(label, "Other scheduled")
    proj = label.replace("interactive · ", "").split("--")[0] or "general"
    return f"Sessions — {_nice(proj)}"


def selftest():
    """One message written as three lines counts once — also when an incremental read splits it —
    and its advisor iterations are counted apart. Throwaway files only."""
    import tempfile
    ok = True

    def check(name, cond, info=""):
        nonlocal ok
        print(("PASS " if cond else "FAIL ") + name + (f"  — {info}" if info and not cond else ""))
        ok = ok and bool(cond)

    u1 = {"input_tokens": 5, "output_tokens": 100, "cache_creation_input_tokens": 1000,
          "cache_read_input_tokens": 50000,
          "iterations": [{"type": "message"}, {"type": "advisor_message", "input_tokens": 30000,
                                               "output_tokens": 300}]}
    u2 = {"input_tokens": 1, "output_tokens": 40, "cache_creation_input_tokens": 200,
          "cache_read_input_tokens": 51000}
    ln = lambda mid, u, blk: json.dumps({"type": "assistant", "timestamp": "2026-09-26T04:31:00Z",
                                         "message": {"id": mid, "model": "claude-opus-5-5", "usage": u,
                                                     "content": [{"type": blk}]}}) + "\n"
    first = json.dumps({"type": "user", "message": {"content": "You are writing COMPANY ONE-PAGERS"}}) + "\n"
    part1 = first + ln("m1", u1, "thinking") + ln("m1", u1, "text")
    part2 = ln("m1", u1, "tool_use") + ln("m2", u2, "thinking") + ln("m2", u2, "tool_use")
    d = tempfile.mkdtemp(prefix="usage-selftest.")
    f = os.path.join(d, "t.jsonl")
    with open(f, "w") as fh:
        fh.write(part1 + part2)
    whole = _parse_file(f, "Stocks")["days"]["2026-09-26"]
    check("one message on three lines counts once", whole["msgs"] == 2 and whole["out"] == 140
          and whole["cc"] == 1200 and whole["cr"] == 101000, whole)
    check("the advisor's tokens are counted apart", whole.get("adv") == 30300, whole)
    with open(f, "w") as fh:
        fh.write(part1)
    e = _parse_file(f, "Stocks")
    with open(f, "a") as fh:
        fh.write(part2)
    inc = _parse_file(f, "Stocks", e)["days"]["2026-09-26"]
    check("an incremental read that splits a message still counts it once", inc == whole, (inc, whole))

    # list price (2026-10-01): each model's tokens at its own rate, the advisor under its own id
    m = whole.get("m") or {}
    check("tokens are kept per model; an advisor that names no model is 'unknown', never the executor's",
          m.get("claude-opus-5-5") == [6, 140, 1200, 0, 101000] and m.get("unknown") == [30000, 300, 0, 0, 0], m)
    ua = {"input_tokens": 2, "output_tokens": 10, "cache_creation_input_tokens": 300,
          "cache_creation": {"ephemeral_5m_input_tokens": 100, "ephemeral_1h_input_tokens": 200},
          "cache_read_input_tokens": 1000,
          "iterations": [{"type": "advisor_message", "model": "claude-fable-5-1", "input_tokens": 500,
                          "output_tokens": 50}]}
    dd = {}
    _add_model(dd, "claude-opus-5-5", ua)
    _add_model(dd, _model_id(ua["iterations"][0]["model"]), ua["iterations"][0])
    check("the 1-hour and 5-minute cache writes stay apart", dd["m"]["claude-opus-5-5"] == [2, 10, 100, 200, 1000], dd)
    check("an advisor is billed as its own model", dd["m"].get("claude-fable-5-1") == [500, 50, 0, 0, 0], dd)
    P = {"cache_write_5m": 1.25, "cache_write_1h": 2.0, "default": "claude-opus-5-5",
         "models": {"claude-opus-5-5": {"in": 4.0, "out": 20.0, "cr": 0.20},
                    "claude-haiku-4-5": {"in": 1.0, "out": 5.0, "cr": 0.10}},
         "fast": {"claude-opus-5-5": 2.0}}
    # 1M in $4 + 1M out $20 + 1M 5m-write $5 + 1M 1h-write $8 + 10M reads at $0.20 = $39
    c, parts, k = cost_of("claude-opus-5-5", [1e6, 1e6, 1e6, 1e6, 1e7], P)
    check("Opus 5.5 at list: writes 1.25x/2x input, reads at its own $0.20", abs(c - 39.0) < 1e-9 and k == "claude-opus-5-5",
          (c, parts))
    check("fast mode doubles in and out only", abs(cost_of("claude-opus-5-5@fast", [1e6, 1e6, 0, 0, 0], P)[0] - 48.0) < 1e-9)
    check("a dated id finds its family", _model_id("claude-haiku-4-5-20251001") == "claude-haiku-4-5"
          and _rate("claude-haiku-4-5", P)[1] == "claude-haiku-4-5")
    check("an unknown model is priced at the default and named unmatched",
          _rate("claude-newthing-9", P) == (P["models"]["claude-opus-5-5"], None))
    check("a synthetic message adds no model row", _model_id("<synthetic>") is None)

    # a real home, a scratch "home" that symlinks to it (the 09-24 test servers), a subagent, a ledger
    global HOME, CACHE
    saved = (HOME, CACHE, dict(_MEM), dict(_LEDGER))
    try:
        HOME = os.path.join(d, "grp")
        os.makedirs(os.path.join(HOME, "games", "puzzle"))
        os.symlink(os.path.join(HOME, "games", "puzzle"), os.path.join(HOME, "puzzle"))
        check("a project in a group folder goes by its own name", [_proj_dir(x) for x in (
            "-home-user-games-puzzle", "-home-user-games-puzzle--claude-worktrees-a", "-home-user-puzzle",
            "-home-user-games", "-home-user-Stocks", "-home-user")]
            == ["puzzle", "puzzle", "puzzle", "games", "Stocks", "home"])
        real = os.path.join(d, "real")
        pdir = os.path.join(real, ".claude", "projects", "-home-user-Stocks")
        os.makedirs(os.path.join(pdir, "s1", "subagents", "workflows", "wf1"))
        os.makedirs(os.path.join(real, "maintenance", "state"))
        with open(os.path.join(pdir, "s1.jsonl"), "w") as fh:
            fh.write(part1 + part2)
        with open(os.path.join(pdir, "s2.jsonl"), "w") as fh:
            fh.write(json.dumps({"type": "user", "message": {"content": "hello"}}) + "\n" + ln("m9", u2, "text"))
        with open(os.path.join(pdir, "s1", "subagents", "workflows", "wf1", "agent-a.jsonl"), "w") as fh:
            fh.write(json.dumps({"type": "user", "message": {"content": "review this"}}) + "\n" + ln("m7", u2, "text"))
        with open(os.path.join(real, "maintenance", "state", "claude_sessions.jsonl"), "w") as fh:
            fh.write(json.dumps({"session": "s1", "headless": True}) + "\n"
                     + json.dumps({"session": "s2", "headless": False}) + "\n")
        fake = os.path.join(d, "fake")
        os.makedirs(fake)
        for n in (".claude", "maintenance"):
            os.symlink(os.path.join(real, n), os.path.join(fake, n))
        CACHE = os.path.join(real, "maintenance", "state", "usage_cache.json")
        _MEM.update(sig=None, cache=None)
        _LEDGER.update(sig=None, kinds={})
        HOME = fake                                   # the test server's view first ...
        _usage(3650)
        HOME = real                                   # ... then the live one, same cache file
        r = _usage(3650)
        keys = list(json.load(open(CACHE)))
        check("a scratch home that symlinks to the real one adds no second copy",
              len(keys) == 3 and all(k.startswith(os.path.realpath(real)) for k in keys), keys)
        day = r["daily"][0]
        check("the ledger decides who ran it: the headless session and its subagent are scheduled, "
              "the other is yours", day["scheduled"] == 1105 + 30300 + 241 + 241 and day["interactive"] == 241,
              day)
        check("a subagent is not a session of its own", sum(g["sessions"] for g in r["groups"]) == 2, r["groups"])
        with open(CACHE) as fh:
            c = json.load(fh)
        c["/elsewhere/.claude/projects/x/old.jsonl"] = {"days": {"2026-09-26": {"in": 9, "out": 9, "cc": 9, "cr": 0,
                                                                              "msgs": 1}}, "kind": "interactive"}
        with open(CACHE, "w") as fh:
            json.dump(c, fh)
        _MEM.update(sig=None, cache=None)
        r2 = _usage(3650)
        check("an entry from outside the real projects root is dropped", r2["daily"] == r["daily"]
              and "/elsewhere/.claude/projects/x/old.jsonl" not in json.load(open(CACHE)))

        # who ran it, case by case (2026-10-04, memo wa-cost-attribution ask 1): the ledger's headless
        # flag first, remote_control over it, the prompt guess only for a session the ledger never saw
        r3 = os.path.join(d, "r3")
        p3 = os.path.join(r3, ".claude", "projects", "-home-user-Stocks")
        os.makedirs(os.path.join(p3, "h1", "subagents"))
        os.makedirs(os.path.join(r3, "maintenance", "state"))
        tr = lambda prompt, mid: (json.dumps({"type": "user", "message": {"content": prompt}}) + "\n"
                                  + ln(mid, u2, "text"))
        files = {"h1.jsonl": tr("hello, a job with no known prefix", "a1"),             # ledger headless
                 os.path.join("h1", "subagents", "agent-x.jsonl"): tr("look at this", "a2"),  # its subagent
                 "u1.jsonl": tr("hi", "a3"),                                           # not in ledger: yours
                 "u2.jsonl": tr("Refresh the weekly candidate board now", "a4"),       # not in ledger: a job
                 "rc1.jsonl": tr("from the phone", "a5"),                              # RC beats headless
                 "i1.jsonl": tr("Refresh the weekly candidate board, by hand", "a6")}  # ledger says yours
        for n, body in files.items():
            with open(os.path.join(p3, n), "w") as fh:
                fh.write(body)
        with open(os.path.join(r3, "maintenance", "state", "claude_sessions.jsonl"), "w") as fh:
            for row in ({"session": "h1", "headless": True}, {"session": "rc1", "headless": True},
                        {"session": "rc1", "headless": True, "remote_control": True},
                        {"session": "rc1", "headless": True}, {"session": "i1", "headless": False}):
                fh.write(json.dumps(row) + "\n")
        HOME, CACHE = r3, os.path.join(r3, "maintenance", "state", "usage_cache.json")
        _MEM.update(sig=None, cache=None)
        _LEDGER.update(sig=None, kinds={})
        r = _usage(3650)
        lk = _ledger_kinds()
        check("a session the ledger marks headless is scheduled, though its prompt matches no job",
              lk.get("h1") == "scheduled", lk)
        check("remote_control on any of its rows makes a session David's", lk.get("rc1") == "interactive", lk)
        sp = r.get("split") or {}
        check("split: h1 + u2 scheduled, u1 + rc1 + i1 interactive; the subagent is no session",
              sp.get("sessions") == {"scheduled": 2, "interactive": 3}, sp)
        check("split: three decided by the ledger (h1, rc1, i1), the two it never saw fell back to the prompt"
              " guess (u1, u2), and the subagent is not counted", sp.get("kind_from") == {"ledger": 3, "prompt": 2}, sp)
        g = {x["group"]: x for x in r["groups"]}
        check("the headless session's subagent inherits scheduled (its tokens are in the job's group)",
              g.get("Scheduled — Stocks", {}).get("proc") == 241 * 2
              and g.get("Scheduled — Stocks", {}).get("sessions") == 1, g)
        check("an unknown session with a job's prompt falls back to that job",
              g.get("Investing research (scheduled)", {}).get("sessions") == 1, g)
        check("a job-looking prompt the ledger calls David's is filed under his project, not the job",
              g.get("Sessions — Stocks", {}).get("sessions") == 3
              and g.get("Sessions — Stocks", {}).get("kind") == "interactive", g)
        day = r["daily"][0]
        check("daily: scheduled = h1 + its subagent + u2, interactive = u1 + rc1 + i1",
              day["scheduled"] == 241 * 3 and day["interactive"] == 241 * 3, day)
    finally:
        HOME, CACHE = saved[0], saved[1]
        _MEM.clear(); _MEM.update(saved[2])
        _LEDGER.clear(); _LEDGER.update(saved[3])
    return ok


if __name__ == "__main__":
    import sys
    a = sys.argv[1:]
    if a == ["selftest"]:
        sys.exit(0 if selftest() else 1)
    if a:                       # an argument it does not know is never the live job (CLAUDE.md, 2026-10-03)
        print(f"usage.py: unknown argument(s) {a!r}; usage: usage.py [selftest]", file=sys.stderr)
        sys.exit(2)
    print(json.dumps(usage(), indent=1)[:2000])
