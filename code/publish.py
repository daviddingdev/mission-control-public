#!/usr/bin/env python3
"""Public mirrors of the private projects — the resume layer. Zero Claude tokens to run.

David, 2026-08-18: every project should have a public counterpart that shows technical depth
without any private information, so the work is visible to the world without exposing the
money, the data, or the box.

The rule that makes this safe: **a public repo is AUTHORED, never mirrored.** Nothing is
copied out of a private repo except files on an explicit allowlist, and everything — authored
prose included — passes a scanner before it can be published. A sync would eventually leak;
a written description of a system cannot leak what it never contained.

The scanner is built from the box's real secrets (ntfy topics read from config, the tailnet
names, the home path, the researched tickers, the sudo password), not from memory. It is a
hard gate: `publish` refuses on any hit and prints the offending line.

Private repos are never touched. This writes only under ~/public/<repo>/, creates its own
git repo there, and pushes to its own remote. It never adds a remote to a private repo,
never reads a gitignored path, and never runs a command inside a project checkout.

    publish.py scan [repo]      run the leak scanner over the built content
    publish.py scan-source [repo]   the same scanner over the SOURCE files in place (the allowlisted
                                code, pseudonymised as build would, and the authored public/<repo>/
                                text); read-only, nothing built; exit 1 on a hit, 2 on a bad argument
    publish.py build [repo]     render the templates into ~/public/<repo>/
    publish.py publish [repo]   build + scan + create/push the public GitHub repo
    publish.py refresh          the daily job: re-copy every allowlisted file from the
                                private repos, scan, publish only what is clean, and
                                QUARANTINE (never publish) a file that started leaking
    publish.py candidates       files in the private repos that would scan clean and are
                                not published yet — the "you wrote something worth showing"
                                report
    publish.py status           what exists, what is held back and why
  publish and refresh take --dry (= --dry-run); any other argument to them exits 2 and publishes
  nothing (2026-10-03: until then `publish --dry-run` was a live publish).

Keeping it current is the hard half. The projects change daily, and a public repo that
describes last month's system is worse for its purpose than no repo. So the split is:

  * CODE tracks automatically. Allowlisted files are re-copied verbatim every day and
    republished if they still scan clean. Nothing to remember.
  * A file that starts leaking is quarantined, not published, and raises a finding. The
    daily scan is the tripwire: private content can arrive in an already-published file
    long after anyone thought about publishing.
  * PROSE is authored, so it is never auto-written — the audit only flags it as stale once
    the project has moved far enough ahead of its written overview.
  * NEW publishable code is proposed, never auto-added: `candidates` lists files that would
    pass, and a human decides whether they belong in a public repo at all.
"""
import json
import os
import ast
import re
import shutil
import subprocess
import time
import sys
from datetime import datetime, timezone

# cron's PATH is /usr/bin:/bin and does NOT include ~/.local/bin, where gh lives. (`claude`
# survives because it also has a /usr/bin symlink; gh does not.) Calling bare "gh" killed this
# job every morning from 2026-08-20 to 08-29 with FileNotFoundError. Resolve it once, here.
GH = shutil.which("gh") or os.path.expanduser("~/.local/bin/gh")

HOME = os.path.expanduser("~")
MC = os.path.join(HOME, "maintenance")
CFG = os.path.join(MC, "config/public_repos.json")


def cfg():
    with open(CFG) as f:
        return json.load(f)


def root():
    return os.path.expanduser(cfg().get("root", "~/public"))


# ---------------------------------------------------------------- the gate

SECRETS = os.path.join(HOME, ".secrets")


def _secret_values():
    """(why, value) for every credential in ~/.secrets — one per non-empty line, README
    skipped. Read at call time so the values never appear in this (published) file."""
    out = []
    try:
        names = sorted(os.listdir(SECRETS))
    except OSError:
        return out
    for fn in names:
        if fn.lower().startswith("readme") or fn.startswith("."):
            continue
        try:
            with open(os.path.join(SECRETS, fn), errors="replace") as f:
                for line in f:
                    v = line.strip()
                    if len(v) >= 6:
                        out.append((f"credential from ~/.secrets/{fn}", v))
                        # a Google app password is stored joined but shown (and pasted) as 4 groups of 4:
                        # both forms are the credential (bin/keys.py, 2026-11-01)
                        alt = v.replace(" ", "") if " " in v else (
                            " ".join(v[i:i + 4] for i in range(0, 16, 4)) if len(v) == 16 and v.isalpha() and v.islower() else "")
                        if len(alt) >= 6:
                            out.append((f"credential from ~/.secrets/{fn}", alt))
        except OSError:
            continue
    return out


def denylist(repo=None):
    """Every string that must never reach a public repo, assembled from the live box.

    Some rules are global (paths, credentials, the client's identity) and some are
    scoped: a dollar figure means an account balance in the investing repo and a bet size
    in the poker ones, so the rule that guards the first must not gag the second. A rule
    is skipped only where it is *meaningless*, never where it is merely inconvenient.
    """
    pats = []

    def add(p, why, except_repos=(), flags=re.I):
        if repo and repo in except_repos:
            return
        pats.append((re.compile(p, flags), why))
    add(r"/home/user", "absolute home path")
    # Credentials come from ~/.secrets at run time and never live in this file. Until
    # 2026-09-23 the sudo password sat here as a literal, and because this file is on the
    # public allowlist it shipped to mission-control-public for five weeks: the r"\b...\b"
    # pattern could not match its own source line (no word boundary after the backslash-b),
    # so the scanner was blind to the one copy it was carrying. A raw substring, not a
    # word-bounded regex, so a credential is caught wherever it sits in a line.
    for why, value in _secret_values():
        add(re.escape(value), why, flags=0)
    add(r"<host>|<tailnet>", "tailnet identity")
    add(r"userstudent@gmail\.com", "personal email")
    add(r"\bdd-[a-z-]+-spark-[0-9a-f]{6}\b", "ntfy topic pattern")
    try:
        ch = json.load(open(os.path.join(MC, "config/ntfy.json"))).get("channels", {})
        for t in set(ch.values()):
            add(re.escape(t), "live ntfy topic")
    except Exception:
        pass
    for word, spec in cfg().get("deny", {}).items():
        why = spec if isinstance(spec, str) else spec.get("why", "")
        exc = () if isinstance(spec, str) else tuple(spec.get("except_repos", []))
        # Same word-boundary rule the pseudonymiser uses for short/all-digit keys. Without
        # it the two halves disagree: "ERP-A" inside AU8x is (correctly) left unmasked and then
        # flagged as a leak, so a file is quarantined for a token nobody would recognise.
        body = re.escape(word) if word.isalnum() else word
        if word.isalnum() and (len(word) <= 4 or word.isdigit()):
            body = r"\b" + body + r"\b"
        add(body, why, exc)
    # tickers actually researched or held — naming them exposes the book
    try:
        held = sorted({d.split("-")[-1] for d in os.listdir(os.path.join(HOME, "Stocks"))
                       if "-" in d and d.split("-")[-1].isupper()
                       and os.path.isdir(os.path.join(HOME, "Stocks", d))})
        # tickers that are also plain identifiers (config, with the false positive named)
        common = set((cfg().get("ticker_common_words") or {}).get("words", []))
        held = [t for t in held if t not in common]
        if held:
            # Research subjects are public companies; naming one says what was studied, not
            # what is owned. Allowed where the repo is about the research itself (David,
            # 2026-08-18) and still blocked everywhere else, where a ticker has no business
            # appearing at all and its presence is a signal something leaked.
            # CASE-SENSITIVE (2026-09-01): the AppLovin teardown created a Stocks research folder for that ticker and the
            # case-insensitive match then quarantined 26 files across four repos for the word
            # "app" — 12 days of a high finding nobody could act on. A ticker is upper-case
            # by construction; a lower-case hit is prose, not a leak.
            add(r"\b(" + "|".join(held) + r")\b", "researched ticker",
                tuple(cfg().get("ticker_ok_repos", [])), flags=0)
    except Exception:
        pass
    return pats


def _private_paths(project_dir):
    """{catalog id: relative path} for everything this project declared private. Reading the
    catalog here is its second use of the same declaration — the project says "private" once
    and both the backup rule and the publish gate honour it."""
    out = {}
    try:
        sys.path.insert(0, os.path.join(MC, "bin"))
        import catalog as _catalog
        for e in _catalog.index().values():
            if e.get("private") and e.get("project_dir") == project_dir:
                out[e["id"]] = e["path"]
    except Exception:
        pass
    return out


def _secret_rule(why):
    """Rules whose match IS a secret: a hit on one says where and why, never what."""
    return why.startswith("credential") or "ntfy topic" in why


def scan_text(text, pats, where=""):
    """Every denylisted string, as {where, line, why, match, text}. A credential or ntfy-topic
    hit is reported as `<redacted>` and masked inside `text` too (2026-09-24): the scan's own
    output carried the sudo password into the janitor's census and findings, /api/status and
    the Overview for a day — the scanner that guards the secret was the thing echoing it. The
    location and the rule are all anyone needs to act on a hit."""
    secret = [rx for rx, why in pats if _secret_rule(why)]
    hits = []
    for i, line in enumerate(text.splitlines(), 1):
        for rx, why in pats:
            m = rx.search(line)
            if m:
                shown = line
                for srx in secret:
                    shown = srx.sub("<redacted>", shown)
                hits.append({"where": where, "line": i, "why": why,
                             "match": "<redacted>" if _secret_rule(why) else m.group(0)[:40],
                             "text": shown.strip()[:110]})
    return hits


def scan(repo=None):
    hits = []
    for name, spec in cfg()["projects"].items():
        if repo and spec["repo"] != repo and name != repo:
            continue
        pats = denylist(spec["repo"])
        d = os.path.join(root(), spec["repo"])
        if not os.path.isdir(d):
            continue
        for base, dirs, files in os.walk(d):
            dirs[:] = [x for x in dirs if x != ".git"]
            for fn in files:
                p = os.path.join(base, fn)
                try:
                    hits += scan_text(open(p, errors="replace").read(), pats,
                                      os.path.relpath(p, root()))
                except Exception:
                    pass
    return hits


def scan_source(repo=None, conf=None, home=None, mc=None):
    """The leak scan over what WOULD be published, read where it lives: every allowlisted file
    pseudonymised exactly as build() does, plus the authored text under maintenance/public/<repo>/.
    Writes nothing. Repos held from publishing are skipped unless named. `where` is
    "<project>/<path>" so the hit points at the file to fix, not at a copy.
    2026-12-24 (memo maintenance_lead-work-leak-scan-at-commit): a comment in an allowlisted
    file named a researched ticker, and nothing saw it until the next morning's refresh had to
    pull the file from the public repo. This sees it the day it is written."""
    conf, home, mc = conf or cfg(), home or HOME, mc or MC
    hits = []
    for name, spec in conf["projects"].items():
        if repo and spec["repo"] != repo and name != repo:
            continue
        if not repo and not spec.get("publish"):
            continue
        pats = denylist(spec["repo"])
        for entry in spec.get("include_code", []):
            rel = entry if isinstance(entry, str) else entry["from"]
            try:
                text = pseudonymize(open(os.path.join(home, name, rel), errors="replace").read())[0]
            except OSError:
                continue                        # build() reports a missing allowlisted file
            hits += scan_text(text, pats, f"{name}/{rel}")
        src = os.path.join(mc, "public", spec["repo"])
        for base, dirs, files in os.walk(src) if os.path.isdir(src) else []:
            dirs[:] = [x for x in dirs if x != ".git"]
            for fn in files:
                fp = os.path.join(base, fn)
                try:
                    hits += scan_text(open(fp, errors="replace").read(), pats,
                                      "maintenance/" + os.path.relpath(fp, mc))
                except OSError:
                    pass
    return hits


def _scan_source_argv(rest, conf=None):
    """-> (repo or None, error). `scan-source [repo]`: one optional known repo, no flags."""
    if len(rest) > 1:
        return None, "takes at most one repo"
    if rest and rest[0].startswith("-"):
        return None, f"unknown argument {rest[0]!r}"
    if rest:
        known = {n for n in (conf or cfg())["projects"]} | {s["repo"] for s in (conf or cfg())["projects"].values()}
        if rest[0] not in known:
            return None, f"unknown repo {rest[0]!r}"
    return (rest[0] if rest else None), ""


# ---------------------------------------------------------------- pseudonyms

def pseudonyms():
    return {k: v for k, v in cfg().get("pseudonyms", {}).get("map", {}).items()
            if not k.startswith("_")}


def _match_case(src, repl):
    """Keep the shape the original had: AGGREGATORA -> AGGREGATORA, aggregatora -> aggregatora."""
    if src.isupper() and len(src) > 1:
        return repl.upper()
    if src.islower():
        return repl.lower()
    return repl


def pseudonymize(text):
    """Replace personal identifiers with stable stand-ins, longest key first so a compound
    name is masked before its own substring is.

    Case-insensitive and NOT word-bounded, because in code these names live inside
    identifiers: `aggregatora_client_id`, `brokerb-trading`, `jpm_pos`. A word-bounded
    pass renamed the class and left the module import beside it, which is worse than not
    masking at all — it looks deliberate and is half done.

    This is the only transformation the publisher makes, and it is why the scanner runs
    AFTER it: a variant this map misses still trips the denylist and quarantines the file,
    so the gate does not depend on this function being complete.
    """
    n = 0
    for k in sorted(pseudonyms(), key=len, reverse=True):
        repl = pseudonyms()[k]
        # Short or all-digit keys get word boundaries: masking "ERP-A" or an account suffix by
        # bare substring would corrupt any longer token that happens to contain them. Longer
        # names stay unbounded, which is what lets `aggregatora_client_id` be masked whole.
        body = re.escape(k)
        if k.isalnum() and (len(k) <= 4 or k.isdigit()):
            body = r"\b" + body + r"\b"
        pat = re.compile(body, re.I if k[0].isalpha() else 0)
        text, hits = pat.subn(lambda m: _match_case(m.group(0), repl), text)
        n += hits
    return text, n


# ---------------------------------------------------------------- build

def _held_retired(name, spec, home=None):
    """A held repo (`publish: false`) whose source folder ~/<name> is gone (retired to
    ~/archive). The nightly build skips it: rebuilding it printed 16 `missing allowlisted
    file` lines a night and rewrote a clone nothing will publish (2026-11-29, poker)."""
    return not spec.get("publish") and not os.path.isdir(os.path.join(home or HOME, name))


def build(repo=None):
    """Render each project's authored content. Templates live in config/public_repos.json;
    allowlisted code files are copied verbatim (and then scanned like everything else).
    With no repo, a held repo whose source is retired is skipped; by name it still builds."""
    made = []
    for name, spec in cfg()["projects"].items():
        if repo and spec["repo"] != repo and name != repo:
            continue
        if not repo and _held_retired(name, spec):
            print(f"  held, source retired: {spec['repo']}")
            continue
        d = os.path.join(root(), spec["repo"])
        os.makedirs(d, exist_ok=True)
        src = os.path.join(MC, "public", spec["repo"])
        if os.path.isdir(src):
            for base, _, files in os.walk(src):
                for fn in files:
                    rel = os.path.relpath(os.path.join(base, fn), src)
                    out = os.path.join(d, rel)
                    os.makedirs(os.path.dirname(out), exist_ok=True)
                    if fn.endswith((".md", ".svg", ".d2", ".mmd")):
                        text = open(os.path.join(base, fn), errors="replace").read()
                        text = text.replace("{{updated}}", f"{datetime.now(timezone.utc):%B %Y}")
                        open(out, "w").write(text)
                    else:
                        shutil.copy2(os.path.join(base, fn), out)
        # prune first: a file dropped from the allowlist must LEAVE the public repo.
        # Without this, un-publishing something is silent and ineffective — the copy just
        # stops being refreshed while staying online, which is the worst of both.
        keep = {os.path.join(d, (e if isinstance(e, str) else e.get("to"))
                             or os.path.join("code", os.path.basename(e["from"])))
                for e in spec.get("include_code", [])}
        code_dir = os.path.join(d, "code")
        for base, _, files in os.walk(code_dir) if os.path.isdir(code_dir) else []:
            for fn in files:
                fp = os.path.join(base, fn)
                if fn != "README.md" and fp not in keep:
                    os.unlink(fp)
                    print(f"  pruned (no longer allowlisted): {os.path.relpath(fp, root())}")

        private = _private_paths(name)
        for entry in spec.get("include_code", []):
            rel, dest = (entry, None) if isinstance(entry, str) else (entry["from"], entry.get("to"))
            src_f = os.path.join(HOME, name, rel)
            if not os.path.exists(src_f):
                print(f"  ! missing allowlisted file: {rel}")
                continue
            # A dataset the project declared `private: true` can never be an allowlisted
            # file, however it got onto the list. The scanner catches private STRINGS; this
            # catches a private FILE, which is the failure that would matter.
            hit = next((cid for cid, p in private.items()
                        if rel == p or rel.startswith(p.rstrip("/") + "/")), None)
            if hit:
                print(f"  ! REFUSED {rel}: declared private in the data catalog ({hit})")
                continue
            out = os.path.join(d, dest or os.path.join("code", os.path.basename(rel)))
            os.makedirs(os.path.dirname(out), exist_ok=True)
            text, masked = pseudonymize(open(src_f, errors="replace").read())
            open(out, "w").write(text)
            if masked and out.endswith(".py"):
                # a substitution must never ship code that no longer parses
                try:
                    ast.parse(text)
                except SyntaxError as e:
                    os.unlink(out)
                    print(f"  ! pseudonymising broke {rel} ({e.msg} line {e.lineno}) — not published")
        made.append(spec["repo"])
    return made


# ---------------------------------------------------------------- publish

def _git(d, *args, check=True):
    r = subprocess.run(["git", "-C", d] + list(args), capture_output=True, text=True, timeout=120)
    if check and r.returncode != 0 and "nothing to commit" not in r.stdout:
        raise RuntimeError(f"git {' '.join(args)}: {r.stderr.strip()[:160]}")
    return r.stdout.strip()


def publish(repo=None, dry=False, rebuild=True):
    # refresh() builds once, quarantines, then publishes with rebuild=False: a rebuild here would
    # copy the quarantined file straight back and refuse the whole repo (poker-appstore-public,
    # refused 10-13..10-16 while the log said "updated").
    if rebuild:
        build(repo)
    hits = scan(repo)
    if hits:
        print(f"REFUSED — {len(hits)} leak(s):")
        for h in hits[:20]:
            print(f"  {h['where']}:{h['line']}  [{h['why']}] {h['match']}")
            print(f"     {h['text']}")
        return 1
    print("scan clean")
    for name, spec in cfg()["projects"].items():
        if repo and spec["repo"] != repo and name != repo:
            continue
        if not spec.get("publish"):
            print(f"  held back: {spec['repo']} — {spec.get('hold_reason', 'publish=false')}")
            continue
        d = os.path.join(root(), spec["repo"])
        if not os.path.isdir(os.path.join(d, ".git")):
            _git(d, "init", "-q", "-b", "main")
        _git(d, "add", "-A")
        if _git(d, "status", "--porcelain"):
            _git(d, "-c", "user.name=David Ding", "-c", "user.email=userdev@users.noreply.github.com",
                 "commit", "-q", "-m", spec.get("commit_msg", "Update public overview"))
        if dry:
            print(f"  dry: would publish {spec['repo']}")
            continue
        exists = subprocess.run([GH, "repo", "view", f"userdev/{spec['repo']}"],
                                capture_output=True, text=True).returncode == 0
        if not exists:
            subprocess.run([GH, "repo", "create", spec["repo"], "--public",
                            "-d", spec.get("description", "")[:350], "--source", d,
                            "--remote", "origin", "--push"], check=True, timeout=180)
            print(f"  created + pushed {spec['repo']}")
        else:
            if "origin" not in _git(d, "remote"):
                _git(d, "remote", "add", "origin",
                     f"https://github.com/userdev/{spec['repo']}.git")
            _git(d, "push", "-q", "-u", "origin", "main")
            print(f"  pushed {spec['repo']}")
    return 0


# ONE-SHOT RESYNC (2026-10-13, decision:78c907fe, David: "Reset the local copy for me"). A ~/public clone that has
# drifted from its live remote (auto-made commits ahead, a page pushed from elsewhere behind) can never push fast-forward.
# state/publish_resync.json names {repo: {"decision": "<id>"}}; refresh resets that clone to origin/main ONLY when the id
# is a David answer in state/decisions.jsonl, then builds over it and pushes as usual: fast-forward, never forced. The
# entry is consumed after the reset. Files outside code/ that the remote has (support/, privacy/) survive the build.
RESYNC = os.path.join(MC, "state/publish_resync.json")


def _resync_ok(rec, decisions_lines):
    """-> True when rec names a decision id that David answered (an exec claude/code row by id, not by policy)."""
    did = (rec or {}).get("decision") if isinstance(rec, dict) else None
    if not did:
        return False
    for ln in decisions_lines:
        try:
            e = json.loads(ln)
        except Exception:
            continue
        if e.get("id") == did and e.get("by", "david") == "david" and e.get("option"):
            return True
    return False


def _resync(dry=False):
    try:
        todo = json.load(open(RESYNC))
    except Exception:
        return []
    try:
        lines = open(os.path.join(MC, "state/decisions.jsonl")).read().splitlines()
    except Exception:
        lines = []
    done = []
    for repo, rec in list(todo.items()):
        d = os.path.join(root(), repo)
        if not os.path.isdir(os.path.join(d, ".git")) or not _resync_ok(rec, lines):
            print(f"  resync {repo}: skipped (no clone, or decision {rec!r} is not a David answer)")
            continue
        if dry:
            print(f"  dry: would reset {repo} to origin/main ({rec['decision']})")
            continue
        _git(d, "fetch", "-q", "origin", "main")
        was = _git(d, "rev-parse", "--short", "HEAD")
        _git(d, "reset", "-q", "--hard", "origin/main")
        print(f"  resync {repo}: reset {was} -> {_git(d, 'rev-parse', '--short', 'HEAD')} = origin/main "
              f"(decision:{rec['decision']})")
        todo.pop(repo)
        done.append(repo)
    if done:
        with open(RESYNC, "w") as fh:
            json.dump(todo, fh, indent=1)
    return done


# AUTO RESYNC (2026-11-29, David: "none of these really need me ... these are all you are able to do urself"). The
# one-shot resync above waited on a David answer, and the same drift came back (10-13, then 11-21..29: the landing
# page pushed from the Mac while the box made its own build commits). A reset is safe, and needs nobody, when BOTH
# hold: every local commit origin lacks is this build's own (its commit_msg, so the next build makes it again), and
# every file origin changed since the fork is already in the authored copy byte for byte, or is not in it at all
# (the build never touches it). Then the clone is reset to origin/main and the build pushes fast-forward, never
# forced. Anything else stays STUCK and names the file to carry into maintenance/public/<repo>/: a lead's fix.
def _auto_resync_why(d, spec, src):
    """-> (ok, line). ok when resetting clone d to origin/main loses nothing (see AUTO RESYNC above)."""
    if not _git(d, "rev-parse", "-q", "--verify", "refs/remotes/origin/main", check=False):
        return False, "no origin/main"
    ahead = _git(d, "rev-list", "origin/main..HEAD", check=False).split()
    behind = int(_git(d, "rev-list", "--count", "HEAD..origin/main", check=False) or 0)
    if not ahead or not behind:
        return False, "not diverged"
    msg = spec.get("commit_msg", "Update public overview")
    own = [c for c in ahead if _git(d, "log", "-1", "--format=%s", c, check=False) == msg]
    if len(own) != len(ahead):
        return False, f"{len(ahead) - len(own)} local commit(s) are not this build's own ('{msg}')"
    base = _git(d, "merge-base", "HEAD", "origin/main", check=False)
    for p in _git(d, "diff", "--name-only", base, "origin/main", check=False).splitlines():
        a = os.path.join(src, p)
        if p.startswith("code/") or not os.path.isfile(a):
            continue                                    # code/ is rebuilt from the allowlist; the rest is untouched
        live = subprocess.run(["git", "-C", d, "show", f"origin/main:{p}"], capture_output=True, timeout=60).stdout
        if open(a, "rb").read() != live:
            return False, f"origin has a newer {p} than the authored copy: carry it into maintenance/public/{os.path.basename(d)}/"
    return True, f"{len(ahead)} build commit(s) ahead, origin {behind} ahead, every file origin changed is in the authored copy"


def _auto_resync(dry=False):
    """Reset each published clone that _auto_resync_why() proves safe. -> [repo, ...] reset (or that would be)."""
    done = []
    for name, spec in cfg()["projects"].items():
        d = os.path.join(root(), spec["repo"])
        if not spec.get("publish") or not os.path.isdir(os.path.join(d, ".git")) or _git(d, "status", "--porcelain", check=False):
            continue
        if "origin" not in _git(d, "remote", check=False):
            continue
        _git(d, "fetch", "-q", "origin", "main", check=False)
        ok, why = _auto_resync_why(d, spec, os.path.join(MC, "public", spec["repo"]))
        if not ok:
            if why not in ("no origin/main", "not diverged"):
                print(f"  auto-resync {spec['repo']}: not safe, left as it is ({why})")
            continue
        if dry:
            print(f"  dry: would auto-resync {spec['repo']} to origin/main ({why})")
        else:
            was = _git(d, "rev-parse", "--short", "HEAD")
            _git(d, "reset", "-q", "--hard", "origin/main")
            print(f"  auto-resync {spec['repo']}: reset {was} -> {_git(d, 'rev-parse', '--short', 'HEAD')} = origin/main ({why})")
        done.append(spec["repo"])
    return done


def _stuck(d):
    """A clean clone whose commits never reached origin (memo maintenance_lead-work-refresh-stuck-push, 2026-11-26).

    publish() commits before it pushes, so a refused push leaves the tree clean and every later refresh used to skip
    the repo as "nothing moved" and print 0 failed (poker-appstore-public, 11-24..26). Local refs only, no fetch:
    origin/main is as of the last push or fetch. Returns None, or a line naming it stuck (and diverged when origin is
    ahead too)."""
    if "origin" not in _git(d, "remote", check=False):
        return None
    if not _git(d, "rev-parse", "-q", "--verify", "refs/remotes/origin/main", check=False):
        return None
    ahead = int(_git(d, "rev-list", "--count", "origin/main..HEAD", check=False) or 0)
    if not ahead:
        return None
    behind = int(_git(d, "rev-list", "--count", "HEAD..origin/main", check=False) or 0)
    return (f"{ahead} commit(s) ahead of origin/main, never pushed"
            + (f"; diverged: origin is {behind} ahead and the auto-resync could not prove a reset safe "
               "(the log line above says why; carrying the file in is maintenance_lead's fix)" if behind else ""))


def refresh(dry=False):
    """Re-sync the allowlisted code, then publish what is still clean.

    This is the answer to "the projects change every day and the public repos will rot."
    It runs after the back-office pass and needs no input: the allowlist is the contract,
    verbatim copying is the mechanism, and the scanner is the gate. The one thing it will
    never do is publish something that newly fails the scan — that file is quarantined and
    reported, because the failure mode to design against is a private detail arriving in a
    file that was safe when somebody last looked at it.
    """
    _resync(dry=dry)
    _auto_resync(dry=dry)
    build()
    quarantined, changed, failed = [], [], []
    for name, spec in cfg()["projects"].items():
        if not spec.get("publish"):
            continue
        repo, d = spec["repo"], os.path.join(root(), spec["repo"])
        hits = [h for h in scan(repo)]
        if hits:
            for h in hits:                      # remove the offending file, keep the repo
                f = os.path.join(root(), h["where"])
                if os.path.exists(f) and "/code/" in f:
                    os.unlink(f)
                    quarantined.append({"file": h["where"], "why": h["why"], "match": h["match"]})
            if [h for h in scan(repo)]:
                print(f"  {repo}: still leaking after quarantine — NOT published")
                continue
        if os.path.isdir(os.path.join(d, ".git")) and not _git(d, "status", "--porcelain"):
            why = _stuck(d)                     # clean, but an earlier push never landed
            if why:
                failed.append({"repo": repo, "error": why})
                print(f"  {repo}: STUCK — {why}")
            continue                            # nothing moved in this project today
        changed.append(repo)
        if not dry:
            # one repo's failed push must not stop the others (2026-09-26: mission-control-public's
            # push was rejected as non-fast-forward after its history was scrubbed — a push only
            # David can make — and the exception aborted the loop, so stocks-public stopped
            # refreshing too). The failure is still recorded, printed and returned non-zero.
            try:
                if publish(repo, rebuild=False):            # 1 = the scan refused it
                    changed.remove(repo)
                    failed.append({"repo": repo, "error": "scan refused the repo after quarantine"})
                    print(f"  {repo}: REFUSED after quarantine — NOT published")
            except RuntimeError as e:
                changed.remove(repo)
                failed.append({"repo": repo, "error": str(e)[-400:]})
                print(f"  {repo}: push FAILED —")
                for ln in str(e).strip().splitlines()[-6:]:     # git's own words: the dashboard's
                    print(f"    {ln[:200]}")                    # answer reads "[rejected]" from here
    if quarantined:
        print(f"  QUARANTINED {len(quarantined)} file(s) — a published file started leaking:")
        for q in quarantined:
            print(f"    {q['file']}  [{q['why']}] {q['match']}")
    print(f"refresh: {len(changed)} repo(s) updated, {len(quarantined)} quarantined, {len(failed)} failed")
    out = {"at": int(time.time()), "updated": changed, "quarantined": quarantined, "failed": failed}
    try:
        with open(os.path.join(MC, "state/publish_refresh.json"), "w") as fh:
            json.dump(out, fh, indent=1)
    except Exception:
        pass
    return out


def candidates(limit=40):
    """Private-repo files that WOULD scan clean and are not published yet.

    Deliberately a proposal, not an action: passing the scanner means a file carries no
    known secret, which is not the same as it being worth showing, and that judgement is
    not a robot's to make.
    """
    out = []
    for name, spec in cfg()["projects"].items():
        if not spec.get("publish"):
            continue
        already = {(e if isinstance(e, str) else e["from"]) for e in spec.get("include_code", [])}
        pats = denylist(spec["repo"])
        srcroot = os.path.join(HOME, name)
        for base, dirs, files in os.walk(srcroot):
            dirs[:] = [x for x in dirs if x not in
                       (".git", "node_modules", ".venv", "__pycache__", "worktrees", "data",
                        "journal", "config", "logs", "snapshots", "assets", "_archive", "backups")]
            for fn in files:
                if not fn.endswith((".py", ".js", ".ts", ".sh")):
                    continue
                rel = os.path.relpath(os.path.join(base, fn), srcroot)
                if rel in already:
                    continue
                try:
                    text = open(os.path.join(base, fn), errors="replace").read()
                except OSError:
                    continue
                lines = len(text.splitlines())
                if lines < 40 or scan_text(text, pats, rel):
                    continue
                out.append({"project": name, "repo": spec["repo"], "file": rel, "lines": lines})
    out.sort(key=lambda x: -x["lines"])
    return out[:limit]


def selftest():
    """Lock in the behaviours that decide what leaves this machine.

    The corpus lives in publish_fixtures.py, which is NOT published: the cases have to look
    exactly like the things being hidden — an account balance, a share-of-book figure — so
    keeping them here made this file quarantine itself. That is the rules working, not
    failing. Every case below caught a real bug while this was being built.
    """
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import publish_fixtures as fx
    cases = []

    def check(name, got, want):
        cases.append((name, got == want, got))

    # the one-shot resync obeys only a David answer, found by id (decision:78c907fe)
    _dl = ['{"id":"aa11","by":"david","option":"choice-1"}', '{"id":"bb22","by":"policy","option":"choice-1"}', 'junk']
    check("resync: David's answer", _resync_ok({"decision": "aa11"}, _dl), True)
    check("resync: a policy default is not enough", _resync_ok({"decision": "bb22"}, _dl), False)
    check("resync: unknown id", _resync_ok({"decision": "zz99"}, _dl), False)
    check("resync: no id", _resync_ok({}, _dl), False)

    # a clean clone stuck ahead of origin counts as failed, not "nothing moved" (2026-11-26)
    import tempfile
    with tempfile.TemporaryDirectory() as t:
        o, c = os.path.join(t, "o.git"), os.path.join(t, "c")
        g = ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
        subprocess.run(["git", "init", "-q", "--bare", "-b", "main", o], check=True)
        subprocess.run(["git", "clone", "-q", o, c], check=True, capture_output=True)
        open(os.path.join(c, "f"), "w").write("0"); subprocess.run(["git", "-C", c, "add", "f"], check=True)
        subprocess.run(["git", "-C", c] + g + ["commit", "-qm", "0"], check=True)
        subprocess.run(["git", "-C", c, "push", "-q", "origin", "main"], check=True, capture_output=True)
        check("stuck: in step with origin", _stuck(c), None)
        subprocess.run(["git", "-C", c] + g + ["commit", "-q", "--allow-empty", "-m", "1"], check=True)
        check("stuck: a clone ahead of origin/main after refresh counts as failed", (_stuck(c) or "").startswith("1 commit(s) ahead"), True)
        o2 = os.path.join(t, "o2")
        subprocess.run(["git", "clone", "-q", o, o2], check=True, capture_output=True)
        subprocess.run(["git", "-C", o2] + g + ["commit", "-q", "--allow-empty", "-m", "x"], check=True)
        subprocess.run(["git", "-C", o2, "push", "-q", "origin", "main"], check=True, capture_output=True)
        subprocess.run(["git", "-C", c, "fetch", "-q", "origin"], check=True)
        check("stuck: diverged is named", "diverged: origin is 1 ahead" in (_stuck(c) or ""), True)

    # the auto-resync resets only when nothing is lost (2026-11-29): build commits only, origin's files authored
    with tempfile.TemporaryDirectory() as t:
        o, c, o2, src = (os.path.join(t, x) for x in ("o.git", "c", "o2", "src"))
        g = ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"]
        run = lambda *a: subprocess.run(list(a), check=True, capture_output=True)
        run("git", "init", "-q", "--bare", "-b", "main", o); run("git", "clone", "-q", o, c)
        open(os.path.join(c, "index.html"), "w").write("old"); run("git", "-C", c, "add", "-A")
        run("git", "-C", c, *g, "commit", "-qm", "M"); run("git", "-C", c, "push", "-q", "origin", "main")
        run("git", "clone", "-q", o, o2)
        open(os.path.join(o2, "index.html"), "w").write("new page"); run("git", "-C", o2, "add", "-A")
        run("git", "-C", o2, *g, "commit", "-qm", "landing"); run("git", "-C", o2, "push", "-q", "origin", "main")
        os.makedirs(os.path.join(c, "code")); open(os.path.join(c, "code", "a.js"), "w").write("1")
        run("git", "-C", c, "add", "-A"); run("git", "-C", c, *g, "commit", "-qm", "M"); run("git", "-C", c, "fetch", "-q")
        os.makedirs(src); open(os.path.join(src, "index.html"), "w").write("new page")
        check("auto-resync: build commits only + origin's page authored -> safe", _auto_resync_why(c, {"commit_msg": "M"}, src)[0], True)
        open(os.path.join(src, "index.html"), "w").write("older page")
        check("auto-resync: origin's page newer than the authored copy -> not safe, names it",
              _auto_resync_why(c, {"commit_msg": "M"}, src), (False, "origin has a newer index.html than the authored copy: carry it into maintenance/public/c/"))
        os.unlink(os.path.join(src, "index.html"))
        check("auto-resync: origin's page not authored at all -> safe (the build never touches it)", _auto_resync_why(c, {"commit_msg": "M"}, src)[0], True)
        run("git", "-C", c, *g, "commit", "-q", "--allow-empty", "-m", "a hand commit")
        check("auto-resync: a commit that is not the build's own -> not safe", _auto_resync_why(c, {"commit_msg": "M"}, src)[0], False)

    # a held repo with a retired source is skipped by the nightly build, built by name (2026-11-29)
    with tempfile.TemporaryDirectory() as t:
        os.makedirs(os.path.join(t, "home", "live"))
        fake = {"projects": {"gone": {"repo": "gone-public", "publish": False},
                             "live": {"repo": "live-public", "publish": False},
                             "pub": {"repo": "pub-public", "publish": True}}}
        h = os.path.join(t, "home")
        check("held-retired: held + source gone", _held_retired("gone", fake["projects"]["gone"], h), True)
        check("held-retired: held but source present is still built", _held_retired("live", fake["projects"]["live"], h), False)
        check("held-retired: a published repo is never skipped", _held_retired("pub", fake["projects"]["pub"], h), False)
        g, saved = globals(), (cfg, root, HOME)
        try:
            g["cfg"], g["root"], g["HOME"] = (lambda: fake), (lambda: os.path.join(t, "pub")), h
            check("held-retired: build() skips it, writes no folder for it",
                  ("gone-public" in build(), os.path.isdir(os.path.join(t, "pub", "gone-public"))), (False, False))
            check("held-retired: build(<repo>) by name still builds it", build("gone-public"), ["gone-public"])
        finally:
            g["cfg"], g["root"], g["HOME"] = saved

    for src, want in fx.MASK_CASES:
        check(f"mask: {src[:34]}", pseudonymize(src)[0], want)
    for text, repo, blocked in fx.SCAN_CASES:
        check(f"scan[{repo.split('-')[0]}]: {text[:34]}",
              bool(scan_text(text, denylist(repo), "t")), blocked)

    # The credential rule is armed: every ~/.secrets value is caught mid-line, and no
    # published file (this one included) carries one.
    creds = _secret_values()
    check("credential rule armed (~/.secrets readable)", bool(creds), True)
    for why, v in creds:
        check(f"scan: {why} caught mid-line", bool(scan_text(f"x={v};", denylist(), "t")), True)
        check(f"this file carries no {why}", v in open(os.path.abspath(__file__)).read(), False)
        # ...and the hit that catches it never repeats it (not in match, not in text)
        check(f"scan: a {why} hit never echoes the value",
              any(v in json.dumps(h) for h in scan_text(f"x={v}; y={v}", denylist(), "t")), False)
    fake = [(re.compile(re.escape("PLANTED-fake-9c1e")), "credential from ~/.secrets/fake"),
            (re.compile(r"/home/user"), "absolute home path")]
    h = scan_text("token = 'PLANTED-fake-9c1e'  # /home/user/x", fake, "t")
    check("scan: a credential hit is <redacted> in match and text, the other rules still name theirs",
          [(x["why"].split()[0], x["match"], "PLANTED" in x["text"]) for x in h],
          [("credential", "<redacted>", False), ("absolute", "/home/user", False)])

    # scan-source (2026-12-24): the allowlisted SOURCE is scanned in place, read-only. The plant is
    # built at run time (a held ticker from the live denylist, else the home path), never a literal:
    # this file is itself on the public allowlist.
    _tick = next((rx.pattern.split("(", 1)[1].split("|")[0].rstrip(")\\b")
                  for rx, why in denylist("mission-control-public") if why == "researched ticker"), None)
    _plant = _tick or HOME
    with tempfile.TemporaryDirectory() as t:
        os.makedirs(os.path.join(t, "proj", "bin"))
        os.makedirs(os.path.join(t, "mc", "public", "x-public"))
        open(os.path.join(t, "proj", "bin", "a.py"), "w").write("x = 1\n# fine\n")
        open(os.path.join(t, "mc", "public", "x-public", "README.md"), "w").write("# X\n")
        _conf = {"projects": {"proj": {"repo": "x-public", "publish": True,
                                       "include_code": [{"from": "bin/a.py", "to": "code/a.py"}]},
                              "held": {"repo": "h-public", "publish": False, "include_code": ["bin/a.py"]}}}
        check("scan-source: a clean tree has no hits", scan_source(None, _conf, t, os.path.join(t, "mc")), [])
        open(os.path.join(t, "proj", "bin", "a.py"), "a").write(f"# see {_plant} here\n")
        _h = scan_source(None, _conf, t, os.path.join(t, "mc"))
        check("scan-source: a planted token is caught with the source file and line",
              [(h["where"], h["line"]) for h in _h], [("proj/bin/a.py", 3)])
        open(os.path.join(t, "mc", "public", "x-public", "README.md"), "a").write(f"{_plant}\n")
        check("scan-source: authored public/<repo>/ text is scanned too",
              sorted(h["where"] for h in scan_source("x-public", _conf, t, os.path.join(t, "mc"))),
              ["maintenance/public/x-public/README.md", "proj/bin/a.py"])
        check("scan-source: nothing was written beside the sources",
              sorted(os.listdir(os.path.join(t, "proj", "bin"))), ["a.py"])
    check("scan-source argv: one known repo or none; a flag, an unknown repo or two repos is an error",
          [_scan_source_argv(a, _conf)[1] != "" for a in ([], ["x-public"], ["proj"], ["--dry"], ["nope"],
                                                          ["x-public", "proj"])],
          [False, False, False, True, True, True])

    # the argv contract (2026-10-03): the two commands that push take only their own arguments
    check("argv: publish [repo] [--dry|--dry-run] and refresh [--dry|--dry-run] parse",
          [_write_argv(c, a) for c, a in (("publish", []), ("publish", ["x-public", "--dry-run"]),
                                          ("refresh", ["--dry"]), ("refresh", ["--dry-run"]))],
          [(False, ""), (True, ""), (True, ""), (True, "")])
    check("argv: publish --bogus / -n / two repos, refresh with a repo are errors (exit 2)",
          all(_write_argv(c, a)[1] for c, a in (("publish", ["--bogus"]), ("publish", ["-n"]),
                                                ("publish", ["a", "b"]), ("refresh", ["x"]))), True)

    bad = [c for c in cases if not c[1]]
    for name, ok, got in cases:
        print(f"  {'ok  ' if ok else 'FAIL'} {name}" + ("" if ok else f"  -> {got!r}"))
    print(f"{len(cases) - len(bad)}/{len(cases)} passed")
    return 1 if bad else 0


def _write_argv(cmd, rest):
    """-> (dry, error) for the two commands that push: `publish [repo]` and `refresh`, each with
    --dry (= --dry-run). Anything else is an error (exit 2), never a live publish (2026-10-03)."""
    rest, dry = list(rest), False
    if cmd == "publish" and rest and not rest[0].startswith("-"):
        rest.pop(0)
    for a in rest:
        if a in ("--dry", "--dry-run"):
            dry = True
        else:
            return dry, f"unknown argument {a!r}"
    return dry, ""


def status():
    c = cfg()
    print(f"{'project':<16} {'public repo':<28} {'state':<12} files")
    for name, spec in c["projects"].items():
        d = os.path.join(root(), spec["repo"])
        n = 0
        if os.path.isdir(d):
            for base, dirs, files in os.walk(d):
                dirs[:] = [x for x in dirs if x != ".git"]   # count content, not git internals
                n += len(files)
        live = subprocess.run([GH, "repo", "view", f"userdev/{spec['repo']}"],
                              capture_output=True).returncode == 0
        state = "live" if live else ("built" if os.path.isdir(d) else "—")
        if not spec.get("publish"):
            state = "HELD"
        print(f"{name:<16} {spec['repo']:<28} {state:<12} {n}")
        if not spec.get("publish"):
            print(f"                 └─ {spec.get('hold_reason', '')}")


if __name__ == "__main__":
    if any(a in ("-h", "--help") for a in sys.argv[1:]):   # `--help` never runs the job (2026-09-26)
        print((__doc__ or "").strip() or "usage: see the header of " + __file__)
        sys.exit(0)
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    arg = sys.argv[2] if len(sys.argv) > 2 and not sys.argv[2].startswith("-") else None
    if cmd in ("publish", "refresh"):
        _dry, _err = _write_argv(cmd, sys.argv[2:])
        if _err:
            print(f"publish.py {cmd}: {_err} — nothing published. usage: publish.py publish [repo] "
                  f"[--dry|--dry-run] | publish.py refresh [--dry|--dry-run]", file=sys.stderr)
            sys.exit(2)
    if cmd == "scan-source":
        _repo, _err = _scan_source_argv(sys.argv[2:])
        if _err:
            print(f"publish.py scan-source: {_err}. usage: publish.py scan-source [repo]", file=sys.stderr)
            sys.exit(2)
        h = scan_source(_repo)
        for x in h:
            print(f"{x['where']}:{x['line']}  [{x['why']}] {x['match']}\n   {x['text']}")
        print(f"{len(h)} leak(s) in the source" if h else "source scan clean")
        sys.exit(1 if h else 0)
    if cmd == "scan":
        h = scan(arg)
        for x in h:
            print(f"{x['where']}:{x['line']}  [{x['why']}] {x['match']}\n   {x['text']}")
        print(f"{len(h)} leak(s)" if h else "scan clean")
        sys.exit(1 if h else 0)
    elif cmd == "build":
        print("built:", ", ".join(build(arg)))
    elif cmd == "publish":
        sys.exit(publish(arg, dry=_dry))
    elif cmd == "refresh":
        sys.exit(1 if refresh(dry=_dry).get("failed") else 0)
    elif cmd == "selftest":
        sys.exit(selftest())
    elif cmd == "candidates":
        c = candidates()
        for x in c:
            print(f"  {x['lines']:>5} lines  {x['repo']:<24} {x['project']}/{x['file']}")
        print(f"{len(c)} publishable file(s) not yet included")
    else:
        status()
