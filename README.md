# Mission Control

A self-maintaining operations platform for a single-box AI workstation.

One machine runs several long-lived projects, dozens of scheduled jobs, a local LLM
serving every one of them, and multiple coding agents working concurrently. Mission
Control is the layer that makes that legible and keeps it honest — a dashboard, a set of
shared services the projects bind to, and a daily janitor that audits the box against its
own documentation and repairs what has drifted.

_The architecture of a private system: how it is built and why. No code, no data and nothing about
what runs on it._

## The problem it solves

Machine state — running jobs, listening ports, git activity, GPU usage — is easy to derive
live, so it never rots. The written layer rots constantly: the project roster, the job
registry, the ports table, "what's next" on each card. In practice it was maintained by
whoever remembered, and audited monthly. Drift had a 30-day half-life.

The failures are ordinary ones: a busy project missing from the dashboard, a nightly job absent
from the registry that is supposed to document every job, status text that is days out of date.
None of that is a bug in any project. It is a written layer with no owner.

```mermaid
flowchart TB
  subgraph Projects["Projects on the box"]
    P1["a project with<br/>a live dashboard"]:::proj
    P2["a project with<br/>nightly batches"]:::proj
    P3["a data pipeline"]:::proj
    P4["an app in<br/>development"]:::proj
  end

  subgraph MC["Mission Control — the back office"]
    direction TB
    V["Dashboard<br/>the 30,000 ft view"]:::view
    subgraph S["Shared services"]
      direction LR
      Q["one Claude session at a time"]:::svc
      M["model role registry"]:::svc
      G["GPU admission control"]:::svc
      K["data catalog"]:::svc
      B["backup declaration"]:::svc
      N["notifications"]:::svc
      X["memo bus"]:::svc
    end
    J["The janitor — daily<br/>census · audit · repair"]:::jan
  end

  GPU[["one GPU<br/>local LLM server"]]:::hw
  PHONE["phone push"]:::out

  Projects --> S
  G --> GPU
  J -->|audits| Projects
  J -->|repairs its own files| MC
  J --> V
  N --> PHONE
  V --> PHONE

  classDef proj fill:#1f3a5c,stroke:#3987e5,color:#e8f0fb
  classDef svc fill:#123f46,stroke:#2ba8b8,color:#dff5f8
  classDef jan fill:#3b2a5c,stroke:#9d7be8,color:#f0eafd
  classDef view fill:#1f4a1f,stroke:#0ca30c,color:#e3f7e3
  classDef hw fill:#5c4a1f,stroke:#fab219,color:#fdf3d9
  classDef out fill:#2e2e2c,stroke:#8a897f,color:#c3c2b7
```

## Three faculties

**1 — The view.** One surface answering *what is this box doing, what changed, and what
needs me*: projects, jobs, agents, ports, notification history, token usage, and every
agent session that has run.

**2 — Shared services.** The things every project needs and none should own:

| Service | What it removes |
|---|---|
| Local-model **role registry** | No project names a model. Jobs ask for a role (`dense`, `bulk`, `embed`) and get the best model actually installed, after a pre-check that fails the job *before* it starts work if the box can't serve it. Upgrading the box's local models is one line of config; the preference list doubles as the fallback chain. |
| **GPU admission control** | One card, one call at a time, ordered by project priority instead of arrival time. See below. |
| **Notifications** | One channel per project, pushed through a shared helper that also keeps the permanent local history the push service doesn't. |
| **Memo bus** | Cross-project changes travel as memos with a status ledger, so one project never reaches into another's code. |
| **Backups** | One declaration of what is "gitignored and unrecoverable"; the writer, the watchdog's freshness alarm, and the audit all read it. |

**3 — The janitor.** A daily pass, costing no API tokens, that keeps 1 and 2 true.

## One owner per project

The box grew past the point where jobs could be managed one at a time. Every project now
has a single **lead agent** that owns everything automated inside it: its scheduled jobs,
its datasets, its inbox of memos, its docs. A back-office rule walks every job, dataset and
GPU label to exactly one lead and files a finding for anything that reaches none.

- **They run every night, one after another.** Each lead gets a code-built packet first
  (its failed checks, its memos, its open work), and only then a model session for the
  judgment the packet cannot make. All of them share one queued session slot and one
  weekly usage limit, so the queue, not the clock, decides who goes next.
- **They decide almost everything.** Only three kinds of question reach the owner: money,
  something only a person can do (a sign-in, being there), and a major change to how the box
  is built. Everything else a lead decides and records with the exact way to undo it. Each
  lead also plans its own week as a handful of work items, built in small slices.
- **Two leads also look across the box.** One keeps the data plane (what every project
  reads, from where, and what it lacks); the other keeps the control plane: memos picked
  up, the GPU divided by priority and kept busy, the docs true. Each writes every other
  lead a short daily brief in code, and reviews the box once a week.
- **The owner reads one page.** A status document is rebuilt every hour in code: box health,
  failed jobs, sign-ins about to expire, what is waiting for a decision. Phone pushes are kept
  for a box that is down.
- **Working habits are written down.** Repeatable work lives as skills with one owner each,
  re-checked weekly so they stay true.

## The GPU scheduler

The local model server serialises requests, but behind a FIFO queue — which is the wrong
order when a five-hour batch job, an hourly health sweep, and a time-sensitive pipeline all
share one card. Whoever's request arrived first won, and nothing could express "this one
matters more."

So the ordering decision is made *before* the request is issued, and exactly one call is
in flight at a time — which keeps the server's own queue empty by construction and makes
the local one authoritative. Priority is per project, with a few properties that matter
more than the ordering itself:

- **The unit is one call, not one job.** That makes preemption free: a batch of 800 reads
  releases between items, so a higher-priority job waits one call (~15 s) rather than five
  hours, and no generation is ever killed mid-flight.
- **Ageing, capped.** Strict priority alone starves the low tier all night. A waiter's
  score improves the longer it waits, bounded, so the worst case is minutes rather than
  never.
- **Model affinity, bounded below one tier gap.** Preferring a waiter that needs the
  already-resident model avoids reloading tens of gigabytes, but affinity can reorder
  within a tier and never across one.
- **Per-job ranks.** A long opportunistic batch can be ranked below its own project's
  interactive work while still outranking other projects.
- **It fails open.** Any internal error, or a wait past the timeout, lets the call through
  and records a bypass. A scheduler that can wedge the machine's AI is worse than none.
- **A dead holder cannot wedge it** — the lease carries a pid and a TTL, reclaimed by the
  next waiter.

Every caller asks for a slot; the queue decides who goes next:

```mermaid
flowchart TB
  A["job wants one inference"] --> B["write a ticket:<br/>project · job · model · timestamp"]
  B --> C{"is the card free?"}
  C -->|"no"| D["poll — the holder finishes<br/>its single call"]
  D --> C
  C -->|"yes"| E["score every waiter<br/><b>tier − ageing − affinity</b>"]
  E --> F{"am I the best?"}
  F -->|"no"| D
  F -->|"yes"| G["take the lease<br/>pid + TTL"]
  G --> H["issue the call"]
  H --> I["release · log wait and hold"]
  C -->|"holder dead or expired"| R["reclaim the lease"] --> E
  B -.->|"error, or waited too long"| Z["<b>fail open</b><br/>proceed anyway, log a bypass"]

  classDef d fill:#3b2a5c,stroke:#9d7be8,color:#f0eafd
  classDef s fill:#1f3a5c,stroke:#3987e5,color:#e8f0fb
  classDef w fill:#5c4a1f,stroke:#fab219,color:#fdf3d9
  class C,F d
  class E,G,H,I,R s
  class Z w
```

Ordering is asserted by a self-test, because the ordering *is* the product:

```
$ gpu.py selftest
  ok  primary project beats housekeeping
  ok  interactive beats everything
  ok  ageing eventually beats a higher tier
  ok  ageing does NOT flip it early
  ok  affinity reorders within a tier
  ok  affinity does NOT cross a tier
  ...
  11/11 passed
```

## The daily janitor

```
census → audit → fix → memo → brief → push-if-changed
```

- **census** — every project on disk (git activity, uncommitted and unpushed work,
  required files, backup age), every scheduled job with its log and cadence, listening
  ports, model-role health.
- **audit** — coded rules diffing that census against everything written down: a project
  with no dashboard entry, a job missing from the registry (or a registry row with no
  job), a log that has gone quiet relative to its own cadence, an undeclared listening
  port, a missing backup declaration, a local-model call that skipped the GPU queue.
- **fix** — the mechanical class, in the platform's *own* files, then committed. It
  refuses to commit a file another agent session already had open, which matters on a box
  where several sessions run at once.
- **memo** — anything inside another project becomes a memo rather than an edit.
- **brief** — a local model reads each project's day of commits and writes two plain
  sentences for its card. It annotates; it never gates. Every finding above comes from a
  coded rule, so a model outage costs the narrative and nothing else.

```mermaid
flowchart LR
  C["census<br/><small>projects · jobs · logs<br/>ports · models · backups</small>"]:::c
  D[("what is<br/>written down")]:::d
  A["audit<br/><small>coded rules</small>"]:::c
  F[("findings<br/><small>fingerprinted<br/>open → fixed</small>")]:::d
  X["auto-repair<br/><small>our own files, committed</small>"]:::f
  M["memo to the<br/>owning project"]:::f
  B["local-model brief<br/><small>what changed today</small>"]:::ai
  P["push — only if<br/>something changed"]:::o

  C --> A
  D --> A
  A --> F
  F -->|"mechanical"| X
  F -->|"someone else's code"| M
  F --> P
  C --> B --> P

  classDef c fill:#1f3a5c,stroke:#3987e5,color:#e8f0fb
  classDef d fill:#2e2e2c,stroke:#8a897f,color:#c3c2b7
  classDef f fill:#1f4a1f,stroke:#0ca30c,color:#e3f7e3
  classDef ai fill:#3b2a5c,stroke:#9d7be8,color:#f0eafd
  classDef o fill:#5c4a1f,stroke:#fab219,color:#fdf3d9
```

Findings are fingerprinted and carry state (`open` → `fixed` / `resolved`), which is what
makes "new" a real event worth a notification, and lets an accepted deviation be muted
with a written reason instead of nagging forever.

Design rules the whole thing obeys:

1. **Derive, don't declare.** The roster is what's on disk. A check that needs a human to
   keep a list current is a check that will be wrong in a month.
2. **The local model never gates.** Rules produce findings; the model writes prose.
3. **Fix what we own, file what we don't.**
4. **Fail open, everywhere.** Nothing here may be able to stop the work it supervises.

## Keeping this page honest

This page is published by the platform it describes, and a private system makes that the
dangerous part. So the public side is written by hand and never copied from the private side:

```mermaid
flowchart LR
  W["authored overview<br/><small>written by hand</small>"]:::prose
  L{"architecture only?<br/><small>any other file is refused</small>"}:::gate
  SC{"leak scan<br/><small>live secrets, names, projects</small>"}:::gate
  PUB["public repo"]:::ok
  Q["<b>refused</b><br/><small>nothing goes out,<br/>a finding is raised</small>"]:::bad

  W --> L
  L -->|"yes"| SC
  L -->|"no"| Q
  SC -->|"clean"| PUB
  SC -->|"hit"| Q

  classDef prose fill:#5c4a1f,stroke:#fab219,color:#fdf3d9
  classDef gate fill:#123f46,stroke:#2ba8b8,color:#dff5f8
  classDef ok fill:#1f4a1f,stroke:#0ca30c,color:#e3f7e3
  classDef bad fill:#5c1f1f,stroke:#e53987,color:#fbe8f0
```

- **A description cannot leak what it never contained.** Copied code can: a comment or a test
  fixture written months later carries private detail into a file that was safe when it was
  approved.
- **The scan is built from the live system at run time**, so a new secret or a new project name
  is blocked the day it exists, without anyone updating a list.
- **It refuses the whole page, not the one line**, and the audit repeats the scan every day.

## Stack

Python standard library only at runtime — no dependencies to rot — over cron, systemd, a
local model server, and git (a headless browser is used only by the layout tests). The
dashboard is a single-file HTTP server plus plain HTML pages, mobile-first because it is
mostly read from a phone. Roughly 100,000 lines, almost all of it the janitor's rules and
their self-tests.

_Last updated January 2027._
