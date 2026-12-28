#!/bin/bash
# Coded Spark health check — no Claude tokens. Runs from cron every 15 min.
# Pushes to the ntfy "alerts" channel ONLY on state change (new failure or recovery),
# so a persistent outage alerts once, not every 15 minutes.
#
# The dead-box alarm (2026-10-03): a box that is off, offline or has lost cron cannot say so,
# so ntfy.sh says it for the box. Each live run keeps ONE scheduled message on the alerts
# topic ("Spark silent for 2h", sequence id spark-deadman) two hours in the future, re-arming it
# when the last arm is 55+ minutes old (~24 posts a day against ntfy.sh's 250/day limit; the box
# peaks near 70). Re-publishing the same sequence id REPLACES a scheduled message on the server
# (docs.ntfy.sh/publish, "Updating scheduled notifications"; probed on a throwaway topic
# 2026-10-03), so nothing reaches the phone while the box is alive. If the box stops, the last
# one is delivered. A run that finds the alarm's time already passed knows it went out, re-arms,
# and pushes "Spark heartbeat back". 75 minutes with no good re-arm is a FAIL
# (dead-box-alarm-unarmed): an alarm that cannot be armed must not stay quiet.
#
#   healthcheck.sh                 the live run (cron)
#   healthcheck.sh --dry|--dry-run what this run finds and what the alarm would do; writes and sends nothing
#   healthcheck.sh selftest        the alarm's plan, arm, cancel and the ledger rows, on a stub curl;
#                                  the UPS transitions on fixture upsc output and a stub notify.sh
#   healthcheck.sh deadman-cancel  delete the scheduled alarm before a planned shutdown (the next
#                                  live run re-arms it; run it as the last thing before powering off)
# Any other argument exits 2 and checks and sends nothing. HEALTHCHECK_DRY=1 is --dry.
case "${1:-}" in -h|--help) sed -n '2,/^[^#]/{/^#/s/^# \{0,1\}//p}' "$0"; exit 0 ;; esac   # `--help` never runs the job (2026-09-26)
MODE=live
case "${1:-}" in
  "") ;;
  --dry|--dry-run) HEALTHCHECK_DRY=1 ;;
  selftest) MODE=selftest ;;
  deadman-cancel) MODE=cancel ;;
  *) MODE=bad ;;
esac
if [ "$MODE" = bad ] || [ $# -gt 1 ]; then
  echo "healthcheck.sh: unknown argument(s) '$*' — nothing checked or sent. usage: healthcheck.sh [--dry|--dry-run] | selftest | deadman-cancel | --help" >&2
  exit 2
fi
cd "$(dirname "$0")/.." || exit 1
# cron has no session env — without this, `systemctl --user` fails and false-alarms
export XDG_RUNTIME_DIR="${XDG_RUNTIME_DIR:-/run/user/$(id -u)}"
STATE=state/health.state
mkdir -p state
FAIL=()
WARN=()    # heads-ups, not outages: pushed once through notify.sh (end of file), never "DOWN"
SOFT=()    # needs a look, never paged (2026-11-25): the hourly Duet `Spark — status` page reads $SOFT_STATE
SOFT_STATE=state/health.soft

# >>> dead-box alarm (see the header). Functions first, so `selftest` runs them on a stub.
DM_STATE=${DM_STATE:-state/deadman.json}   # {"at": last good arm, "due": when ntfy delivers it}
DM_SEQ=spark-deadman
DM_REARM=3300        # re-arm when the last good arm is this old (55 min)
DM_AFTER=7200        # ntfy delivers the alarm this long after the last good arm (2 h)
DM_UNARMED=4500      # no good arm for this long (75 min, two failed tries): FAIL dead-box-alarm-unarmed
DM_CURL=${DM_CURL:-curl}
HC_LEDGER=${HC_LEDGER:-state/notifications.jsonl}
dm_plan(){ # <now> <at> <due> -> skip | arm | recovered
  local now=$1 at=${2:-0} due=${3:-0}
  if [ "$due" -gt 0 ] && [ "$now" -ge "$due" ]; then echo recovered
  elif [ $((now - at)) -ge $DM_REARM ]; then echo arm
  else echo skip; fi
}
dm_read(){ # -> "<at> <due>" from the state file, "0 0" when it is missing or unreadable
  python3 -c 'import json,sys
try: d = json.load(open(sys.argv[1]))
except Exception: d = {}
print(int(d.get("at") or 0), int(d.get("due") or 0))' "$DM_STATE" 2>/dev/null || echo "0 0"
}
dm_et(){ TZ=America/New_York date -d "@$1" '+%-I:%M %p ET' 2>/dev/null; }
dm_arm(){ # <topic> <now>: (re)schedule the alarm; 0 and the state written only on HTTP 200
  local topic=$1 now=$2 due=$(($2 + DM_AFTER)) code
  code=$("$DM_CURL" -s -m 10 -o /dev/null -w '%{http_code}' -H "At: $due" -H "Title: Spark silent for 2h" \
    -H "Priority: high" -H "Tags: warning" \
    -d "Nothing from the Spark since its watchdog last re-armed this alarm at $(dm_et "$now"); it re-arms every hour while the box is up. It may be off, off the network, or cron has stopped. ntfy.sh sent this for the box; 'Spark heartbeat back' follows when it returns." \
    "https://ntfy.sh/$topic/$DM_SEQ" 2>/dev/null)
  [ "$code" = 200 ] || return 1
  printf '{"at": %s, "due": %s, "seq": "%s"}\n' "$now" "$due" "$DM_SEQ" > "$DM_STATE.tmp" && mv "$DM_STATE.tmp" "$DM_STATE"
}
dm_cancel(){ # <topic>: delete the scheduled alarm (a planned shutdown) and clear the state
  local code
  code=$("$DM_CURL" -s -m 10 -o /dev/null -w '%{http_code}' -X DELETE "https://ntfy.sh/$1/$DM_SEQ" 2>/dev/null)
  [ "$code" = 200 ] || return 1
  printf '{"at": 0, "due": 0, "cancelled": %s}\n' "$(date +%s)" > "$DM_STATE"
}
hc_record(){ # <title> <message> <ntfy response> -> one alerts row in the notifications ledger
  # The outage alarm posts raw (never throttled); until 2026-10-03 its pushes reached the ledger
  # only when the dashboard's ntfy poll happened to back-fill them, so the rollup's BROKEN line
  # missed an outage nobody opened the page for. ntfy's own `time` keys the row, which is what
  # the dashboard's back-fill dedupes on, so the two never double up.
  # An optional 4th argument is appended to the reason (a late delivery, a dropped spool line).
  python3 - "$1" "$2" "$3" "$HC_LEDGER" "${4:-}" <<'PYEOF' 2>/dev/null
import json, sys, time
title, msg, resp, path, note = sys.argv[1:6]
try:
    r = json.loads(resp)
except Exception:
    r = {}
ok = isinstance(r, dict) and bool(r.get("id"))
row = {"time": int(r.get("time") or time.time()) if ok else int(time.time()), "channel": "alerts",
       "title": title, "message": msg, "tier": "critical", "pushed": ok,
       "reason": "healthcheck's outage alarm: a raw POST, never throttled" + ("" if ok else " (ntfy did not accept it)") + note}
with open(path, "a") as f:
    f.write(json.dumps(row) + "\n")
PYEOF
}
# Delivery that is checked (memo 2026-10-03 wa-alerts-and-boot, ask 1). Until then the outage alarm
# wrote $STATE BEFORE an unchecked `curl -s`, so a push sent during a Wi-Fi drop or an ntfy 429/5xx
# was lost for good: on the next run NOW==PREV and it never repeated (download-slow, 09-23..25).
# Now: `curl -fsS`, and a push counts only when ntfy answers 2xx with a message id (a captive portal's
# 200 page is not delivery). $STATE is "what David has been told", so it moves only on delivery. An
# undelivered push goes to $HC_SPOOL (one JSON line: ts, title, tags, priority, body, and the state it
# reports); every run retries the spool first, oldest first, stopping at the first failure so the
# order holds, and drops a line older than 24 h with a log line and a pushed:false ledger row. While
# a backlog stands a new push joins the spool rather than overtaking it. The ledger gets a row when a
# push is delivered (late ones say so) or dropped, never one per failed retry.
HC_SPOOL=${HC_SPOOL:-state/alerts_pending}
HC_SPOOL_MAX=86400
hc_send(){ # <title> <tags> <priority or ""> <message> [topic] -> ntfy's JSON on stdout; 0 only when ntfy took it
  local h=(-H "Title: $1" -H "Tags: $2") resp
  [ -n "$3" ] && h+=(-H "Priority: $3")
  resp=$(curl -fsS -m 10 "${h[@]}" -d "$4" "https://ntfy.sh/${5:-$TOPIC}") || return 1
  printf '%s' "$resp"
  [[ $resp == *'"id"'* ]]
}
hc_spool(){ # <title> <tags> <priority> <message> <state it reports>: append one line to the spool
  python3 - "$HC_SPOOL" "$@" <<'PYEOF'
import json, sys, time
path, title, tags, prio, body, state = sys.argv[1:7]
with open(path, "a") as f:
    f.write(json.dumps({"ts": int(time.time()), "title": title, "tags": tags, "priority": prio,
                        "body": body, "state": state}) + "\n")
PYEOF
}
hc_post(){ # <title> <tags> <priority or ""> <message> <state>: deliver and ledger it, else spool. 0 = delivered
  local resp
  if [ ! -s "$HC_SPOOL" ] && resp=$(hc_send "$1" "$2" "$3" "$4"); then
    hc_record "$1" "$4" "$resp"; return 0
  fi
  hc_spool "$@"
  echo "$(date -Is) push not delivered (ntfy unreachable or refused, or a backlog stands); spooled to $HC_SPOOL: $1 — $4"
  return 1
}
hc_flush(){ # retry the spool oldest first; on delivery $STATE takes the state that push reported
  # notify.sh spools here too (src "notify", its channel, no state; 2026-10-05): such a line goes to
  # its channel's topic, never moves $STATE, and its late row is written by notify_policy.py.
  [ -s "$HC_SPOOL" ] || { rm -f "$HC_SPOOL"; return 0; }
  exec 9>>"$HC_SPOOL.lock"; flock 9      # notify_policy.py spool appends under the same lock
  local line now keep=() stop=0 resp f
  now=$(date +%s)
  while IFS= read -r line || [ -n "$line" ]; do
    [ -n "$line" ] || continue
    if [ $stop = 1 ]; then keep+=("$line"); continue; fi
    mapfile -d '' -t f < <(python3 -c 'import json, sys
d = json.loads(sys.argv[1]); int(d["ts"])
topic = ""
if d.get("src") == "notify":
    topic = json.load(open("config/ntfy.json"))["channels"][d["channel"]]
sys.stdout.write("\0".join(str(d.get(k) or "") for k in ("ts", "title", "tags", "priority", "body", "state",
                                                         "src", "channel", "tier", "reason")) + "\0" + topic + "\0")' "$line" 2>/dev/null)
    if [ ${#f[@]} -ne 11 ]; then
      echo "$(date -Is) spool: dropped an unreadable line: ${line:0:200}"; continue
    fi
    if [ $((now - f[0])) -gt $HC_SPOOL_MAX ]; then
      echo "$(date -Is) spool: dropped undelivered after 24h (first tried $(date -u -d "@${f[0]}" +%FT%TZ)): ${f[1]} — ${f[4]}"
      if [ "${f[6]}" = notify ]; then
        python3 bin/notify_policy.py delivered "${f[7]}" "${f[1]}" "${f[4]}" "${f[8]}" 0 \
          "${f[9]} (dropped from the spool after 24 h undelivered; first tried $(date -u -d "@${f[0]}" +%FT%TZ))" >/dev/null 2>&1
      else
        hc_record "${f[1]}" "${f[4]}" '' " (dropped from the spool after 24 h undelivered; first tried $(date -u -d "@${f[0]}" +%FT%TZ))"
      fi
      continue
    fi
    if resp=$(hc_send "${f[1]}" "${f[2]}" "${f[3]}" "${f[4]}" "${f[10]}"); then
      if [ "${f[6]}" = notify ]; then
        python3 bin/notify_policy.py delivered "${f[7]}" "${f[1]}" "${f[4]}" "${f[8]}" 1 \
          "${f[9]} (delivered late from the spool; first tried $(date -u -d "@${f[0]}" +%FT%TZ))" "$resp" >/dev/null 2>&1
      else
        printf '%s' "${f[5]}" > "$STATE"
        hc_record "${f[1]}" "${f[4]}" "$resp" " (delivered late from the spool; first tried $(date -u -d "@${f[0]}" +%FT%TZ))"
      fi
      echo "$(date -Is) spool: delivered late (first tried $(date -u -d "@${f[0]}" +%FT%TZ)): ${f[1]} — ${f[4]}"
    else
      stop=1; keep+=("$line")
    fi
  done < "$HC_SPOOL"
  if [ ${#keep[@]} -gt 0 ]; then
    printf '%s\n' "${keep[@]}" > "$HC_SPOOL.tmp" && mv "$HC_SPOOL.tmp" "$HC_SPOOL"
  else
    rm -f "$HC_SPOOL"
  fi
  flock -u 9; exec 9>&-
}
hc_prev(){ # what David was last told: the newest spooled state while a backlog stands, else $STATE
  if [ -s "$HC_SPOOL" ] && python3 -c 'import json, sys
s = None
for l in open(sys.argv[1]):
    try: s = json.loads(l)["state"]
    except Exception: pass
if s is None: sys.exit(1)
sys.stdout.write(s)' "$HC_SPOOL" 2>/dev/null; then return 0; fi
  cat "$STATE" 2>/dev/null
}
hc_report(){ # NOW, PREV and FAIL set by the caller: push the change; $STATE moves only on delivery
  [ "$NOW" != "$PREV" ] || return 0
  if [ ${#FAIL[@]} -gt 0 ]; then
    echo "$(date -Is) ALERT: ${FAIL[*]}"
    hc_post "Spark health" warning high "DOWN: ${FAIL[*]}" "$NOW" && printf '%s' "$NOW" > "$STATE"
  elif [ -n "$PREV" ]; then
    echo "$(date -Is) recovered"
    hc_post "Spark health" white_check_mark "" "Recovered — all checks green" "$NOW" && printf '%s' "$NOW" > "$STATE"
  fi
  return 0
}

# >>> UPS power (2026-10-17). NUT reads the CyberPower (`upsc cyberpower`), but upsmon's NOTIFYFLAGs
# are SYSLOG+WALL, and upsmon runs as user nut, which can neither read config/ntfy.json nor write the
# notifications ledger, so a power cut reached nobody. This watchdog tells David, through notify.sh:
#   OB          -> critical "Spark on battery: <charge>%, ~<runtime> min left"
#   OB + LB     -> critical "shutting down at low battery" (upsmon powers off within seconds of LB,
#                  so a 15-min run rarely sees it: the OB push carries the runtime left, and the
#                  dead-box alarm follows the shutdown)
#   back to OL  -> one critical recovery line: how long, and whether it shut down meanwhile
#   no reading on UPS_LINK_RUNS runs in a row (Data stale, Driver not connected, 0764:0601 not in
#                  lsusb) -> actionable, with the fix from ~/INFRASTRUCTURE.md; its return -> one line
# state/ups.json is what David was told (power, link) beside what the last run read. The told part
# moves only when notify.sh exits 0: it exits non-zero when curl cannot reach ntfy.sh (the router may
# be out in the same cut), so the push is retried next run, and a cut that ended before any push got
# out is still reported when the power comes back. OL+LB (recharging after a cut) is on line, not a
# shutdown: upsmon acts only on OB+LB. Kept out of FAIL so one event never pushes twice.
UPS_STATE=${UPS_STATE:-state/ups.json}
UPS_UPSC=${UPS_UPSC:-upsc}
UPS_LSUSB=${UPS_LSUSB:-lsusb}
UPS_NOTIFY=${UPS_NOTIFY:-bin/notify.sh}
UPS_LINK_RUNS=2
ups_read(){ # -> "<OL|OB|LB|LINK|OTHER> <charge|-> <runtime s|-> <ups.status, or why there is no reading>"
  local out rc st ch rt
  out=$("$UPS_UPSC" cyberpower 2>&1); rc=$?
  st=$(sed -n 's/^ups\.status: //p' <<<"$out")
  ch=$(sed -n 's/^battery\.charge: //p' <<<"$out"); rt=$(sed -n 's/^battery\.runtime: //p' <<<"$out")
  if [ $rc -ne 0 ] || [ -z "$st" ]; then
    echo "LINK - - $(grep -m1 -i -e error -e stale -e 'not connected' <<<"$out" || echo "upsc exited $rc")"
  elif ! "$UPS_LSUSB" -d 0764:0601 >/dev/null 2>&1; then
    echo "LINK - - 0764:0601 missing from lsusb"
  elif [[ " $st " == *" OB "* && " $st " == *" LB "* ]]; then echo "LB ${ch:--} ${rt:--} $st"
  elif [[ " $st " == *" OB "* ]]; then echo "OB ${ch:--} ${rt:--} $st"
  elif [[ " $st " == *" OL "* ]]; then echo "OL ${ch:--} ${rt:--} $st"
  else echo "OTHER ${ch:--} ${rt:--} $st"
  fi
}
ups_plan(){ # <write 0|1> <now> <boot> <class> <charge> <runtime> <detail...> -> "tier<TAB>title<TAB>message<TAB>state once told"
  # or nothing. With write=1 the observation (link_bad, ob_since, the reading) goes to $UPS_STATE now.
  python3 - "$UPS_STATE" "$UPS_LINK_RUNS" "$@" <<'PYEOF'
import json, sys
from datetime import datetime
from zoneinfo import ZoneInfo
path, runs, write, now, boot, cls, ch, rt = sys.argv[1:9]
detail = " ".join(sys.argv[9:])
runs, now = int(runs), int(now)
boot = int(boot) if boot.isdigit() else 0
try:
    s = json.load(open(path))
    s = s if isinstance(s, dict) else {}
except Exception:
    s = {}
def num(x):
    try: return int(float(x))
    except Exception: return None
def et(t): return datetime.fromtimestamp(t, ZoneInfo("America/New_York")).strftime("%-I:%M %p ET")
charge, runtime = num(ch), num(rt)
left = f"{charge}%, ~{runtime // 60} min left" if charge is not None and runtime is not None else "charge and runtime not reported"
power, link = s.get("power", "OL"), s.get("link", "ok")
bad, since = int(s.get("link_bad") or 0), int(s.get("ob_since") or 0)
push, told = None, {}
if cls == "LINK":
    bad += 1
    if bad >= runs and link != "lost":
        push = ["actionable", "UPS data link lost",
                f"The watchdog has had no UPS reading for {bad} runs ({detail}), so a power cut would not reach you. "
                "Fix: sudo systemctl reset-failed nut-driver@cyberpower; sudo systemctl start nut-driver@cyberpower "
                "(if lsusb has no 0764:0601, re-seat the USB-A to C converter first). ~/INFRASTRUCTURE.md, UPS."]
        told["link"] = "lost"
else:
    bad = 0
    if cls in ("OB", "LB") and not since:
        since = now
    if cls == "OB" and power == "OL":
        push = ["critical", "Spark on battery",
                f"Spark on battery: {left}. The power is out at the box; upsmon shuts it down at 10% or 5 min left."]
        told["power"] = "OB"
    elif cls == "LB" and power != "LB":
        push = ["critical", "Spark shutting down",
                f"Spark shutting down at low battery: {left}. upsmon is powering it off now; 'Spark silent for 2h' follows from ntfy.sh."]
        told["power"] = "LB"
    elif cls == "OL" and (power != "OL" or since):
        msg = f"Power back: the Spark is on line again, battery {charge if charge is not None else '?'}%."
        if since and boot > since:
            msg += f" On battery from {et(since)}; it shut down on the battery and came back up at {et(boot)}."
        elif since:
            msg += f" On battery ~{max(1, (now - since) // 60)} min (from {et(since)})."
        if power == "OL":
            msg += " The on-battery push never got out: ntfy.sh was unreachable (the network may have been out too)."
        push = ["critical", "Spark power back", msg]
        told.update(power="OL", ob_since=0)
    if link == "lost":
        if push:
            push[2] += " The UPS data link is back too."
        else:
            push = ["actionable", "UPS data link back", f"The watchdog reads the UPS again: {detail}, battery {left}."]
        told["link"] = "ok"
obs = dict(s, at=now, read=cls, detail=detail, charge=charge, runtime=runtime, link_bad=bad, ob_since=since)
obs.setdefault("power", "OL"); obs.setdefault("link", "ok")
if write == "1":
    with open(path + ".tmp", "w") as f:
        f.write(json.dumps(obs) + "\n")
    import os; os.replace(path + ".tmp", path)
if push:
    print("\t".join(push + [json.dumps(dict(obs, **told))]))
PYEOF
}
ups_step(){ # <now> <boot>: read the UPS, push what changed, move the told state only on delivery
  local cls ch rt det tier title msg next
  read -r cls ch rt det <<<"$(ups_read)"
  IFS=$'\t' read -r tier title msg next <<<"$(ups_plan 1 "$1" "$2" "$cls" "$ch" "$rt" "$det")"
  [ -n "$title" ] || return 0
  echo "$(date -Is) UPS: $title — $msg"
  if "$UPS_NOTIFY" --tier "$tier" alerts "$title" "$msg"; then
    printf '%s\n' "$next" > "$UPS_STATE.tmp" && mv "$UPS_STATE.tmp" "$UPS_STATE"
  else
    echo "$(date -Is) UPS: push not delivered (notify.sh exited non-zero); retried next run"
  fi
}
# <<< UPS power

# >>> UPS battery health (2026-11-25, David at the box: "Yes, add both"). A sealed lead-acid battery ages on
# float charge even if it never runs the box (3-5 years), and the UPS says so only as `RB` (replace battery) in
# ups.status or a self-test that ends "warning", "error" or "Aborted". ups_read files both under OL, and before 11-25 no
# self-test had ever run, so a dead battery would have shown itself only by the box going dark in an outage.
# - Needs a look, never a page (SOFT, the Duet status page): the box still runs on the wall.
# - Every UPS_TEST_EVERY (90 d), in the 05:00-11:59Z quiet batch, on line, charged to 100% and not charging:
#   one quick test (~30 s on battery) through the `selftest` NUT user, whose only grant is
#   test.battery.start.quick (/etc/nut/upsd.users; password ~/.secrets/nut_selftest, 0600). The next run reads
#   its result from ups.test.result.
# - No test on record for UPS_TEST_STALE (120 d) is itself a SOFT item: the armed-check (if the login breaks,
#   the page says so instead of the tests silently stopping).
UPS_UPSCMD=${UPS_UPSCMD:-upscmd}
UPS_TEST_STATE=${UPS_TEST_STATE:-state/ups_selftest.json}
UPS_TEST_PW=${UPS_TEST_PW:-$HOME/.secrets/nut_selftest}
UPS_TEST_EVERY=$((90 * 86400)); UPS_TEST_STALE=$((120 * 86400))
ups_battery(){ # <write 0|1> <now> <UTC hour>: SOFT items on stdout, one per line; starts the test when due (write=1)
  local out st tr ch last
  out=$("$UPS_UPSC" cyberpower 2>/dev/null) || return 0
  st=$(sed -n 's/^ups\.status: //p' <<<"$out"); tr=$(sed -n 's/^ups\.test\.result: //p' <<<"$out")
  ch=$(sed -n 's/^battery\.charge: //p' <<<"$out")
  [ -n "$st" ] || return 0
  last=$(python3 -c 'import json,sys; print(int(json.load(open(sys.argv[1])).get("at") or 0))' "$UPS_TEST_STATE" 2>/dev/null)
  last=${last:-0}
  if [[ " $st " == *" RB "* ]]; then echo "ups-battery(replace)"
  elif grep -qiE 'warning|error|fail|abort' <<<"$tr"; then echo "ups-battery(self-test: ${tr// /-})"
  elif [ $(( $2 - last )) -gt $UPS_TEST_STALE ]; then echo "ups-battery(no self-test in 120 d)"
  fi
  [ "$1" = 1 ] || return 0
  [ $(( $2 - last )) -gt $UPS_TEST_EVERY ] || return 0
  [ "$3" -ge 5 ] && [ "$3" -le 11 ] && [ "$st" = OL ] && [ "${ch:-0}" = 100 ] || return 0
  if [ -r "$UPS_TEST_PW" ] && "$UPS_UPSCMD" -u selftest -p "$(cat "$UPS_TEST_PW")" cyberpower test.battery.start.quick >/dev/null 2>&1; then
    printf '{"at": %s, "by": "healthcheck (quarterly)"}\n' "$2" > "$UPS_TEST_STATE.tmp" && mv "$UPS_TEST_STATE.tmp" "$UPS_TEST_STATE"
    echo "$(date -Is) UPS: quarterly battery quick test started; the next run reads ups.test.result" >&2
  else
    echo "$(date -Is) UPS: quarterly battery test NOT started (the selftest login failed); retried next run" >&2
  fi
}
# <<< UPS battery health

# >>> dashboard hang restart (2026-11-01, memo dashboard-wedged-at-memoryhigh). :8900 sat wedged ~20 h
# (10-31 → 11-01): the port was up, every request stalled in memory reclaim, and systemd's
# Restart=always never fired because nothing exited. A hung server is not a dead one, so the probe
# decides: two runs in a row (≈15-30 min) with chk 8900 failing while the unit is ACTIVE → restart it
# through its supervisor (serve.sh restart = systemctl --user restart; a dead unit is systemd's own).
# The count lives in state/dash_hang.count; every restart is a line in logs/healthcheck.log and in
# dashboard/_server.log. dash_plan PREV FAILED(0|1) ACTIVE(0|1) -> "<action> <new count>".
DASH_HANG_RUNS=2
dash_plan(){
  local prev=${1:-0} failed=$2 active=$3 n
  [ "$failed" = 1 ] || { echo "ok 0"; return; }
  n=$((prev + 1))
  if [ "$n" -ge "$DASH_HANG_RUNS" ] && [ "$active" = 1 ]; then echo "restart 0"; else echo "wait $n"; fi
}
# <<< dashboard hang restart

# >>> Tailscale Funnel watch (2026-11-10, memo maintenance-funnel-watch). The tailnet grants this node
# the Funnel capability (443, 8443, 10000) and prefs OperatorUser lets any user process change
# serve/funnel without sudo, so one `tailscale funnel` would put a dashboard on the internet, and
# Mission Control and Stocks trust what arrives from the box. No connector is approved, so AllowFunnel
# must be empty. Any entry, top-level or in a foreground session, is a FAIL (the outage push, on state
# change), and a live run turns each top-level one off (`tailscale funnel --https=<port> off`; the old
# `funnel <port> off` form errors on 1.104.5) and then puts back that port's tailnet-only serve front
# from the snapshot, so each tailnet HTTPS front survives. Every run writes state/funnel.json (the
# back office's armed-check: older than an hour = the watch is not running).
# FUNNEL_APPROVED: "host:port ..." a connector David approved may keep. None today.
TS_BIN=${TS_BIN:-tailscale}
FUNNEL_APPROVED=${FUNNEL_APPROVED:-}
FUNNEL_STATE=${FUNNEL_STATE:-state/funnel.json}
funnel_open(){ # <serve status json file> -> one "<where> <host:port>" per open, unapproved Funnel entry
  python3 - "$1" "$FUNNEL_APPROVED" <<'PYF'
import json, sys
try: d = json.load(open(sys.argv[1]))
except Exception: print("unreadable -"); sys.exit(0)
ok = set(sys.argv[2].split())
def entries(c):
    return sorted(k for k, v in ((c or {}).get("AllowFunnel") or {}).items() if v and k not in ok)
for k in entries(d): print("top", k)
for sid, c in sorted((d.get("Foreground") or {}).items()):
    for k in entries(c): print("fg:" + sid, k)
PYF
}
funnel_proxy(){ # <serve status json file> <host:port> -> the "/" handler's Proxy target, or nothing
  python3 -c 'import json,sys
d = json.load(open(sys.argv[1]))
print((((d.get("Web") or {}).get(sys.argv[2]) or {}).get("Handlers") or {}).get("/", {}).get("Proxy") or "")' "$1" "$2" 2>/dev/null
}
funnel_close(){ # <serve status json file> <host:port>: Funnel off on that port, then its tailnet serve front back
  local port=${2##*:} proxy
  proxy=$(funnel_proxy "$1" "$2")
  "$TS_BIN" funnel --https="$port" off || return 1
  [ -z "$proxy" ] || "$TS_BIN" serve --bg --https="$port" "$proxy" || return 1
}
funnel_watch(){ # <write 0|1>: read, report, close (write=1), state file; prints the FAIL name or nothing
  local snap open where hp closed=() left=() rc
  snap=$(mktemp); "$TS_BIN" funnel status --json > "$snap" 2>/dev/null; rc=$?
  open=$([ $rc -eq 0 ] && funnel_open "$snap" || echo "unreadable -")
  if [ "$open" = "unreadable -" ]; then
    echo "$(date -Is) funnel watch: could not read \`tailscale funnel status --json\` (rc $rc); nothing decided" >&2
  else
    while read -r where hp; do
      [ -n "$hp" ] || continue
      if [ "$1" = 1 ] && [ "$where" = top ] && funnel_close "$snap" "$hp" >&2; then closed+=("$hp")
      else left+=("$hp"); fi
    done <<<"$open"
    [ "$1" = 1 ] && printf '{"at": %s, "open": "%s", "closed": "%s", "left": "%s"}\n' "$(date +%s)" \
      "$(tr '\n' ' ' <<<"$open" | sed 's/ *$//')" "${closed[*]}" "${left[*]}" > "$FUNNEL_STATE"
    [ ${#closed[@]} -gt 0 ] && echo "tailscale-funnel-was-open(${closed[*]},turned-off)"
    [ ${#left[@]} -gt 0 ] && echo "tailscale-funnel-OPEN(${left[*]})"
  fi
  rm -f "$snap"
}
# <<< Tailscale Funnel watch

if [ "$MODE" = selftest ]; then
  T=$(mktemp -d); trap 'rm -rf "$T"' EXIT
  DM_STATE=$T/deadman.json; HC_LEDGER=$T/notifications.jsonl; F=0
  ok(){ if [ "$2" = "$3" ]; then echo "PASS $1"; else echo "FAIL $1 — got '$2', want '$3'"; F=$((F+1)); fi; }
  N=1791100000
  ok "plan: no state yet -> arm" "$(dm_plan $N 0 0)" arm
  ok "plan: armed a minute ago -> skip" "$(dm_plan $N $((N-60)) $((N-60+DM_AFTER)))" skip
  ok "plan: armed 54m59s ago -> skip" "$(dm_plan $N $((N-DM_REARM+1)) $((N-DM_REARM+1+DM_AFTER)))" skip
  ok "plan: armed 55 min ago -> arm" "$(dm_plan $N $((N-DM_REARM)) $((N-DM_REARM+DM_AFTER)))" arm
  ok "plan: the alarm's time passed (it went out) -> recovered" "$(dm_plan $N $((N-DM_AFTER-5)) $((N-5)))" recovered
  ok "plan: a cancelled alarm (0, 0) re-arms quietly" "$(dm_plan $N 0 0)" arm
  ok "read: no state file -> 0 0" "$(dm_read)" "0 0"
  echo 'not json' > "$DM_STATE"; ok "read: a corrupt state file -> 0 0" "$(dm_read)" "0 0"; rm -f "$DM_STATE"
  # a stub curl: records its argv, answers with $STUB_CODE
  cat > "$T/curl" <<'STUB'
#!/bin/bash
printf '%s\n' "$@" > "$(dirname "$0")/args"
printf '%s' "${STUB_CODE:-200}"
STUB
  chmod +x "$T/curl"; DM_CURL=$T/curl
  STUB_CODE=200 dm_arm selftest-topic $N; ok "arm: HTTP 200 -> 0" "$?" 0
  ok "arm: the state says when it was armed and when it fires" "$(dm_read)" "$N $((N+DM_AFTER))"
  A=$(cat "$T/args")
  ok "arm: scheduled at the due time, on the alarm's sequence id, high priority" \
    "$(grep -c -e "^At: $((N+DM_AFTER))$" -e "^https://ntfy.sh/selftest-topic/$DM_SEQ$" -e '^Priority: high$' <<<"$A")" 3
  ok "arm: a POST (no -X), never a DELETE" "$(grep -c -e '^-X$' <<<"$A")" 0
  rm -f "$DM_STATE"; STUB_CODE=000 dm_arm selftest-topic $N; ok "arm: ntfy unreachable -> 1" "$?" 1
  ok "arm: ...and no state written (the next run retries)" "$(dm_read)" "0 0"
  STUB_CODE=200 dm_cancel selftest-topic; ok "cancel: HTTP 200 -> 0" "$?" 0
  ok "cancel: a DELETE of the alarm's sequence id" "$(tr '\n' ' ' < "$T/args")" "-s -m 10 -o /dev/null -w %{http_code} -X DELETE https://ntfy.sh/selftest-topic/$DM_SEQ "
  ok "cancel: the state is cleared, so the next live run re-arms" "$(dm_read)" "0 0"
  hc_record "Spark health" "DOWN: x" '{"id":"abc","time":1791100123,"event":"message"}'
  hc_record "Spark health" "Recovered" ''
  ok "ledger: ntfy's own time keys the row (the dashboard's back-fill dedupes on it), tier critical" \
    "$(python3 -c 'import json,sys; r=[json.loads(l) for l in open(sys.argv[1])]; print(r[0]["time"], r[0]["channel"], r[0]["tier"], r[0]["pushed"], r[1]["pushed"])' "$HC_LEDGER")" \
    "1791100123 alerts critical True False"
  # Checked delivery (memo wa-alerts-and-boot ask 1): a fake curl first on PATH, exiting $STUB_RC
  # (22 = what `curl -f` returns on an HTTP 4xx/5xx), a temp $STATE, spool and ledger.
  mkdir -p "$T/fb"; cat > "$T/fb/curl" <<'STUB'
#!/bin/bash
printf '%s\n' "$*" >> "$(dirname "$0")/calls"
[ "${STUB_RC:-0}" = 0 ] || { echo "curl: (22) The requested URL returned error: 429" >&2; exit "$STUB_RC"; }
printf '{"id":"st%s","time":1791100200,"event":"message"}' "$RANDOM"
STUB
  chmod +x "$T/fb/curl"; PATH="$T/fb:$PATH"; TOPIC=selftest-topic
  STATE=$T/health.state; HC_SPOOL=$T/alerts_pending; HC_LEDGER=$T/deliv.jsonl; L=$T/hc.log
  run(){ hc_flush >>"$L" 2>&1; PREV=$(hc_prev); hc_report >>"$L" 2>&1; }
  calls(){ cat "$T/fb/calls" 2>/dev/null | grep -c .; }
  rows(){ cat "$HC_LEDGER" 2>/dev/null | grep -c .; }
  printf 'old-x' > "$STATE"; FAIL=(new-y); NOW=new-y
  STUB_RC=22 run
  ok "delivery: curl is -fsS (an HTTP error is a failure, not a body)" "$(grep -c -- '^-fsS -m 10 ' "$T/fb/calls")" 1
  ok "delivery: curl fails -> \$STATE unchanged" "$(cat "$STATE")" old-x
  ok "delivery: ...and the push is spooled with the state it reports" \
    "$(python3 -c 'import json,sys; r=[json.loads(l) for l in open(sys.argv[1])]; print(len(r), r[0]["state"], r[0]["body"], r[0]["priority"])' "$HC_SPOOL")" \
    "1 new-y DOWN: new-y high"
  ok "delivery: ...and no ledger row claims it was pushed" "$(rows)" 0
  STUB_RC=22 run
  ok "delivery: still down next run -> retried once, not spooled twice" "$(calls) $(grep -c . "$HC_SPOOL")" "2 1"
  : > "$T/fb/calls"; STUB_RC=0 run
  ok "delivery: next run with curl working delivers the spooled push exactly once" "$(calls)" 1
  ok "delivery: ...\$STATE takes its state and the spool is cleared" "$(cat "$STATE") $([ -e "$HC_SPOOL" ] && echo spool || echo none)" "new-y none"
  ok "delivery: ...one ledger row, pushed, marked late" \
    "$(python3 -c 'import json,sys; r=[json.loads(l) for l in open(sys.argv[1])]; print(len(r), r[0]["pushed"], "delivered late" in r[0]["reason"])' "$HC_LEDGER")" \
    "1 True True"
  : > "$T/fb/calls"; STUB_RC=0 run
  ok "delivery: a quiet run after it sends nothing" "$(calls)" 0
  FAIL=(); NOW=""; STUB_RC=22 run; STUB_RC=0 run
  ok "delivery: a recovery that failed once goes out on the next run, \$STATE cleared" \
    "$(tail -1 "$HC_LEDGER" | python3 -c 'import json,sys; print(json.load(sys.stdin)["message"])') [$(cat "$STATE")]" \
    "Recovered — all checks green []"
  : > "$HC_LEDGER"; : > "$T/fb/calls"; NOWS=$(date +%s)
  printf '{"ts": %s, "title": "Spark health", "tags": "warning", "priority": "high", "body": "DOWN: stale", "state": "stale"}\n{"ts": %s, "title": "Spark health", "tags": "warning", "priority": "high", "body": "DOWN: fresh", "state": "fresh"}\n' \
    $((NOWS - HC_SPOOL_MAX - 60)) $((NOWS - 60)) > "$HC_SPOOL"
  STUB_RC=0 hc_flush >>"$L" 2>&1
  ok "spool: a line older than 24 h is dropped with a log line, never sent" \
    "$(grep -c 'dropped undelivered after 24h.*DOWN: stale' "$L") $(grep -c 'DOWN: stale' "$T/fb/calls")" "1 0"
  ok "spool: ...its ledger row says dropped, pushed false; the fresh one is delivered" \
    "$(python3 -c 'import json,sys; r=[json.loads(l) for l in open(sys.argv[1])]; print(r[0]["pushed"], "dropped" in r[0]["reason"], r[1]["message"], r[1]["pushed"])' "$HC_LEDGER") $(cat "$STATE")" \
    "False True DOWN: fresh True fresh"
  printf '{"ts": %s, "title": "A", "tags": "t", "priority": "", "body": "first", "state": "a"}\n' "$NOWS" > "$HC_SPOOL"
  : > "$T/fb/calls"; STUB_RC=22 hc_flush >>"$L" 2>&1; STUB_RC=0 hc_post B t "" second b >>"$L" 2>&1
  ok "spool: while a backlog stands a new push queues behind it (order holds), not sent" \
    "$(calls) $(python3 -c 'import json,sys; print(" ".join(json.loads(l)["body"] for l in open(sys.argv[1])))' "$HC_SPOOL")" \
    "1 first second"
  # UPS power (2026-10-17): fixture upsc output on a stub upsc and lsusb, and a stub notify.sh that
  # records its argv and exits $NOTIFY_RC. Never the real UPS, never a real push.
  mkdir -p "$T/ups"; UPS_STATE=$T/ups.json; UPS_UPSC=$T/ups/upsc; UPS_LSUSB=$T/ups/lsusb; UPS_NOTIFY=$T/ups/notify
  cat > "$UPS_UPSC" <<'STUB'
#!/bin/bash
echo "Init SSL without certificate database" >&2
cat "$(dirname "$0")/fixture"; exit "${UPSC_RC:-0}"
STUB
  printf '#!/bin/bash\nexit "${LSUSB_RC:-0}"\n' > "$UPS_LSUSB"
  cat > "$UPS_NOTIFY" <<'STUB'
#!/bin/bash
printf '%s\n' "$*" >> "$(dirname "$0")/pushes"
exit "${NOTIFY_RC:-0}"
STUB
  chmod +x "$UPS_UPSC" "$UPS_LSUSB" "$UPS_NOTIFY"; export UPSC_RC=0 LSUSB_RC=0 NOTIFY_RC=0
  fx(){ # <ups.status> [charge] [runtime s]: a CP1500AVRLCD3 reading as `upsc cyberpower` prints it
    printf 'battery.charge: %s\nbattery.charge.low: 10\nbattery.runtime: %s\nbattery.runtime.low: 300\ndevice.model: CP1500AVRLCD3\nups.load: 4\nups.status: %s\n' \
      "${2:-100}" "${3:-14300}" "$1" > "$T/ups/fixture"; UPSC_RC=0
  }
  fxerr(){ printf 'Error: %s\n' "$1" > "$T/ups/fixture"; UPSC_RC=1; }
  U=$N; BOOT=$((U - 86400))
  ustep(){ U=$((U + 900)); ups_step "$U" "$BOOT" >>"$L" 2>&1; }
  pushes(){ cat "$T/ups/pushes" 2>/dev/null | grep -c .; }
  lastp(){ tail -1 "$T/ups/pushes" 2>/dev/null; }
  told(){ python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(d["power"], d["link"], d["link_bad"], int(bool(d["ob_since"])))' "$UPS_STATE"; }
  has(){ grep -c -F -- "$1" <<<"$2"; }
  fx OL; ok "ups read: OL" "$(ups_read)" "OL 100 14300 OL"
  fx "OL CHRG" 97; ok "ups read: OL CHRG is on line" "$(ups_read)" "OL 97 14300 OL CHRG"
  fx "OB DISCHRG" 87 9000; ok "ups read: OB DISCHRG is on battery" "$(ups_read)" "OB 87 9000 OB DISCHRG"
  fx "OB DISCHRG LB" 9 280; ok "ups read: OB DISCHRG LB is low battery" "$(ups_read)" "LB 9 280 OB DISCHRG LB"
  fx "OB LB" 9 280; ok "ups read: OB LB side by side is low battery" "$(ups_read | cut -d' ' -f1)" LB
  fx "FSD OB LB" 9 280; ok "ups read: FSD OB LB (upsmon shutting down) is low battery" "$(ups_read | cut -d' ' -f1)" LB
  fx "OL CHRG LB" 8; ok "ups read: OL LB (recharging after a cut) is on line, not a shutdown" "$(ups_read | cut -d' ' -f1)" OL
  fxerr "Data stale"; ok "ups read: Data stale is no reading" "$(ups_read)" "LINK - - Error: Data stale"
  fxerr "Driver not connected"; ok "ups read: Driver not connected is no reading" "$(ups_read)" "LINK - - Error: Driver not connected"
  fx OL; LSUSB_RC=1; ok "ups read: 0764:0601 gone from lsusb is no reading, whatever upsc says" "$(ups_read)" "LINK - - 0764:0601 missing from lsusb"
  LSUSB_RC=0
  fx OL; ustep
  ok "ups: first run on line pushes nothing, writes the state" "$(pushes) $(told)" "0 OL ok 0 0"
  fx "OB DISCHRG" 87 9000; ustep
  ok "ups: OL -> OB pushes once, critical on alerts, charge and minutes left" \
    "$(pushes) $(has '--tier critical alerts Spark on battery Spark on battery: 87%, ~150 min left.' "$(lastp)") $(told)" "1 1 OB ok 0 1"
  ustep; ok "ups: still on battery next run -> nothing more" "$(pushes)" 1
  fx "OB DISCHRG LB" 9 280; ustep
  ok "ups: OB -> LB pushes critical 'shutting down at low battery'" \
    "$(pushes) $(has '--tier critical alerts Spark shutting down Spark shutting down at low battery: 9%, ~4 min left.' "$(lastp)") $(told)" "2 1 LB ok 0 1"
  BOOT=$((U + 300)); fx "OL CHRG" 12 1200; ustep
  ok "ups: back on line after a shutdown -> one critical recovery line that says it shut down" \
    "$(pushes) $(has '--tier critical alerts Spark power back Power back: the Spark is on line again, battery 12%.' "$(lastp)") $(has 'it shut down on the battery and came back up at' "$(lastp)") $(told)" \
    "3 1 1 OL ok 0 0"
  ustep; ok "ups: on line again next run -> nothing" "$(pushes)" 3
  fx "OB DISCHRG" 80 8000; NOTIFY_RC=6; ustep
  ok "ups: an undelivered on-battery push (notify.sh non-zero) leaves told on OL, the cut remembered" "$(pushes) $(told)" "4 OL ok 0 1"
  NOTIFY_RC=0; ustep
  ok "ups: ...and is retried next run, then told" "$(pushes) $(has 'Spark on battery' "$(lastp)") $(told)" "5 1 OB ok 0 1"
  fx OL; ustep; fx "OB DISCHRG" 95 13000; NOTIFY_RC=6; ustep; NOTIFY_RC=0; fx OL; ustep
  ok "ups: a cut whose push never got out is still reported when the power returns" \
    "$(pushes) $(has 'On battery ~15 min' "$(lastp)") $(has 'The on-battery push never got out' "$(lastp)") $(told)" "8 1 1 OL ok 0 0"
  fxerr "Data stale"; ustep
  ok "ups: one run with no reading -> nothing yet" "$(pushes) $(told)" "8 OL ok 1 0"
  ustep
  ok "ups: two in a row -> actionable, with the reason and the fix" \
    "$(pushes) $(has '--tier actionable alerts UPS data link lost' "$(lastp)") $(has 'Error: Data stale' "$(lastp)") $(has 'sudo systemctl reset-failed nut-driver@cyberpower; sudo systemctl start nut-driver@cyberpower' "$(lastp)") $(told)" \
    "9 1 1 1 OL lost 2 0"
  ustep; ok "ups: a third run with no reading -> nothing more" "$(pushes) $(told)" "9 OL lost 3 0"
  fx OL; ustep
  ok "ups: the reading comes back -> one line" "$(pushes) $(has '--tier actionable alerts UPS data link back' "$(lastp)") $(told)" "10 1 OL ok 0 0"
  LSUSB_RC=1; ustep; ustep
  ok "ups: 0764:0601 missing from lsusb two runs in a row -> link lost" "$(pushes) $(has '0764:0601 missing from lsusb' "$(lastp)")" "11 1"
  LSUSB_RC=0; fx "OB DISCHRG" 70 7000; ustep
  ok "ups: the link returns during a cut -> ONE critical push that says both" \
    "$(pushes) $(has '--tier critical alerts Spark on battery' "$(lastp)") $(has 'The UPS data link is back too.' "$(lastp)") $(told)" "12 1 1 OB ok 0 1"
  fxerr "Driver not connected"; ustep
  ok "ups: no reading during a cut keeps the cut (no push, no false recovery)" "$(pushes) $(told)" "12 OB ok 1 1"
  fx OL; ustep; ok "ups: ...and the return to line is reported" "$(pushes) $(has 'Spark power back' "$(lastp)")" "13 1"
  echo 'not json' > "$UPS_STATE"; ustep
  ok "ups: a corrupt state file reads as empty (no crash, no push)" "$(pushes) $(told)" "13 OL ok 0 0"
  cp "$UPS_STATE" "$T/ups/before"
  ok "ups: write=0 (the dry run) says what it would push ..." \
    "$(ups_plan 0 $((U + 900)) "$BOOT" OB 50 3000 "OB DISCHRG" | cut -f1-2)" "$(printf 'critical\tSpark on battery')"
  ok "ups: ... and writes nothing" "$(cmp -s "$UPS_STATE" "$T/ups/before" && echo same)" same
  ok "the outage alarm's own checks are still read by the back office (chk lines)" \
    "$(grep -c '^chk [0-9]' "$0" | awk '{print ($1 >= 8)}')" 1
  ok "dash: :8900 answers -> ok, count reset" "$(dash_plan 1 0 1)" "ok 0"
  ok "dash: first failed probe -> wait 1 (one slow minute is not a hang)" "$(dash_plan 0 1 1)" "wait 1"
  ok "dash: second failed probe in a row, unit active -> restart, count reset" "$(dash_plan 1 1 1)" "restart 0"
  ok "dash: failing but the unit is not active -> systemd's, keep counting" "$(dash_plan 1 1 0)" "wait 2"
  ok "dash: no count file yet -> treated as 0" "$(dash_plan '' 1 1)" "wait 1"
  # Funnel watch: a stub tailscale that prints a fixture and records every call
  mkdir -p "$T/ts"; TS_BIN=$T/ts/tailscale; FUNNEL_STATE=$T/funnel.json
  printf '#!/bin/bash\necho "$*" >> %s/ts/calls\n[ "$1 $2" = "funnel status" ] && cat %s/ts/status.json\nexit 0\n' "$T" "$T" > "$TS_BIN"; chmod +x "$TS_BIN"
  H=<host>.<tailnet>.ts.net
  echo '{"TCP":{"443":{"HTTPS":true}},"Web":{"'$H':443":{"Handlers":{"/":{"Proxy":"http://<host-ip>:8088"}}}}}' > "$T/ts/status.json"
  ok "funnel: today's config (serve fronts, no AllowFunnel) -> no FAIL, nothing turned off" \
    "$(funnel_watch 1)|$(grep -c ' off' "$T/ts/calls")" "|0"
  ok "funnel: ...and the state file says it looked" "$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["open"])' "$FUNNEL_STATE")" ""
  echo '{"TCP":{"443":{"HTTPS":true}},"Web":{"'$H':443":{"Handlers":{"/":{"Proxy":"http://<host-ip>:8088"}}}},"AllowFunnel":{"'$H':443":true}}' > "$T/ts/status.json"
  : > "$T/ts/calls"
  ok "funnel: an AllowFunnel entry fires a FAIL and is turned off" "$(funnel_watch 1)" "tailscale-funnel-was-open($H:443,turned-off)"
  ok "funnel: ...with the 1.104 form, then the tailnet serve front put back" \
    "$(grep -v status "$T/ts/calls" | tr '\n' ';')" "funnel --https=443 off;serve --bg --https=443 http://<host-ip>:8088;"
  : > "$T/ts/calls"
  ok "funnel: the dry run reports it OPEN and turns nothing off" "$(funnel_watch 0)|$(grep -vc status "$T/ts/calls")" "tailscale-funnel-OPEN($H:443)|0"
  ok "funnel: an approved connector's entry is left alone" "$(FUNNEL_APPROVED="$H:443" funnel_watch 0)" ""
  echo '{"Foreground":{"abc":{"AllowFunnel":{"'$H':8443":true}}}}' > "$T/ts/status.json"; : > "$T/ts/calls"
  ok "funnel: a foreground session's funnel fires too (left open: its process owns it)" \
    "$(funnel_watch 1)|$(grep -vc status "$T/ts/calls")" "tailscale-funnel-OPEN($H:8443)|0"
  echo 'not json' > "$T/ts/status.json"
  ok "funnel: an unreadable status decides nothing (no FAIL)" "$(funnel_watch 1 2>/dev/null)" ""
  # UPS battery health (2026-11-25): the same stub upsc, a stub upscmd that records its argv and exits
  # $UPSCMD_RC, a scratch state file and password. Never the real UPS.
  UPS_UPSCMD=$T/ups/upscmd; UPS_TEST_STATE=$T/ups_selftest.json; UPS_TEST_PW=$T/ups/pw; echo pw > "$UPS_TEST_PW"
  printf '#!/bin/bash\nprintf "%%s\\n" "$*" >> "$(dirname "$0")/cmds"\nexit "${UPSCMD_RC:-0}"\n' > "$UPS_UPSCMD"
  chmod +x "$UPS_UPSCMD"; export UPSCMD_RC=0
  fxb(){ printf 'battery.charge: %s\nups.status: %s\nups.test.result: %s\n' "$2" "$1" "$3" > "$T/ups/fixture"; UPSC_RC=0; }
  cmds(){ cat "$T/ups/cmds" 2>/dev/null | grep -c .; }
  B=$N; printf '{"at": %s}\n' $((B - 10 * 86400)) > "$UPS_TEST_STATE"
  fxb OL 100 "Done and passed"
  ok "battery: passed 10 days ago -> nothing to say, no test" "$(ups_battery 1 $B 7 2>/dev/null)|$(cmds)" "|0"
  fxb "OL RB" 100 "Done and passed"
  ok "battery: RB in ups.status -> replace" "$(ups_battery 0 $B 7)" "ups-battery(replace)"
  fxb OL 100 "Done and warning"
  ok "battery: a self-test that ended in a warning -> needs a look" "$(ups_battery 0 $B 7)" "ups-battery(self-test: Done-and-warning)"
  fxb OL 100 "Done and error"; ok "battery: NUT's 'Done and error' (the test failed) -> needs a look" "$(ups_battery 0 $B 7)" "ups-battery(self-test: Done-and-error)"
  fxb OL 100 "Aborted"; ok "battery: an aborted test -> needs a look" "$(ups_battery 0 $B 7)" "ups-battery(self-test: Aborted)"
  fxb OL 100 "In progress"; ok "battery: a test in progress is not a finding" "$(ups_battery 0 $B 7)" ""
  rm -f "$UPS_TEST_STATE"; fxb OL 100 "No test initiated"
  ok "battery: no test on record -> says so (the armed-check)" "$(ups_battery 0 $B 7)" "ups-battery(no self-test in 120 d)"
  ok "battery: due, but a dry run starts nothing" "$(ups_battery 0 $B 7 >/dev/null; cmds)" 0
  ok "battery: due, but 14Z is outside the quiet batch" "$(ups_battery 1 $B 14 >/dev/null 2>&1; cmds)" 0
  fxb "OL CHRG" 97 "No test initiated"
  ok "battery: due, but charging -> waits" "$(ups_battery 1 $B 7 >/dev/null 2>&1; cmds)" 0
  fxb OL 100 "No test initiated"; UPSCMD_RC=1
  ok "battery: the login fails -> no state written, tried again next run" \
    "$(ups_battery 1 $B 7 >/dev/null 2>&1; cmds; [ -f "$UPS_TEST_STATE" ] && echo written || echo none)" "$(printf '1\nnone')"
  UPSCMD_RC=0
  ok "battery: due, 07Z, on line at 100% -> one quick test as the selftest user, state written" \
    "$(ups_battery 1 $B 7 >/dev/null 2>&1; tail -1 "$T/ups/cmds"; python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["at"])' "$UPS_TEST_STATE")" \
    "$(printf -- '-u selftest -p pw cyberpower test.battery.start.quick\n%s' $B)"
  ok "battery: the next run inside 90 days starts nothing more" "$(ups_battery 1 $((B + 900)) 7 2>/dev/null; cmds)" 2
  [ $F -eq 0 ] && echo "ALL PASS" || echo "$F FAILED"
  exit $([ $F -eq 0 ] && echo 0 || echo 1)
fi

TOPIC=$(python3 -c "import json;print(json.load(open('config/ntfy.json'))['channels']['alerts'])") || exit 1
if [ "$MODE" = cancel ]; then
  if dm_cancel "$TOPIC"; then echo "$(date -Is) dead-box alarm cancelled (the next live run re-arms it)"; exit 0; fi
  echo "$(date -Is) dead-box alarm: cancel FAILED (ntfy did not answer 200)" >&2; exit 1
fi
# <<< dead-box alarm functions

# chk PORT NAME [HOST] [EXTRA_OK_CODES]: up is any 2xx/3xx, plus the codes a service answers
# on / by design (the Justin desk says 403 there). A port David switched off on purpose
# (config/paused.json, in force while its keepalive cron line is commented `# PAUSED`) is not
# checked at all — it is paused, not down (2026-09-26, memo from stocks).
chk(){
  python3 bin/paused.py port "$1" >/dev/null 2>&1 && return
  local c; c=$(curl -s -m 5 -o /dev/null -w '%{http_code}' "http://${3:-localhost}:$1/")
  case "$c" in 2??|3??) return ;; esac
  case " ${4:-} " in *" $c "*) return ;; esac
  FAIL+=("$2(:$1)")
}
# chkts PORT NAME: a `tailscale serve` HTTPS front. The box can't resolve ts.net
# (--accept-dns=false; curl exits 6), so pin the name to our tailnet IP.
chkts(){
  local h=<host>.<tailnet>.ts.net c
  c=$(curl -s -m 5 -o /dev/null -w '%{http_code}' --resolve "$h:$1:<host-ip>" "https://$h:$1/")
  case "$c" in 2??|3??) return ;; esac
  FAIL+=("$2(:$1)")
}
# retired, no longer checked: ApplyNow(:3000), OpenWebUI(:8080), opensearch, ollama,
# FamilyVault(:5000) archived 2026-08-08
chk 8000 ClientCoWiki
chk 8001 ClientCoApp                # the clientco app, its front door since 10-03 (memo clientco-app-8001)
# Pokerlog(:8088) + its :443 serve front retired 2026-11-22 with ~/poker (David: "we don't need a
# poker project, pocket tells is priority"; restart notes in ~/archive/CLAUDE.md)
# :8090 is the App Store build (pokerapp.service) and :8443 its own HTTPS origin — always-on, how
# David opens that build on his phone (memo from poker-appstore, 2026-10-02). Same IP binding.
chk 8090 PokerAppStore <host-ip>
# :8094 is the casino trainer preview (casino-trainer-app.service, ~/casino-trainer, static only; 2026-12-18)
chk 8094 CasinoTrainer <host-ip>
# :8913 is its tailscale serve HTTPS front: a phone keeps an offline copy only from https (memo from casino-trainer, 2026-12-27)
chkts 8913 CasinoTrainerHTTPS
# :8097 is the Sandhold preview (sandhold-app.service, ~/mobile-games/sandhold, static only; 2026-12-28), :8914 its HTTPS front
chk 8097 Sandhold <host-ip>
chkts 8914 SandholdHTTPS
chkts 8443 PokerAppStoreHTTPS
chk 8787 StocksDash
chk 8900 MissionControl
chk 8910 HBSCasework
# :8911 is the tailscale serve HTTPS front for :8910 — David's Home Screen icon (memo from hbs, 2026-09-29)
chkts 8911 HBSCaseworkHTTPS
# The Spark browser (2026-10-04, bin/browser.py): Chrome's DevTools and the web viewer, both loopback;
# :8912 is the viewer's tailnet HTTPS front. :5999 (VNC) is not HTTP; the viewer answering covers it.
chk 9222 SparkBrowser
chk 6080 SparkBrowserView
chkts 8912 SparkBrowserHTTPS
# A WEDGED Chrome still answers /json/version, so chk 9222 stays green (11-17 10:51Z -> 11-18 02:18Z: every
# read timed out on Page.enable for ~15 h while every unit read active). `browser.py alive` opens a real tab;
# two failed looks with DevTools up = wedged, and --heal restarts maintenance-browser (never twice in 30 min,
# 3 a day) and looks again. Never in FAIL and never a push: a wedge the restart did not cure is the janitor's
# finding (rule browser-wedged, from state/browser_alive.json). Memo spark-browser-wedged-unnoticed, 2026-11-18.
if ! python3 bin/paused.py port 9222 >/dev/null 2>&1; then
  if [ -n "${HEALTHCHECK_DRY:-}" ]; then timeout 300 python3 bin/browser.py alive --dry || true
  else timeout 300 python3 bin/browser.py alive --heal >> logs/browser_alive.log 2>&1 || true; fi
fi
chk 8790 JustinDesk localhost 403
chk 19999 Netdata
curl -sf -m 5 -o /dev/null "http://127.0.0.1:11434/api/tags" || FAIL+=("ollama(:11434)")   # local AI is production now (sentinel/digest/scoring depend on it)
# Every local job binds to a ROLE in config/models.json and pre-checks it before running.
# A role with no installed model means those jobs exit 75 tonight — catch it now, not from
# an empty report tomorrow. Exit 2 = unservable (alert); exit 1 = running on a fallback (don't).
python3 bin/models.py check >/dev/null 2>&1; [ $? -ge 2 ] && FAIL+=("local-model-role-unservable")

# >>> always-on user units (2026-10-01; one block for :8900 since 2026-09-28). cron = jobs that
# finish; anything always up is a systemd user unit whose source lives in its project repo and is
# installed with `systemctl --user link` (PROJECT_STANDARDS §4). Every ENABLED user unit whose
# file resolves into a project folder (~/<project>/…, not ~/.config) is picked up here without an
# edit: it must be active AND capped. MemoryMax is a guardrail — CPU and GPU share one memory
# pool with Ollama and the Stocks model jobs — so `infinity` (an edit or a drop-in that lost the
# line) is loud. Disabled = its owner rolled back to cron on purpose: stands down. Labels:
# `<unit>.service` (not active), `<unit>-uncapped`. A unit copied into ~/.config instead of linked
# is NOT seen. The chk probes above stay: systemd only sees a
# process that exits; a hung one needs the probe. Discovery is itself a guardrail: if it misses
# maintenance-dashboard while that unit is enabled, it is inert and says so.
UNITS_SEEN=()
while IFS='|' read -r id frag ufs act mmax; do
  [ -n "$id" ] || continue
  real=$(readlink -f "$frag" 2>/dev/null)
  case "$real" in "$HOME"/.*|"") continue ;; "$HOME"/*/*) ;; *) continue ;; esac
  [ "$ufs" = enabled ] || continue
  n=${id%.service}; UNITS_SEEN+=("$n")
  [ "$act" = active ] || FAIL+=("$n.service")
  [ "$mmax" = infinity ] && FAIL+=("$n-uncapped")
done < <(systemctl --user list-unit-files --type=service --state=enabled --no-legend 2>/dev/null | awk '{print $1}' \
  | xargs -r systemctl --user show -p Id,FragmentPath,UnitFileState,ActiveState,MemoryMax 2>/dev/null \
  | awk -v RS= -F'\n' '{ delete v; for (k = 1; k <= NF; k++) { e = index($k, "="); v[substr($k, 1, e - 1)] = substr($k, e + 1) }
                          print v["Id"] "|" v["FragmentPath"] "|" v["UnitFileState"] "|" v["ActiveState"] "|" v["MemoryMax"] }')
if systemctl --user is-enabled --quiet maintenance-dashboard 2>/dev/null \
   && ! printf '%s\n' "${UNITS_SEEN[@]}" | grep -qx maintenance-dashboard; then
  FAIL+=("always-on-discovery-inert")
fi
# <<< always-on user units
# Tailscale Funnel watch (functions above the selftest): --dry reports and turns nothing off
_fw=1; [ -n "${HEALTHCHECK_DRY:-}" ] && _fw=0
while read -r _fn; do [ -n "$_fn" ] && FAIL+=("$_fn"); done < <(funnel_watch "$_fw")
# dashboard hang restart (functions above the selftest): live runs only; --dry writes and restarts nothing
if [ -z "${HEALTHCHECK_DRY:-}" ] && systemctl --user is-enabled --quiet maintenance-dashboard 2>/dev/null \
   && ! python3 bin/paused.py port 8900 >/dev/null 2>&1; then
  _df=0; printf '%s\n' "${FAIL[@]}" | grep -qx 'MissionControl(:8900)' && _df=1
  _da=0; systemctl --user is-active --quiet maintenance-dashboard && _da=1
  read -r _dact _dn <<<"$(dash_plan "$(cat state/dash_hang.count 2>/dev/null)" "$_df" "$_da")"
  echo "$_dn" > state/dash_hang.count
  # one RSS sample per run, for the leak's growth rate (state/dash_mem.jsonl, last 3000 rows ~ 31 days)
  _dpid=$(systemctl --user show maintenance-dashboard -p MainPID --value 2>/dev/null)
  if [ -n "$_dpid" ] && [ "$_dpid" != 0 ]; then
    _drk=$(awk '/VmRSS/{print $2}' /proc/"$_dpid"/status 2>/dev/null); _dsk=$(awk '/VmSwap/{print $2}' /proc/"$_dpid"/status 2>/dev/null)
    echo "{\"t\":$(date +%s),\"pid\":$_dpid,\"rss_kb\":${_drk:-null},\"swap_kb\":${_dsk:-null},\"failed\":$_df}" >> state/dash_mem.jsonl
    [ "$(wc -l < state/dash_mem.jsonl)" -gt 3000 ] && tail -n 3000 state/dash_mem.jsonl > state/dash_mem.jsonl.tmp \
      && mv -f state/dash_mem.jsonl.tmp state/dash_mem.jsonl
  fi
  if [ "$_dact" = restart ]; then
    _drss=$(awk '/VmRSS/{print $2" kB"}' /proc/"$(systemctl --user show maintenance-dashboard -p MainPID --value)"/status 2>/dev/null)
    echo "$(date -Is) dashboard hang: :8900 failed ${DASH_HANG_RUNS} probes in a row while active (rss ${_drss:-?}); restarting through systemd" \
      | tee -a dashboard/_server.log
    MC_CHECK_TRIGGER="healthcheck hang restart" dashboard/serve.sh restart || echo "$(date -Is) dashboard hang: restart FAILED"
  fi
fi

# Headless-Claude auth canary — coded, zero tokens (memo 2026-08-28 from hbs: OAuth refresh
# died ~08-27 and every `claude -p` job failed silently for a day). The CLI refreshes the
# token on use; an expiry >2h in the PAST with jobs scheduled hourly means refresh is dead
# and only David's interactive /login fixes it. Reads the file, spends nothing.
python3 - <<'PYEOF' || FAIL+=("claude-cli-auth(needs /login)")
import json, time, sys, os, glob, re
# The CLI refreshes this credential LAZILY, on use. A passed expiry is therefore not proof
# that refresh is broken — usually it just means nothing has called Claude for a while. That
# became the normal state on 2026-08-29 when the headless fleet moved onto
# ~/.claude/headless-token and stopped exercising the rotating one at all.
#
# Expiry alone fired three false alarms in three days (08-28 20:15, 08-29 14:15, 08-30 00:30),
# each waking David for a login he did not need. On the third, the credential refreshed itself
# two seconds after the alarm and both auth paths tested fine.
#
# So: a stale expiry is the TRIGGER, and a real auth failure in a job log is the EVIDENCE.
# Both, or it stays quiet. Still zero tokens — this only reads files.
try:
    c = json.load(open("/home/user/.claude/.credentials.json"))
    exp = (c.get("claudeAiOauth") or {}).get("expiresAt", 0)
    exp = exp / 1000 if exp > 1e12 else exp
    if not (exp and time.time() - exp > 2 * 3600):
        sys.exit(0)                       # not stale — nothing to think about
    # A bare "401" matches sshd[401242] and any log that happens to contain the digits, which
    # made the first version of this fire on an apt log. The number must stand alone AND sit
    # near auth words; the rest are phrases that only ever mean one thing.
    pat = re.compile(r"\b401\b[^\n]{0,60}(?:auth|unauthoriz|token|api[ _-]?key)"
                     r"|(?:auth|unauthoriz|token|api[ _-]?key)[^\n]{0,60}\b401\b"
                     r"|invalid[ _-]?api[ _-]?key"
                     r"|oauth token .{0,25}expired"
                     r"|please run /login"
                     r"|authentication_error", re.I)
    cut = time.time() - 3 * 3600
    logs = glob.glob(os.path.expanduser("~/*/logs/*.log")) + \
           glob.glob(os.path.expanduser("~/*/*/logs/*.log"))
    for p in logs:
        try:
            if os.path.getmtime(p) < cut:
                continue                  # nothing written recently — no evidence either way
            with open(p, errors="replace") as fh:
                fh.seek(max(0, os.path.getsize(p) - 20000))
                if pat.search(fh.read()):
                    sys.exit(1)           # stale AND a job actually failed on auth
        except Exception:
            continue
    sys.exit(0)                           # stale but nothing is failing — the box is just idle
except Exception:
    sys.exit(0)   # unreadable file is not proof of dead auth — don't false-alarm
PYEOF

# The phone's Remote Control sign-in — its OWN credential (memo 2026-09-28 from home). The Claude
# app and claude.ai/code reach this box through the RC host, which runs on
# ~/.claude/.credentials.json → claudeAiOauth: not the fleet's headless-token, not the desktop
# app's token. It lasts about a month (refreshTokenExpiresAt) and was dead 09-24 → 09-28 with this
# watchdog green: the canary above needs a job-log auth failure, and no job uses that credential.
# Definitive and zero-token — `check-login` reads booleans and timestamps, never prints a token:
# accessToken or refreshToken empty/missing = FAIL (auto-starts the phone sign-in below); refresh
# expiry within 72 h = a WARN, pushed once.
RCA=$(python3 bin/claude-relogin.py check-login 2>/dev/null)
case "$RCA" in
  dead:*) SOFT+=("remote-control-auth(needs sign-in)") ;;
  warn:*) WARN+=("${RCA#warn: }") ;;
esac

# Sample the GPU temperature on the watchdog's guaranteed cadence. This lived only in the
# dashboard's request path, so the 48h thermal record only accumulated while somebody had
# the page open — exactly backwards for a question ("can it run this 24/7?") that is about
# the hours nobody is watching.
T=$(nvidia-smi --query-gpu=temperature.gpu --format=csv,noheader,nounits 2>/dev/null | head -1)
G=$(nvidia-smi --query-gpu=power.draw --format=csv,noheader,nounits 2>/dev/null | head -1)
# Wall power from the UPS. It reports in 1% steps of 900W and updates slowly, so it is
# useless for a short test and fine on a 15-minute cadence — which is exactly what this is.
UL=$(upsc cyberpower ups.load 2>/dev/null)
# Numbers only: on 2026-10-17, mid-patch, nvidia-smi printed "Failed to initialize NVML: Driver/library
# version mismatch" on stdout and two rows of state/thermal.jsonl stopped being JSON (CDO memo 10-18).
case "$T" in ''|*[!0-9.]*) T= ;; esac
case "$G" in ''|*[!0-9.]*) G= ;; esac
case "$UL" in ''|*[!0-9.]*) UL= ;; esac
[ -n "$T" ] && printf '{"at": %s, "c": %s, "gpu_w": %s, "wall_w": %s}\n' \
  "$(date +%s)" "$T" "${G:-null}" "$([ -n "$UL" ] && echo "$UL * 9" | bc -l | cut -d. -f1 || echo null)" \
  >> state/thermal.jsonl

# Thermal: alert only if the card is ACTIVELY being held back, not on a temperature number.
# 80C means nothing on its own — what matters is whether the part had to give up clocks.
nvidia-smi -q -d PERFORMANCE 2>/dev/null | grep -q "HW Thermal Slowdown *: Active" && FAIL+=("gpu-thermal-throttling")

USE=$(df --output=pcent / | tail -1 | tr -dc '0-9')
[ "${USE:-0}" -ge 90 ] && FAIL+=("disk-${USE}%")

# NVMe health (memo 2026-10-03 wa-alerts-and-boot, ask 2): smartd's only hook mails root and the box
# has no mail, so a failing disk went nowhere. Once a day (state/smart.json older than 23 h, and at
# most one try an hour while it can't be read) `smart_check.py read` runs `sudo -n smartctl` and saves
# the reading; every other run reads the last verdict back with `status` (no sudo), so a FAIL holds
# between daily reads instead of "recovering" 15 minutes later. Exit 1 = FAIL disk-smart; exit 3 =
# not readable (sudo refused): logged, never a disk failure. A dry run only reads the verdict.
SM_READ=
if [ -z "${HEALTHCHECK_DRY:-}" ] && [ -z "$(find state/smart.json -mmin -1380 2>/dev/null)" ] \
   && [ -z "$(find state/smart.attempt -mmin -60 2>/dev/null)" ]; then
  touch state/smart.attempt; SM_READ=1
  SM=$(python3 bin/smart_check.py read 2>&1); SM_RC=$?
else
  SM=$(python3 bin/smart_check.py status 2>&1); SM_RC=$?
fi
case $SM_RC in
  0) [ -n "$SM_READ" ] && echo "$(date -Is) $SM" ;;
  1) FAIL+=("disk-smart"); [ -n "$SM_READ" ] && echo "$(date -Is) $SM" ;;
  3) [ -n "$SM_READ" ] && echo "$(date -Is) disk SMART not read (not a disk failure; retried hourly): $SM" ;;
  *) echo "$(date -Is) smart_check.py exited $SM_RC: $SM" ;;
esac
# smartd's own warnings (memo wa-alerts-and-boot): /etc/smartmontools/run.d/20spark, run by root,
# appends one JSON line per smartd event to $SMARTD_FLAG and never pushes (a root-run notify.sh would
# write root-owned ledger rows). FAIL disk-smartd while the newest event is under 7 days old and newer
# than state/smartd.ack; `touch ~/maintenance/state/smartd.ack` acknowledges it once handled.
SMARTD_FLAG=${SMARTD_FLAG:-/var/lib/smartmontools/spark-smartd.jsonl}
if [ -s "$SMARTD_FLAG" ] && [ -n "$(find "$SMARTD_FLAG" -mmin -10080 2>/dev/null)" ] \
   && { [ ! -e state/smartd.ack ] || [ "$SMARTD_FLAG" -nt state/smartd.ack ]; }; then
  FAIL+=("disk-smartd($(tail -n1 "$SMARTD_FLAG" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("failtype") or "?")' 2>/dev/null))")
fi

# Every declared backup source must be fresh (config/backups.json is the one list —
# this used to hardcode Stocks, which is why nothing noticed that the poker app's live
# database had no backup at all). backup.py check exits 1 if anything is stale.
python3 bin/backup.py check >/dev/null 2>&1 || FAIL+=("backup-stale")

# Download-speed floor — alert when rx throughput drops below ~1 MB/s. Fetch 1 MB from
# Cloudflare with a 2-second ceiling: at ≥1 MB/s the transfer completes in time; below
# that (the wlP9s9 link fell to 28 KB/s for 19 days from 09-03 unnoticed) it times out.
# DNS + TLS setup on a good link costs well under the 2-second budget.
# Two slow probes in a row (30 min) before it fails (2026-11-22): a single slow probe that passed on
# the next run came and went all week, and each come-and-go re-sent the whole DOWN list while
# remote-control-auth stood (38 "Spark health" pushes 11-15..22). A link that is really slow (the
# 19-day case above) still fails on its second run. The count is state/download_slow.count, the same
# pattern as state/dash_hang.count; --dry reads it and writes nothing.
DS_RUNS=2
if curl -sf -m 2 -o /dev/null "https://speed.cloudflare.com/__down?bytes=1000000" 2>/dev/null; then
  _dsn=0
else
  _dsn=$(cat state/download_slow.count 2>/dev/null); _dsn=${_dsn//[^0-9]/}; _dsn=$(( ${_dsn:-0} + 1 ))
fi
[ -n "${HEALTHCHECK_DRY:-}" ] || echo "$_dsn" > state/download_slow.count
[ "$_dsn" -ge "$DS_RUNS" ] && SOFT+=("download-slow(<1MB/s)")

# UPS battery health (functions above the selftest): --dry reports and starts no test
_uw=1; [ -n "${HEALTHCHECK_DRY:-}" ] && _uw=0
while read -r _ub; do [ -n "$_ub" ] && SOFT+=("$_ub"); done < <(ups_battery "$_uw" "$(date +%s)" "$(date -u +%-H)")

# The dead-box alarm: what to do this run (header). A dry run only says.
NOW_S=$(date +%s)
read -r DM_AT DM_DUE <<<"$(dm_read)"
DM_DO=$(dm_plan "$NOW_S" "$DM_AT" "$DM_DUE")

# HEALTHCHECK_DRY=1 (or --dry) stops here and prints what this run found: no state written, no
# push, no re-auth started, the alarm neither armed nor moved — how a session checks a change
# against the live box without paging David.
if [ -n "${HEALTHCHECK_DRY:-}" ]; then
  printf 'FAIL: %s\n' "${FAIL[*]:-none}"
  printf 'SOFT (status page, never paged): %s\n' "${SOFT[*]:-none}"
  printf 'WARN: %s\n' "${WARN[*]:-none}"
  printf 'remote-control-auth: %s\n' "${RCA:-no answer from check-login}"
  printf 'undelivered alerts spooled: %s (%s; a live run retries them first)\n' \
    "$(cat "$HC_SPOOL" 2>/dev/null | grep -c .)" "$HC_SPOOL"
  printf 'disk SMART: %s\n' "${SM:-not checked}"
  read -r U_CLS U_CH U_RT U_DET <<<"$(ups_read)"
  printf 'UPS: %s (battery %s%%, runtime %s s; %s); would push: %s\n' "$U_CLS" "$U_CH" "$U_RT" "$U_DET" \
    "$(ups_plan 0 "$NOW_S" "$(awk '/^btime/{print $2}' /proc/stat)" "$U_CLS" "$U_CH" "$U_RT" "$U_DET" | cut -f1-3 | sed 's/\t/ · /g' | grep . || echo nothing)"
  if [ "$DM_AT" -gt 0 ]; then
    printf 'dead-box alarm: would %s (armed %s min ago; ntfy delivers it at %s unless re-armed)\n' \
      "$DM_DO" "$(( (NOW_S - DM_AT) / 60 ))" "$(dm_et "$DM_DUE")"
  else
    printf 'dead-box alarm: would %s (not armed yet)\n' "$DM_DO"
  fi
  exit 0
fi

if [ "$DM_DO" != skip ]; then
  if dm_arm "$TOPIC" "$NOW_S"; then
    if [ "$DM_DO" = recovered ]; then
      echo "$(date -Is) dead-box alarm had gone out (due $(dm_et "$DM_DUE")); heartbeat back, re-armed"
      bin/notify.sh --tier critical alerts "Spark heartbeat back" "The watchdog is checking in again ($(dm_et "$NOW_S")). It last re-armed the dead-box alarm at $(dm_et "$DM_AT"), so 'Spark silent' went out at $(dm_et "$DM_DUE"). A reboot also sends 'Spark back up'; Mission Control › Box › Health has the rest."
    fi
    DM_AT=$NOW_S
  else
    echo "$(date -Is) dead-box alarm: re-arm failed (ntfy did not answer 200); retrying next run"
  fi
fi
[ $((NOW_S - DM_AT)) -gt $DM_UNARMED ] && FAIL+=("dead-box-alarm-unarmed")

# Undelivered pushes first (hc_flush, above), then what David was last told is PREV: the newest
# spooled state while a backlog stands, so neither the re-auth trigger below nor the diff repeats
# a message that is still waiting to go out.
hc_flush
PREV=$(hc_prev)

# Dead CLI auth is fixable from David's phone — when it NEWLY fails, auto-start the
# remote re-auth flow (pty scrape of `claude setup-token`, zero tokens): the OAuth link
# lands on his phone via ntfy and the code comes back through Mission Control's Claude
# tab. claude-relogin.py is idempotent while a flow is already waiting.
if printf '%s\n' "${FAIL[@]}" | grep -q "claude-cli-auth" && \
   ! grep -q "claude-cli-auth" <<<"$PREV"; then
  python3 bin/claude-relogin.py start --token >> logs/relogin.log 2>&1 &
# The phone's sign-in takes the same flow in login mode: `claude auth login --claudeai`, verified
# by `claude auth status`, then the RC host restarted. One state machine and one paste box, so
# never two flows from one run.
elif printf '%s\n' "${SOFT[@]}" | grep -q "remote-control-auth" && \
   ! grep -q "remote-control-auth" "$SOFT_STATE" 2>/dev/null; then
  python3 bin/claude-relogin.py start --login >> logs/relogin.log 2>&1 &
fi

# Drop in-dev services (config/dev.json) BEFORE the state diff — otherwise a flapping WIP
# service fires a DOWN/recovered pair every time the 5-min watchdog bounces it.
if [ ${#FAIL[@]} -gt 0 ]; then
  mapfile -t FAIL < <(printf '%s\n' "${FAIL[@]}" | python3 bin/dev.py filter)
fi

NOW=$(printf '%s\n' "${FAIL[@]}" | sort)
hc_report

# Needs a look, never an outage (2026-11-25, David: "Yes, collapse to that"): the phone's Remote Control
# sign-in and a slow download go on the hourly `Spark — status` page (drive_feed reads this file) and not in a
# "Spark health DOWN" page: all 83 of those in the 30 days to 11-25 were these two, flapping. The re-auth flow
# above still starts when the sign-in newly goes (compared with this file, before it is rewritten here).
_SNOW=$(printf '%s\n' "${SOFT[@]}" | sed '/^$/d' | sort)
[ "$_SNOW" != "$(cat "$SOFT_STATE" 2>/dev/null)" ] && echo "$(date -Is) needs a look (status page, not paged): ${SOFT[*]:-cleared}"
printf '%s' "$_SNOW" > "$SOFT_STATE"

# UPS power: on battery, low battery, back on line, the data link (functions above, after hc_report).
ups_step "$NOW_S" "$(awk '/^btime/{print $2}' /proc/stat)"

# Heads-ups: once, when the set changes and is not empty, through notify.sh (tiered and ledgered;
# the raw POST above is the outage alarm's deliberate exemption). Clearing is silent: a renewal
# pushes its own confirmation, and an expiry turns into a FAIL.
WSTATE=state/health.warn
WNOW=$(printf '%s\n' "${WARN[@]}" | sort)
if [ "$WNOW" != "$(cat "$WSTATE" 2>/dev/null)" ]; then
  printf '%s' "$WNOW" > "$WSTATE"
  if [ ${#WARN[@]} -gt 0 ]; then
    echo "$(date -Is) WARN: ${WARN[*]}"
    bin/notify.sh --tier actionable alerts "Claude sign-in expiring" "$(printf '%s\n' "${WARN[@]}")
Renew before then: Mission Control › Sessions › New sessions → Start re-auth (while this warning stands it starts the phone sign-in): http://<host-ip>:8900/#sessions/setup — or let it lapse and the watchdog starts it for you."
  fi
fi

# Usage window (memo 2026-10-03 wa-usage-window, ask 3): limit hits from every transcript into
# state/window.jsonl at most hourly (the scan state file's mtime is the clock). Never fails this run.
# RETIRED 2026-12-10 (maintenance_lead, work memo subtract-unread): the observe row beside it
# (bin/window_observe.py, what a 5-hour window gate would do next to claudeq's minute proxy). The
# proxy and the 5-hour window are gone since 2026-11-01 and nothing read state/window_observe.jsonl
# in 30 days. Restart: put back `timeout 60 python3 bin/window_observe.py observe >/dev/null 2>&1 || true`.
[ -n "$(find state/window_limits_state.json -mmin -60 2>/dev/null)" ] || timeout 120 python3 bin/window_limits.py scan >/dev/null 2>&1 || true
