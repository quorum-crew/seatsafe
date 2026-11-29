#!/usr/bin/env python3
"""Reads what scripts/aws-day.sh collected. Standard library only.

  aws_day_summary.py check <dir>       exit 3 if a run under <dir> did not pass its audit or bookings check
  aws_day_summary.py campaign-check <dir>  exit 3 if a fault run has no client failover, or the results are nested
  aws_day_summary.py hosts <inventory> <role>...   the name and address of every host with one of the roles
  aws_day_summary.py inventory-key <inventory> <key>   a top-level key of the inventory (ssh_user, ssh_key)
  aws_day_summary.py ramp-max <dir>    the median max sustainable rate of the ramp runs under <dir>
  aws_day_summary.py coord <dir>       attempt_timeout retries and replayed first answers of the runs under <dir>
  aws_day_summary.py summary <dir>     one table across every step under <dir>, as Markdown

<dir> holds <step>/<repeat>/runs.jsonl, written by clusterctl bench (one line
per run: variant, metrics, audit, bookings, verdict) or by clusterctl campaign
(one line per chaos run: Kind, Target, Verdict, AuditRules, ...).
"""
import glob
import json
import os
import re
import statistics
import sys

MS = 1e6  # ns per ms


def runs_files(root):
    """Every runs.jsonl under root, as (step, repeat, path), in step order."""
    out = []
    paths = [os.path.abspath(q) for q in glob.glob(os.path.join(root, "**", "runs.jsonl"), recursive=True)]
    dirs = {os.path.dirname(q) for q in paths}
    for path in paths:
        # A chaos run inside a bench run keeps a runs.jsonl of its own: the
        # one above it already has that run.
        parent, nested = os.path.dirname(os.path.dirname(path)), False
        while len(parent) >= len(os.path.abspath(root)):
            if parent in dirs:
                nested = True
                break
            up = os.path.dirname(parent)
            if up == parent:
                break
            parent = up
        if nested:
            continue
        # .../<step>/<repeat>/runs.jsonl, wherever root is above it
        repeat_dir = os.path.dirname(os.path.abspath(path))
        step = os.path.basename(os.path.dirname(repeat_dir))
        out.append((step, os.path.basename(repeat_dir), path))
    return sorted(out)


def read_runs(path):
    runs = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                runs.append(json.loads(line))
    return runs


def is_chaos(run):
    return "Kind" in run


def verdict(run):
    """(passed, audit, bookings, what) for a bench run or a chaos run."""
    if is_chaos(run):
        rules = run.get("AuditRules")
        audit = "-" if rules is None else ("PASS" if rules.get("pass") else "FAIL")
        bookings = run.get("Linearizable") or "-"
        ok = run.get("Verdict") in ("PASS", "SKIP")
        what = "run %s %s %s" % (run.get("Run"), run.get("Kind"), run.get("Target") or "")
        return ok, audit, bookings, what.strip() + (": " + run["Reason"] if run.get("Reason") else "")
    ok = run.get("verdict") == "PASS"
    what = "%s run %s" % (run.get("variant"), run.get("repeat"))
    return ok, run.get("audit", "-"), run.get("bookings", "-"), what + (": " + run["error"] if run.get("error") else "")


def cmd_check(root):
    bad, seen = [], 0
    for step, repeat, path in runs_files(root):
        for run in read_runs(path):
            seen += 1
            ok, audit, bookings, what = verdict(run)
            if not ok or audit == "FAIL" or bookings not in ("PASS", "-", ""):
                bad.append("%s/%s: %s (audit %s, bookings %s)" % (step, repeat, what, audit, bookings))
    if seen == 0:
        print("no run recorded under %s" % root)
        return 4
    for b in bad:
        print("FAILED: " + b)
    if not bad:
        print("%d run(s) under %s: audit and bookings verdict PASS" % (seen, root))
    return 3 if bad else 0


# Faults that take a leader away: a run of one must have measured how long
# clients waited.
LEADER_FAULTS = ("kill-leader", "pause-leader", "partition", "isolate-leader", "az-outage")


def cmd_campaign_check(root):
    """A fetched campaign is usable: its runs.jsonl is in root itself (not one
    level down, where scp -r into an existing directory would put it), no
    directory holds a copy of itself, and every fault run that took a leader
    away has a client-side failover."""
    bad = []
    top = os.path.join(root, "runs.jsonl")
    if not os.path.exists(top):
        nested = glob.glob(os.path.join(root, "*", "runs.jsonl"))
        bad.append("no runs.jsonl in %s%s" % (root, " (it is nested: %s)" % nested[0] if nested else ""))
    for dirpath, dirnames, _ in os.walk(root):
        base = os.path.basename(dirpath)
        if base in dirnames and not base.startswith("."):
            bad.append("nested directory: %s" % os.path.join(dirpath, base))
    runs = read_runs(top) if os.path.exists(top) else []
    faults = 0
    for run in runs:
        if run.get("Kind") not in LEADER_FAULTS or run.get("Verdict") == "SKIP":
            continue
        faults += 1
        if run.get("ClientFailover", -1) <= 0:
            why = run.get("ClientFailoverErr") or run.get("Reason") or "not measured"
            bad.append("run %s (%s %s): client failover %s: %s" % (run.get("Run"), run.get("Kind"), run.get("Target"), run.get("ClientFailover"), why))
    for b in bad:
        print("FAILED: " + b)
    if not bad:
        print("%d run(s), %d of them leader faults, each with a client failover; nothing nested under %s" % (len(runs), faults, root))
    return 3 if bad else 0


def inventory_hosts(path):
    """The hosts of an inventory, without a YAML library: they are written
    one per line, as - {name: ..., role: ..., public_ip: ...}."""
    hosts = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            m = re.match(r"\s*-\s*\{(.*)\}\s*(#.*)?$", line)
            if not m:
                continue
            host = {}
            for part in m.group(1).split(","):
                k, _, v = part.partition(":")
                host[k.strip()] = v.strip().strip("\"'")
            hosts.append(host)
    return hosts


def cmd_hosts(path, roles):
    for h in inventory_hosts(path):
        if h.get("role") in roles:
            print("%s %s" % (h.get("name"), h.get("public_ip") or h.get("private_ip") or h.get("name")))
    return 0


def cmd_inventory_key(path, key):
    with open(path, encoding="utf-8") as f:
        for line in f:
            m = re.match(r"%s:\s*(.*?)\s*(#.*)?$" % re.escape(key), line)
            if m:
                print(m.group(1).strip("\"'"))
                return 0
    print("")
    return 0


def cmd_ramp_max(root):
    found = []
    for _, _, path in runs_files(root):
        for run in read_runs(path):
            v = run.get("metrics", {}).get("max_sustainable_per_s")
            if v:
                found.append(v)
    if not found:
        print("no max_sustainable_per_s under %s" % root, file=sys.stderr)
        return 1
    print(int(statistics.median(found)))
    return 0


def metric_sum(run_dir, name, labels):
    """Sum of one counter, with these label values, over the routers of a run."""
    total, files = 0.0, 0
    for path in glob.glob(os.path.join(run_dir, "metrics", "router*.txt")):
        files += 1
        with open(path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if line.startswith(name + "{") and all('%s="%s"' % kv in line for kv in labels.items()):
                    try:
                        total += float(line.rsplit(None, 1)[1])
                    except (ValueError, IndexError):
                        pass
    return total if files else None


def replayed_first_answers(run_dir):
    """Orders whose only attempt, or first answered attempt, came back replayed:
    the client asked once and was told the order had been seen before."""
    path = os.path.join(run_dir, "history.jsonl")
    if not os.path.exists(path):
        return None, None
    first = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            if '"request_id"' not in line:
                continue
            a = json.loads(line)
            cur = first.get(a["request_id"])
            if cur is None or a["call_ns"] < cur["call_ns"]:
                first[a["request_id"]] = a
    replayed = sum(1 for a in first.values() if a.get("code") == "OK" and a.get("replayed"))
    return replayed, len(first)


def cmd_coord(root):
    rows = []
    for step, repeat, path in runs_files(root):
        base = os.path.dirname(path)
        for run in read_runs(path):
            if is_chaos(run):
                continue
            run_dir = os.path.join(base, run["variant"], "run-%s" % run["repeat"])
            retries = metric_sum(run_dir, "seatsafe_groupclient_retries_total", {"group": "coordinator", "reason": "attempt_timeout"})
            replayed, orders = replayed_first_answers(run_dir)
            rows.append((step, repeat, run["variant"], retries, replayed, orders))
    if not rows:
        print("no bench run under %s" % root)
        return 1
    print("| Step | Repeat | Variant | Coordinator attempt_timeout retries (routers) | Replayed first answers | Orders |")
    print("|---|---|---|---|---|---|")
    for step, repeat, variant, retries, replayed, orders in rows:
        print("| %s | %s | %s | %s | %s | %s |" % (step, repeat, variant, dash(retries, "%.0f"), dash(replayed, "%d"), dash(orders, "%d")))
    return 0


def dash(v, fmt="%s"):
    return "-" if v is None else fmt % v


def mean(vals, fmt="%.1f"):
    vals = [v for v in vals if v is not None]
    return "-" if not vals else fmt % (sum(vals) / len(vals))


def step_order(root):
    """Steps in the order aws-day.sh ran them, if it left its list."""
    order = {}
    path = os.path.join(root, ".steps")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for i, line in enumerate(f):
                order[line.strip()] = i
    return order


def cmd_summary(root):
    groups = {}  # (step, row) -> list of runs
    for step, repeat, path in runs_files(root):
        for run in read_runs(path):
            if is_chaos(run):
                target = run.get("Target") or "-"
                target = re.sub(r"^shard \d+$", "shard", target)
                if run.get("Kind") == "az-outage":
                    target = "zone"
                row = "%s, %s" % (run.get("Kind"), target) if run.get("Kind") != "none" else "none (control)"
            else:
                row = run.get("variant", "-")
            groups.setdefault((step, row), []).append(run)

    order = step_order(root)
    keys = sorted(groups, key=lambda k: (order.get(k[0], 999), k[0], k[1]))
    out = ["# Measurement day: summary", "",
           "One row per step and variant (or fault and target): the mean over its runs. Failover and availability come from the chaos runs; throughput and p50/p99.9 only exist for load runs.", "",
           "| Step | Variant or fault | Runs | Achieved /s | Confirmed orders /s | p50 ms | p99 ms | p99.9 ms | UNKNOWN | Audit | Bookings | Failover client ms | Failover Raft ms | Availability % |",
           "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    for step, row in keys:
        runs = groups[(step, row)]
        audits = [verdict(r)[1] for r in runs]
        books = [verdict(r)[2] for r in runs]
        audit = "%d/%d PASS" % (audits.count("PASS"), len([a for a in audits if a != "-"])) if any(a != "-" for a in audits) else "-"
        booking = "%d/%d PASS" % (books.count("PASS"), len([b for b in books if b not in ("-", "")])) if any(b not in ("-", "") for b in books) else "-"
        if is_chaos(runs[0]):
            unknown = [(r.get("AuditRules") or {}).get("unknown_orders") for r in runs]
            p99 = [r["P99"] / MS for r in runs if r.get("P99", -1) >= 0]
            client = [r["ClientFailover"] / MS for r in runs if r.get("ClientFailover", -1) > 0]
            raft = [r["Failover"] / MS for r in runs if r.get("Failover", -1) >= 0 and r.get("Kind") != "none"]
            avail = [r["Availability"] * 100 for r in runs if r.get("Availability", -1) >= 0]
            cells = ["-", "-", "-", mean(p99), "-", mean(unknown, "%.0f"), audit, booking, mean(client, "%.0f"), mean(raft, "%.0f"), mean(avail)]
        else:
            m = [r.get("metrics", {}) for r in runs]

            def col(name, fmt="%.1f"):
                return mean([x.get(name) for x in m], fmt)
            client = [x["client_failover_s"] * 1000 for x in m if "client_failover_s" in x]
            raft = [x["failover_s"] * 1000 for x in m if "failover_s" in x]
            achieved = col("achieved_per_s", "%.0f")
            if any("max_sustainable_per_s" in x for x in m):
                achieved = "max " + col("max_sustainable_per_s", "%.0f")
            cells = [achieved, col("confirmed_orders_per_s", "%.0f"), col("p50_ms"), col("p99_ms"), col("p99_9_ms"), col("unknown_orders", "%.0f"),
                     audit, booking, mean(client, "%.0f"), mean(raft, "%.0f"), col("availability_pct")]
        out.append("| %s | %s | %d | %s |" % (step, row, len(runs), " | ".join(cells)))

    times = os.path.join(root, ".times")
    if os.path.exists(times):
        out += ["", "## Time and cost", "", "| Step | Time | Cost at the hourly rate |", "|---|---|---|"]
        total, rate = 0, 2.30
        with open(times, encoding="utf-8") as f:
            for line in f:
                p = line.split()
                if len(p) >= 2:
                    secs = int(p[1])
                    if len(p) >= 3:
                        rate = float(p[2])
                    total += secs
                    out.append("| %s | %s | $%.2f |" % (p[0], hms(secs), secs / 3600 * rate))
        out.append("| **Total** | %s | $%.2f |" % (hms(total), total / 3600 * rate))
    print("\n".join(out))
    return 0


def hms(secs):
    h, rem = divmod(int(secs), 3600)
    m, s = divmod(rem, 60)
    return "%dh%02dm" % (h, m) if h else "%dm%02ds" % (m, s)


def main(argv):
    # Plain newlines, also from a Python on Windows: the shell that reads
    # this would otherwise get a carriage return on the end of every value.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(newline=chr(10))
    cmds = {"check": cmd_check, "campaign-check": cmd_campaign_check, "ramp-max": cmd_ramp_max, "coord": cmd_coord, "summary": cmd_summary}
    if len(argv) >= 4 and argv[1] == "hosts":
        return cmd_hosts(argv[2], argv[3:])
    if len(argv) == 4 and argv[1] == "inventory-key":
        return cmd_inventory_key(argv[2], argv[3])
    if len(argv) != 3 or argv[1] not in cmds:
        print(__doc__, file=sys.stderr)
        return 2
    return cmds[argv[1]](argv[2])


if __name__ == "__main__":
    sys.exit(main(sys.argv))
