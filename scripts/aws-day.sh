#!/usr/bin/env bash
# The measurement day: every experiment we want from the AWS cluster, in
# order of importance, using only clusterctl commands and presets. Stop it
# anywhere (Ctrl-C) and start it again: steps whose results exist are skipped.
#
#   scripts/aws-day.sh                       # the evening before: smoke, then the campaign, detached; returns
#   scripts/aws-day.sh                       # the next day: fetches and checks the campaign, then steps c to g
#   scripts/aws-day.sh -campaign-runs 300    # a shorter campaign, if it is late
#   scripts/aws-day.sh -from faults          # do "faults" and everything after it again
#   scripts/aws-day.sh -only smoke           # one step
#   scripts/aws-day.sh -skip-disk-check ...  # a local rehearsal only: no NVMe and no chronyd to check
#   scripts/aws-day.sh -quick -skip-disk-check -inventory deploy/aws/inventory.local.yaml -dir results/local/gen -out results/aws-quick
#
# Steps, most important first:
#
#   a  smoke          configure and reset; status; a short load; one leader kill; monitor up;
#                     then a 3-run detached campaign, waited for, fetched and checked
#   b  campaign       500 chaos runs (-campaign-runs N), detached on loadgen-1; the script
#                     returns once it is started, and fetches and checks it on a later start
#   c  bench          ramp (the highest rate with p99 under 100 ms), then fresh seats at 80%
#                     of that rate, 10,000 closed-loop users, the flash sale, cross-shard
#   d  faults         the fault mix: kill, pause and partition the leader of a shard and of
#                     the coordinator, a zone outage, and two controls
#   e  coord-timeout  ROUTER_COORD_ATTEMPT_MS=700: a cross-shard load with no fault, then
#                     the fault mix (it has the pause and the partition of the coordinator)
#   f  ab             pipeline-ab and follower-reads: off against on, same build
#   g  scaling        1, 2 and 3 shards; 1 against 3 replicas
#   h  tick           Raft tick of 25 against 50 ms (only with -optional)
#
# The campaign runs overnight, before the benchmarks. It and the other steps
# cannot share the cluster: a campaign kills nodes and wipes the data every
# few runs. So:
#
#   - The full campaign is started only after the smoke step's 3-run detached
#     campaign has finished, been fetched, and passed: every run PASS, a real
#     client failover in every fault run, and no nested result directories.
#     That is the first time detach, campaign-status and fetch run for real.
#   - Once the full campaign is started the script says when it should be
#     done (about 100 s a run) and returns. Nothing else runs meanwhile:
#     every other step refuses while campaign-status says RUNNING.
#   - The next start begins with campaign-status. RUNNING: it says so and
#     stops. FINISHED: it fetches and checks the results, then goes on with
#     step c. DIED (the process is gone with runs missing): it fetches what
#     there is and stops, with the command that resumes the campaign.
#
# Results: <out>/<step>/<repeat>/ (clusterctl's own files: runs.jsonl,
# summary.md and one directory per run), <out>/summary.md across all steps,
# rewritten after every step. Everything is on this machine as soon as a step
# ends: clusterctl fetches each run's files from the load generators itself,
# and a detached campaign is fetched when it has finished.
#
# Every start begins with a look at the hosts, before anything is changed:
# on every storage and coordinator host /data must be a mount of its own, on
# an NVMe device of about the instance store's size (an instance that was
# stopped and started comes back without it, and Raft would write to the
# root disk), and on every load generator chronyd must be running (the
# history check is widened by its clock error). A host that fails stops the
# script with its name, and the cluster is not touched.
#
# A run that fails its audit or its bookings verdict stops the day at once.
# Settings a step changes are put back when it ends, also when it fails.
#
# Needs: bash, Docker (to build clusterctl when bin/clusterctl is missing),
# python3 for the checks and the summary. docs/aws.md, "Measurement day".
set -euo pipefail

cd "$(dirname "$0")/.."

INVENTORY=deploy/aws/inventory.yaml
GEN=deploy/aws/gen
OUT=results/aws
QUICK=0
FROM=""
ONLY=""
OPTIONAL=0
CAMPAIGN_RUNS=""                     # -campaign-runs; default 500 (3 with -quick)
COPY_KEY=0
SKIP_DISK_CHECK=0
RATE=""                              # fixed-rate steps; default: 80% of the ramp's result
SEATS=${SEATS:-}                     # dataset size; default 1,000,000 (69,200 with -quick)
SEED=${SEED:-20261130}
COST_PER_HOUR=${COST_PER_HOUR:-2.30}
READS_RATE_CAP=${READS_RATE_CAP:-500}
CAMPAIGN_NAME=${CAMPAIGN_NAME:-day}
SMOKE_CAMPAIGN_RUNS=3                # the detached campaign that ends the smoke step
SMOKE_WAIT=${SMOKE_WAIT:-30}         # seconds between looks at it
SECONDS_PER_RUN=${SECONDS_PER_RUN:-100} # of a campaign run, for the estimate of when it ends
DATA_SIZE_GB=${DATA_SIZE_GB:-118}    # the instance store of a c6id.large; /data must be within 20% of it
SSH_CMD=${SSH_CMD:-ssh}              # the ssh program of the host checks

usage() { sed -n '2,66p' "$0" | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
  case "$1" in
    -inventory) INVENTORY=$2; shift 2 ;;
    -dir) GEN=$2; shift 2 ;;
    -out) OUT=$2; shift 2 ;;
    -quick) QUICK=1; shift ;;
    -from) FROM=$2; shift 2 ;;
    -only) ONLY=$2; shift 2 ;;
    -optional) OPTIONAL=1; shift ;;
    -campaign-runs) CAMPAIGN_RUNS=$2; shift 2 ;;
    -copy-key) COPY_KEY=1; shift ;;
    -skip-disk-check) SKIP_DISK_CHECK=1; shift ;;
    -rate) RATE=$2; shift 2 ;;
    -seats) SEATS=$2; shift 2 ;;
    -h | -help | --help) usage; exit 0 ;;
    *) echo "aws-day: unknown argument $1 (-h for help)" >&2; exit 2 ;;
  esac
done

# ---- what a run is ---------------------------------------------------------

if [ "$QUICK" = 1 ]; then
  # A rehearsal: every step, as short as clusterctl allows. A chaos run is
  # never shorter than 35 s of load, whatever -duration says.
  REPEATS=1; DURATION=10s; SMOKE_DURATION=10s; MIX_RUNS=9; QUICK_RATE_CAP=300
  CAMPAIGN_RUNS=${CAMPAIGN_RUNS:-3}
else
  REPEATS=3; DURATION=60s; SMOKE_DURATION=30s; MIX_RUNS=9; QUICK_RATE_CAP=0
  CAMPAIGN_RUNS=${CAMPAIGN_RUNS:-500}
  SEATS=${SEATS:-1000000}
fi
case "$CAMPAIGN_RUNS" in
  '' | *[!0-9]* | 0) echo "aws-day: -campaign-runs wants a positive number, got '$CAMPAIGN_RUNS'" >&2; exit 2 ;;
esac
SMOKE_RATE=300
FAULT_RATE=300

LOCAL=0
if grep -qE '^executor:[[:space:]]*local' "$INVENTORY" 2>/dev/null; then
  LOCAL=1 # one machine: no ssh, so nothing can be detached; the campaigns run attended
fi
LEAD=15s
if [ "$LOCAL" = 1 ]; then LEAD=6s; fi

CLUSTERCTL=${CLUSTERCTL:-}
if [ -z "$CLUSTERCTL" ]; then
  CLUSTERCTL=bin/clusterctl
  case "$(uname -s)" in MINGW* | MSYS* | CYGWIN*) CLUSTERCTL=bin/clusterctl.exe ;; esac
fi

PY=""
for cand in python3 python; do
  if command -v "$cand" >/dev/null 2>&1 && "$cand" -c 'import json' >/dev/null 2>&1; then PY=$cand; break; fi
done

STEPS=(smoke campaign bench faults coord-timeout ab scaling tick)

step_name() { # a letter or a name -> the name
  case "$1" in
    a) echo smoke ;; b) echo campaign ;; c) echo bench ;; d) echo faults ;;
    e) echo coord-timeout ;; f) echo ab ;; g) echo scaling ;; h) echo tick ;;
    *) echo "$1" ;;
  esac
}
known_step() {
  local s
  for s in "${STEPS[@]}"; do if [ "$s" = "$1" ]; then return 0; fi; done
  return 1
}
if [ -n "$FROM" ]; then FROM=$(step_name "$FROM"); known_step "$FROM" || { echo "aws-day: no step $FROM (steps: ${STEPS[*]})" >&2; exit 2; }; fi
if [ -n "$ONLY" ]; then ONLY=$(step_name "$ONLY"); known_step "$ONLY" || { echo "aws-day: no step $ONLY (steps: ${STEPS[*]})" >&2; exit 2; }; fi

# ---- helpers ---------------------------------------------------------------

ctl() { "$CLUSTERCTL" -inventory "$INVENTORY" -dir "$GEN" "$@"; }
py() { "$PY" scripts/aws_day_summary.py "$@"; }
say() { printf '\n== %s\n' "$*"; }

hms() {
  local s=$1
  if [ "$s" -ge 3600 ]; then printf '%dh%02dm' $((s / 3600)) $((s % 3600 / 60)); else printf '%dm%02ds' $((s / 60)) $((s % 60)); fi
}
cost() { awk -v s="$1" -v r="$COST_PER_HOUR" 'BEGIN { printf "%.2f", s / 3600 * r }'; }

loud() {
  {
    echo
    echo "################################################################################"
    echo "###"
    for line in "$@"; do echo "###  $line"; done
    echo "###"
    echo "################################################################################"
    echo
  } >&2
}

FAILED=0
stop_day() { # a run failed: say so, loudly, and end the day
  FAILED=1
  loud "STOPPED: $1" "${@:2}" "Nothing after this step was run. The results so far are in $OUT." \
    "Look at the run's directory before going on; start again with: scripts/aws-day.sh -from <step>"
  exit 1
}

# on_host <address> <command>: run a command on a host of the inventory, the
# way clusterctl reaches it: over ssh, or on this machine for a local inventory.
on_host() {
  if [ "$LOCAL" = 1 ]; then
    sh -c "$2" </dev/null
  else
    "$SSH_CMD" -i "$SSH_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=10 -o LogLevel=ERROR \
      "$SSH_USER@$1" -- "$2" </dev/null
  fi
}

# host_checks: before anything is changed, on every start. /data on every
# storage and coordinator host is the instance's own NVMe, mounted; chronyd
# runs on every load generator. Nothing is written anywhere.
host_checks() {
  local name addr out src size low high bad=() nodes=() gens=() line
  if [ "$SKIP_DISK_CHECK" = 1 ]; then
    echo "host checks SKIPPED (-skip-disk-check): /data and chronyd were not looked at. Only right for a local rehearsal."
    return 0
  fi
  if [ -z "$PY" ]; then
    loud "The host checks need python3 to read the inventory, and it is not on this machine." \
      "Nothing was done. Install it, or (for a local rehearsal only) pass -skip-disk-check."
    exit 1
  fi
  SSH_USER=$(py inventory-key "$INVENTORY" ssh_user)
  SSH_KEY=$(py inventory-key "$INVENTORY" ssh_key)
  SSH_KEY=${SSH_KEY/#\~/$HOME}
  while IFS= read -r line; do nodes+=("$line"); done < <(py hosts "$INVENTORY" storage coordinator)
  while IFS= read -r line; do gens+=("$line"); done < <(py hosts "$INVENTORY" loadgen)
  low=$((DATA_SIZE_GB * 8 / 10))
  high=$((DATA_SIZE_GB * 12 / 10))

  say "host checks: /data on ${#nodes[@]} storage and coordinator host(s), chronyd on ${#gens[@]} load generator(s)"
  for line in ${nodes[@]+"${nodes[@]}"}; do
    name=${line%% *}
    addr=${line#* }
    if ! out=$(on_host "$addr" 'mountpoint -q /data && findmnt -no SOURCE /data && df -B1 --output=size /data | tail -n 1' 2>&1); then
      bad+=("$name: /data is not a mount point of its own, or the host could not be asked: $(printf '%s' "$out" | tr '\n' ' ' | cut -c1-120)")
      continue
    fi
    src=$(printf '%s\n' "$out" | sed -n '1p' | tr -d '[:space:]')
    size=$(printf '%s\n' "$out" | sed -n '2p' | tr -d '[:space:]')
    case "$size" in '' | *[!0-9]*) size=0 ;; esac
    size=$((size / 1000000000))
    case "$src" in
      /dev/nvme*) ;;
      *)
        bad+=("$name: /data is on '$src', not on an NVMe device")
        continue
        ;;
    esac
    if [ "$size" -lt "$low" ] || [ "$size" -gt "$high" ]; then
      bad+=("$name: /data on $src is $size GB, not about $DATA_SIZE_GB GB (the instance store; DATA_SIZE_GB): the wrong disk?")
      continue
    fi
    echo "  $name: /data on $src, $size GB"
  done
  for line in ${gens[@]+"${gens[@]}"}; do
    name=${line%% *}
    addr=${line#* }
    if ! out=$(on_host "$addr" 'systemctl is-active chronyd >/dev/null && chronyc tracking' 2>&1); then
      bad+=("$name: chronyd is not active (the history check is widened by its clock error): $(printf '%s' "$out" | tr '\n' ' ' | cut -c1-120)")
      continue
    fi
    echo "  $name: chronyd active, offset $(printf '%s\n' "$out" | sed -n 's/^System time *: *//p'), root dispersion $(printf '%s\n' "$out" | sed -n 's/^Root dispersion *: *//p')"
  done
  if [ "${#bad[@]}" -gt 0 ]; then
    loud "HOST CHECK FAILED on ${#bad[@]} host(s). The cluster was not touched." "${bad[@]}" \
      "An instance that was stopped and started has lost its NVMe: replace it" \
      "(terraform apply -replace='aws_instance.host[\"<name>\"]'), then clusterctl reset." \
      "A local rehearsal has neither NVMe nor chronyd: pass -skip-disk-check there, and only there."
    exit 1
  fi
  echo "host checks passed"
}

BASE_GEN=()
if [ -n "$SEATS" ]; then BASE_GEN=(-seats "$SEATS"); fi
CONFIG_DIRTY=0

base_config() { ctl gen ${BASE_GEN[@]+"${BASE_GEN[@]}"} && ctl push; }

restore_config() { # put the settings and the layout back to the day's own
  if [ "$CONFIG_DIRTY" = 0 ]; then return 0; fi
  say "restoring the cluster's own settings and layout"
  if ! base_config; then
    loud "COULD NOT RESTORE THE SETTINGS" "Run by hand: $CLUSTERCTL -inventory $INVENTORY -dir $GEN gen ${BASE_GEN[*]} && ... push && ... reset"
    return 1
  fi
  CONFIG_DIRTY=0
  if [ "$FAILED" = 1 ]; then
    echo "The env files are the defaults again. The cluster was not reset, so the failed run's state is still there: run 'clusterctl reset' before the next step."
  else
    ctl reset
  fi
}
trap 'restore_config || true' EXIT

mkdir -p "$OUT"
printf '%s\n' smoke-bench smoke-chaos smoke-campaign campaign ramp fresh users-10k flash cross-shard faults \
  coord-700-load coord-700-faults pipeline-ab follower-reads shards single-node tick >"$OUT/.steps"

write_summary() {
  if [ -z "$PY" ]; then return 0; fi
  py summary "$OUT" >"$OUT/summary.md.tmp" && mv "$OUT/summary.md.tmp" "$OUT/summary.md"
}

check_runs() { # <dir> <what>: stop the day unless every run under dir passed
  local out rc=0
  if [ -z "$PY" ]; then return 0; fi
  out=$(py check "$1") || rc=$?
  if [ "$rc" = 3 ]; then
    local lines=() line
    while IFS= read -r line; do lines+=("$line"); done <<<"$out"
    stop_day "$2: an audit or a bookings verdict did not pass" "${lines[@]}"
  elif [ "$rc" != 0 ]; then
    stop_day "$2: its results could not be read (aws_day_summary.py check $1, exit $rc)" "$out"
  fi
  echo "$out"
}

fresh_dir() { # <dir>: a place for a run that starts over; what was there is kept aside
  if [ -e "$1" ]; then mv "$1" "$1.old-$(date +%Y%m%d-%H%M%S)"; fi
  mkdir -p "$(dirname "$1")"
}

# campaign_state <name>: RUNNING, FINISHED or DIED as campaign-status reports
# it, or UNKNOWN if the host could not be asked. The whole report is left in
# <out>/.campaign-status.
campaign_state() {
  local out
  if ! out=$(ctl campaign-status -name "$1" 2>&1); then
    printf '%s\n' "$out" >"$OUT/.campaign-status"
    echo UNKNOWN
    return 0
  fi
  printf '%s\n' "$out" >"$OUT/.campaign-status"
  out=$(printf '%s\n' "$out" | sed -n 's/^state: \([A-Z]*\).*/\1/p' | head -n 1)
  echo "${out:-UNKNOWN}"
}

runs_left() { # from the last report: runs asked for minus runs done (0 if not known)
  awk '/^runs: / { n = ($4 ~ /^[0-9]+$/) ? $4 - $2 : 0; print (n > 0 ? n : 0); exit }' "$OUT/.campaign-status" 2>/dev/null || echo 0
}

finish_time() { # <runs>: when that many campaign runs should be done
  local secs=$(($1 * SECONDS_PER_RUN)) at
  at=$(($(date +%s) + secs))
  printf '%s (about %s from now, at %s s a run)' \
    "$(date -d "@$at" '+%a %H:%M' 2>/dev/null || date -r "$at" '+%a %H:%M' 2>/dev/null || echo '?')" "$(hms "$secs")" "$SECONDS_PER_RUN"
}

guard_campaign() { # a detached campaign owns the cluster while it runs
  local state
  if [ "$LOCAL" = 1 ] || [ ! -f "$OUT/campaign/1/.started" ] || [ -f "$OUT/campaign/1/.done" ]; then return 0; fi
  state=$(campaign_state "$CAMPAIGN_NAME")
  if [ "$state" = RUNNING ] || [ "$state" = UNKNOWN ]; then
    sed -n '1,3p' "$OUT/.campaign-status" >&2
    loud "The detached campaign '$CAMPAIGN_NAME' is $state on the cluster: this step was not started." \
      "A benchmark now would wipe its data, and both would be worthless." \
      "Start the script again when campaign-status says FINISHED: it fetches and checks" \
      "the campaign first, and then goes on from here."
    exit 1
  fi
}

# check_campaign <dir> <what>: every run passed, every fault run has a real
# client-side failover, and the fetched directory is not nested.
check_campaign() {
  local out rc=0
  check_runs "$1" "$2"
  if [ -z "$PY" ]; then return 0; fi
  out=$(py campaign-check "$1") || rc=$?
  if [ "$rc" != 0 ]; then
    local lines=() line
    while IFS= read -r line; do lines+=("$line"); done <<<"$out"
    stop_day "$2: the results are not usable" "${lines[@]}"
  fi
  echo "$out"
}

# bench_step <step> <preset> [bench flags]: REPEATS runs of a preset, one
# clusterctl invocation per repeat, in <out>/<step>/<repeat>/.
bench_step() {
  local step=$1 preset=$2 rep dir rc
  shift 2
  for rep in $(seq 1 "$REPEATS"); do
    dir="$OUT/$step/$rep"
    if [ -f "$dir/.done" ]; then echo "$step, repeat $rep: results exist, skipped"; continue; fi
    fresh_dir "$dir"
    say "$step, repeat $rep of $REPEATS: bench -preset $preset $*"
    rc=0
    ctl bench -preset "$preset" -repeats 1 -seed $((SEED + rep)) -lead "$LEAD" -out "$dir" "$@" || rc=$?
    if [ "$rc" != 0 ] && [ ! -s "$dir/runs.jsonl" ]; then
      stop_day "$step, repeat $rep: clusterctl bench failed (exit $rc) before any run finished"
    fi
    check_runs "$dir" "$step, repeat $rep"
    touch "$dir/.done"
    write_summary
  done
}

# mix_step <step> <runs> [campaign flags]: REPEATS campaigns of <runs> chaos
# runs each. A campaign that was interrupted carries on where it stopped.
mix_step() {
  local step=$1 runs=$2 rep dir rc
  shift 2
  for rep in $(seq 1 "$REPEATS"); do
    dir="$OUT/$step/$rep"
    if [ -f "$dir/.done" ]; then echo "$step, repeat $rep: results exist, skipped"; continue; fi
    mkdir -p "$dir"
    say "$step, repeat $rep of $REPEATS: campaign -runs $runs $*"
    rc=0
    ctl campaign -runs "$runs" -seed $((SEED + 100 * rep)) -rate "$FAULT_RATE" -lead "$LEAD" -name "$step-$rep" -out "$dir" -stop-on-fail "$@" || rc=$?
    if [ "$rc" != 0 ] && [ ! -s "$dir/runs.jsonl" ]; then
      stop_day "$step, repeat $rep: clusterctl campaign failed (exit $rc) before any run finished"
    fi
    check_runs "$dir" "$step, repeat $rep"
    touch "$dir/.done"
    write_summary
  done
}

day_rate() { # the rate of the fixed-rate steps: -rate, or 80% of the ramp's result
  local max rate
  if [ -n "$RATE" ]; then echo "$RATE"; return 0; fi
  if [ -z "$PY" ] || ! max=$(py ramp-max "$OUT/ramp"); then
    echo "aws-day: no ramp result in $OUT/ramp to take the rate from; run the bench step, or pass -rate" >&2
    return 1
  fi
  rate=$((max * 8 / 10 / 10 * 10))
  if [ "$rate" -lt 50 ]; then rate=50; fi
  if [ "$QUICK_RATE_CAP" -gt 0 ] && [ "$rate" -gt "$QUICK_RATE_CAP" ]; then rate=$QUICK_RATE_CAP; fi
  echo "$rate"
}

# ---- the steps -------------------------------------------------------------

step_smoke() {
  if [ ! -f "$OUT/.setup-done" ]; then
    say "configuration: gen ${BASE_GEN[*]}, push, reset"
    base_config
    ctl reset
    touch "$OUT/.setup-done"
  fi
  say "status"
  ctl status
  bench_one smoke-bench fresh-at-rate -rate "$SMOKE_RATE" -duration "$SMOKE_DURATION"
  mix_one smoke-chaos 1 -faults kill-leader
  say "monitor up"
  ctl monitor up
  smoke_campaign
}

# smoke_campaign: three runs of the campaign, detached, waited for, fetched
# and checked. It is what proves detach, campaign-status and fetch before the
# long campaign is trusted to them.
smoke_campaign() {
  local dir="$OUT/smoke-campaign/1" name="$CAMPAIGN_NAME-smoke" state rc=0 waited=0
  local limit=$((SMOKE_CAMPAIGN_RUNS * SECONDS_PER_RUN * 4))
  if [ -f "$dir/.done" ]; then echo "smoke-campaign: results exist, skipped"; return 0; fi
  mkdir -p "$dir"
  if [ "$LOCAL" = 1 ]; then
    # No ssh on one machine, so it cannot be detached; the runs are the same.
    say "smoke-campaign: $SMOKE_CAMPAIGN_RUNS runs, attended (a local inventory cannot detach)"
    ctl campaign -runs "$SMOKE_CAMPAIGN_RUNS" -seed $((SEED + 7)) -rate "$FAULT_RATE" -lead "$LEAD" -name "$name" -out "$dir" || rc=$?
    if [ "$rc" != 0 ] && [ ! -s "$dir/runs.jsonl" ]; then stop_day "smoke-campaign: clusterctl campaign failed (exit $rc) before any run finished"; fi
  else
    if [ ! -f "$dir/.started" ]; then
      say "smoke-campaign: $SMOKE_CAMPAIGN_RUNS runs, detached on the first load generator host"
      local key=()
      if [ "$COPY_KEY" = 1 ]; then key=(-copy-key); fi
      ctl campaign -detach ${key[@]+"${key[@]}"} -name "$name" -runs "$SMOKE_CAMPAIGN_RUNS" -seed $((SEED + 7)) -rate "$FAULT_RATE"
      date >"$dir/.started"
      echo "it should be done at $(finish_time "$SMOKE_CAMPAIGN_RUNS")"
    fi
    while true; do
      state=$(campaign_state "$name")
      sed -n '1,3p' "$OUT/.campaign-status"
      case "$state" in
        FINISHED) break ;;
        RUNNING)
          if [ "$waited" -ge "$limit" ]; then
            stop_day "smoke-campaign: still RUNNING after $(hms "$waited"), four times what $SMOKE_CAMPAIGN_RUNS runs should take" \
              "Look at it: $CLUSTERCTL -inventory $INVENTORY -dir $GEN campaign-status -name $name"
          fi
          sleep "$SMOKE_WAIT"
          waited=$((waited + SMOKE_WAIT))
          ;;
        *)
          cat "$OUT/.campaign-status" >&2
          stop_day "smoke-campaign: campaign-status says $state before its $SMOKE_CAMPAIGN_RUNS runs were done" \
            "The full campaign was NOT started. The report is above and in $OUT/.campaign-status."
          ;;
      esac
    done
    say "smoke-campaign: finished; fetching"
    ctl fetch -name "$name" -to "$dir"
  fi
  check_campaign "$dir" "smoke-campaign"
  touch "$dir/.done"
  write_summary
}

# The smoke runs are one repeat each, whatever REPEATS is.
bench_one() { local r=$REPEATS; REPEATS=1; bench_step "$@"; REPEATS=$r; }
mix_one() { local r=$REPEATS; REPEATS=1; mix_step "$@"; REPEATS=$r; }

step_campaign() {
  local dir="$OUT/campaign/1" state left
  if [ -f "$dir/.done" ]; then echo "campaign: results exist, skipped"; return 0; fi
  if [ ! -f "$OUT/smoke-campaign/1/.done" ]; then
    stop_day "campaign: not started, because the smoke step's $SMOKE_CAMPAIGN_RUNS-run campaign has not passed" \
      "Run the smoke step first: scripts/aws-day.sh -only smoke"
  fi
  mkdir -p "$dir"
  if [ "$LOCAL" = 1 ]; then
    # No ssh on one machine, so it cannot be detached; the runs are the same.
    say "campaign: $CAMPAIGN_RUNS runs, attended (a local inventory cannot detach)"
    local rc=0
    ctl campaign -runs "$CAMPAIGN_RUNS" -seed "$SEED" -rate "$FAULT_RATE" -lead "$LEAD" -name "$CAMPAIGN_NAME" -out "$dir" || rc=$?
    if [ "$rc" != 0 ] && [ ! -s "$dir/runs.jsonl" ]; then stop_day "campaign: clusterctl campaign failed (exit $rc) before any run finished"; fi
    check_campaign "$dir" "campaign"
    touch "$dir/.done"
    return 0
  fi
  if [ ! -f "$dir/.started" ]; then
    say "campaign: $CAMPAIGN_RUNS runs, detached on the first load generator host"
    local key=()
    if [ "$COPY_KEY" = 1 ]; then key=(-copy-key); fi
    ctl campaign -detach ${key[@]+"${key[@]}"} -name "$CAMPAIGN_NAME" -runs "$CAMPAIGN_RUNS" -seed "$SEED" -rate "$FAULT_RATE"
    echo "$CAMPAIGN_RUNS" >"$dir/.started"
    echo "Started $(date '+%a %H:%M'). It should be done at $(finish_time "$CAMPAIGN_RUNS")."
    echo "Check it:  $CLUSTERCTL -inventory $INVENTORY -dir $GEN campaign-status -name $CAMPAIGN_NAME"
  fi
  state=$(campaign_state "$CAMPAIGN_NAME")
  sed -n '1,3p' "$OUT/.campaign-status"
  case "$state" in
    FINISHED)
      say "campaign: finished; fetching"
      ctl fetch -name "$CAMPAIGN_NAME" -to "$dir"
      check_campaign "$dir" "campaign"
      touch "$dir/.done"
      ;;
    RUNNING)
      left=$(runs_left)
      loud "The campaign is RUNNING on the cluster; $left run(s) to go, done at about $(finish_time "$left")." \
        "Nothing else runs until it has finished, and the cluster must stay up." \
        "Then start this script again: it fetches and checks the campaign and goes on with step c."
      CAMPAIGN_PENDING=1
      ;;
    *)
      cat "$OUT/.campaign-status" >&2
      ctl fetch -name "$CAMPAIGN_NAME" -to "$dir" || true
      stop_day "campaign: campaign-status says $state: its process is gone and runs are missing" \
        "What it recorded is in $dir. To carry on where it stopped (same name and seed):" \
        "  $CLUSTERCTL -inventory $INVENTORY -dir $GEN campaign -detach -name $CAMPAIGN_NAME -runs $(cat "$dir/.started") -seed $SEED -rate $FAULT_RATE" \
        "and start this script again when campaign-status says FINISHED."
      ;;
  esac
}

step_bench() {
  local rate
  bench_step ramp ramp
  rate=$(day_rate)
  echo "fixed-rate steps run at $rate orders/s (80% of the ramp's result unless -rate was given)"
  bench_step fresh fresh-at-rate -rate "$rate" -duration "$DURATION"
  bench_step users-10k users-10k -duration "$DURATION"
  bench_step flash flash -rate "$rate" -duration "$DURATION"
  bench_step cross-shard cross-shard -rate "$rate" -duration "$DURATION"
}

step_faults() { mix_step faults "$MIX_RUNS"; }

step_coord_timeout() {
  local rate
  rate=$(day_rate)
  CONFIG_DIRTY=1
  say "coord-timeout: ROUTER_COORD_ATTEMPT_MS=700"
  ctl gen ${BASE_GEN[@]+"${BASE_GEN[@]}"} -set ROUTER_COORD_ATTEMPT_MS=700
  ctl push
  ctl reset
  bench_one coord-700-load cross-shard -rate "$rate" -duration "$DURATION"
  if [ -n "$PY" ]; then
    py coord "$OUT/coord-700-load" | tee "$OUT/coord-700-load/attempt-timeout.md"
  fi
  # The mix has the two runs this is about: pause and partition of the
  # coordinator's leader. clusterctl has no way to ask for them alone.
  mix_one coord-700-faults "$MIX_RUNS"
  restore_config
}

step_ab() {
  local rate reads
  rate=$(day_rate)
  reads=$rate
  if [ "$reads" -gt "$READS_RATE_CAP" ]; then reads=$READS_RATE_CAP; fi
  CONFIG_DIRTY=1
  bench_step pipeline-ab pipeline-ab -rate "$rate" -duration "$DURATION"
  if [ "$reads" != "$rate" ]; then
    echo "follower-reads runs at $reads orders/s, not $rate: every load generator adds as many browses, each one a whole section, and the history of all of them has to be checked (READS_RATE_CAP)"
  fi
  bench_step follower-reads follower-reads -rate "$reads" -duration "$DURATION"
  restore_config
}

step_scaling() {
  local rate
  rate=$(day_rate)
  CONFIG_DIRTY=1
  bench_step shards shards -rate "$rate" -duration "$DURATION"
  bench_step single-node single-node -rate "$rate" -duration "$DURATION"
  restore_config
}

step_tick() {
  if [ "$OPTIONAL" = 0 ] && [ "$ONLY" != tick ]; then echo "tick: optional, skipped (pass -optional)"; return 0; fi
  CONFIG_DIRTY=1
  bench_step tick tick -rate "$FAULT_RATE" -duration "$DURATION"
  restore_config
}

# ---- the day ---------------------------------------------------------------

if [ ! -x "$CLUSTERCTL" ]; then
  say "building $CLUSTERCTL"
  goos=linux
  case "$(uname -s)" in MINGW* | MSYS* | CYGWIN*) goos=windows ;; Darwin) goos=darwin ;; esac
  goarch=amd64
  case "$(uname -m)" in arm64 | aarch64) goarch=arm64 ;; esac
  MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W 2>/dev/null || pwd):/src" -w /src -e CGO_ENABLED=0 -e GOOS=$goos -e GOARCH=$goarch \
    golang:1.24 go build -o "$CLUSTERCTL" ./cmd/clusterctl
fi
if [ -z "$PY" ]; then
  loud "No python3 on this machine: the runs still stop on a failed audit (clusterctl's exit code)," \
    "but there will be no summary.md and the rate must be given with -rate."
fi

echo "inventory $INVENTORY, results in $OUT, $REPEATS repeat(s) of $DURATION, seed $SEED; steps: ${STEPS[*]}"
host_checks
CAMPAIGN_PENDING=0
# A start after the campaign was detached begins with how it is doing. While
# it runs, that is all: nothing on the cluster is touched.
if [ "$LOCAL" = 0 ] && [ -f "$OUT/campaign/1/.started" ] && [ ! -f "$OUT/campaign/1/.done" ]; then
  say "the detached campaign '$CAMPAIGN_NAME'"
  first=$(campaign_state "$CAMPAIGN_NAME")
  sed -n '1,3p' "$OUT/.campaign-status"
  if [ "$first" = RUNNING ]; then
    left=$(runs_left)
    loud "The campaign is still RUNNING; $left run(s) to go, done at about $(finish_time "$left")." \
      "Nothing was touched. Start this script again when it has finished." \
      "DO NOT destroy or stop the cluster meanwhile."
    exit 0
  fi
fi
day_start=$SECONDS
skipping=0
if [ -n "$FROM" ]; then skipping=1; fi
for step in "${STEPS[@]}"; do
  if [ -n "$ONLY" ] && [ "$step" != "$ONLY" ]; then continue; fi
  if [ "$skipping" = 1 ]; then
    if [ "$step" != "$FROM" ]; then continue; fi
    skipping=0
  fi
  if [ -n "$FROM" ]; then
    # -from: this step and the later ones start over; their results are kept aside.
    case "$step" in
      smoke) redo="smoke-bench smoke-chaos" ;; # its campaign is resumed, like the long one
      campaign) redo="" ;; # a campaign is resumed, never started over
      bench) redo="ramp fresh users-10k flash cross-shard" ;;
      faults) redo="faults" ;;
      coord-timeout) redo="coord-700-load coord-700-faults" ;;
      ab) redo="pipeline-ab follower-reads" ;;
      scaling) redo="shards single-node" ;;
      *) redo="tick" ;;
    esac
    for d in $redo; do
      if [ -e "$OUT/$d" ]; then mv "$OUT/$d" "$OUT/$d.old-$(date +%Y%m%d-%H%M%S)"; fi
    done
  fi
  printf '\n######## step %s ########\n' "$step"
  step_start=$SECONDS
  if [ "$step" != campaign ]; then guard_campaign; fi
  case "$step" in
    smoke) step_smoke ;;
    campaign) step_campaign ;;
    bench) step_bench ;;
    faults) step_faults ;;
    coord-timeout) step_coord_timeout ;;
    ab) step_ab ;;
    scaling) step_scaling ;;
    tick) step_tick ;;
  esac
  took=$((SECONDS - step_start))
  echo "$step $took $COST_PER_HOUR" >>"$OUT/.times"
  total=$(awk '{ s += $2 } END { print s + 0 }' "$OUT/.times")
  write_summary
  printf '\n-- step %s took %s; the day so far %s (this session %s); about $%s at $%s an hour\n' \
    "$step" "$(hms "$took")" "$(hms "$total")" "$(hms $((SECONDS - day_start)))" "$(cost "$total")" "$COST_PER_HOUR"
  if [ "$CAMPAIGN_PENDING" = 1 ]; then break; fi # the cluster is the campaign's until it ends
done

write_summary
if [ -f "$OUT/summary.md" ]; then
  echo
  cat "$OUT/summary.md"
  echo
  echo "summary: $OUT/summary.md"
fi
if [ "$CAMPAIGN_PENDING" = 1 ]; then
  loud "The detached campaign is running: DO NOT destroy or stop the cluster." \
    "It costs about \$$COST_PER_HOUR an hour meanwhile. When it has finished:" \
    "  scripts/aws-day.sh    (the same arguments; fetches and checks it, then steps c to g)"
elif [ -n "$ONLY" ]; then
  echo "step $ONLY done; the other steps were not asked for (-only)."
else
  loud "Done. The cluster costs about \$$COST_PER_HOUR an hour while it is up:" \
    "  cd deploy/aws/terraform && terraform destroy" \
    "Copy $OUT somewhere safe first; the instances keep nothing."
fi
