#!/usr/bin/env bash
# The measurement day: every experiment we want from the AWS cluster, in
# order of importance, using only clusterctl commands and presets. Stop it
# anywhere (Ctrl-C) and start it again: steps whose results exist are skipped.
#
#   scripts/aws-day.sh                                   # the whole day, against deploy/aws/inventory.yaml
#   scripts/aws-day.sh -campaign-last                    # benchmarks first, the long campaign overnight
#   scripts/aws-day.sh -from faults                      # do "faults" and everything after it again
#   scripts/aws-day.sh -only smoke                       # one step
#   scripts/aws-day.sh -quick -inventory deploy/aws/inventory.local.yaml -dir results/local/gen -out results/aws-quick
#
# Steps, most important first:
#
#   a  smoke          configure and reset; status; a short load; one leader kill; monitor up
#   b  campaign       500 chaos runs, detached on loadgen-1; waits for them, then fetches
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
# The campaign and the other steps cannot share the cluster: a campaign kills
# nodes and wipes the data every few runs. So step b waits until the campaign
# is done (about 14 hours for 500 runs) before step c starts; Ctrl-C while it
# waits leaves the campaign running, and the next start waits again. With
# -campaign-last the campaign is started after everything else and the script
# returns at once; run the script again later to fetch and check it.
#
# Results: <out>/<step>/<repeat>/ (clusterctl's own files: runs.jsonl,
# summary.md and one directory per run), <out>/summary.md across all steps,
# rewritten after every step. Everything is on this machine as soon as a step
# ends: clusterctl fetches each run's files from the load generators itself,
# and the detached campaign is fetched when it finishes.
#
# A run that fails its audit or its bookings verdict stops the day at once.
# Settings a step changes are put back when it ends, also when it fails.
#
# Needs: bash, Docker (to build clusterctl when bin/clusterctl is missing),
# python3 for the summary. docs/aws.md, "Measurement day", has the times.
set -euo pipefail

cd "$(dirname "$0")/.."

INVENTORY=deploy/aws/inventory.yaml
GEN=deploy/aws/gen
OUT=results/aws
QUICK=0
FROM=""
ONLY=""
OPTIONAL=0
CAMPAIGN_LAST=0
COPY_KEY=0
RATE=""                              # fixed-rate steps; default: 80% of the ramp's result
SEATS=${SEATS:-}                     # dataset size; default 1,000,000 (69,200 with -quick)
SEED=${SEED:-20261130}
COST_PER_HOUR=${COST_PER_HOUR:-2.30}
READS_RATE_CAP=${READS_RATE_CAP:-500}
CAMPAIGN_NAME=${CAMPAIGN_NAME:-day}
WAIT_EVERY=${WAIT_EVERY:-300}        # seconds between looks at the detached campaign

usage() { sed -n '2,45p' "$0" | sed 's/^# \{0,1\}//'; }

while [ $# -gt 0 ]; do
  case "$1" in
    -inventory) INVENTORY=$2; shift 2 ;;
    -dir) GEN=$2; shift 2 ;;
    -out) OUT=$2; shift 2 ;;
    -quick) QUICK=1; shift ;;
    -from) FROM=$2; shift 2 ;;
    -only) ONLY=$2; shift 2 ;;
    -optional) OPTIONAL=1; shift ;;
    -campaign-last) CAMPAIGN_LAST=1; shift ;;
    -copy-key) COPY_KEY=1; shift ;;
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
  REPEATS=1; DURATION=10s; SMOKE_DURATION=10s; CAMPAIGN_RUNS=3; MIX_RUNS=9; QUICK_RATE_CAP=300
else
  REPEATS=3; DURATION=60s; SMOKE_DURATION=30s; CAMPAIGN_RUNS=500; MIX_RUNS=9; QUICK_RATE_CAP=0
  SEATS=${SEATS:-1000000}
fi
SMOKE_RATE=300
FAULT_RATE=300

LOCAL=0
if grep -qE '^executor:[[:space:]]*local' "$INVENTORY" 2>/dev/null; then
  LOCAL=1 # one machine: no ssh, so nothing can be detached; the campaign runs attended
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
if [ "$CAMPAIGN_LAST" = 1 ]; then STEPS=(smoke bench faults coord-timeout ab scaling tick campaign); fi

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
printf '%s\n' smoke-bench smoke-chaos campaign ramp fresh users-10k flash cross-shard faults \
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

guard_campaign() { # the detached campaign owns the cluster while it runs
  if [ "$LOCAL" = 1 ] || [ ! -f "$OUT/campaign/1/.started" ] || [ -f "$OUT/campaign/1/.done" ]; then return 0; fi
  if ctl campaign-status -name "$CAMPAIGN_NAME" 2>/dev/null | grep -q 'state: RUNNING'; then
    loud "The detached campaign '$CAMPAIGN_NAME' is still running on the cluster." \
      "A benchmark now would wipe its data and both would be worthless." \
      "Wait for it (scripts/aws-day.sh -only campaign) and start this step again."
    exit 1
  fi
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
}

# The smoke runs are one repeat each, whatever REPEATS is.
bench_one() { local r=$REPEATS; REPEATS=1; bench_step "$@"; REPEATS=$r; }
mix_one() { local r=$REPEATS; REPEATS=1; mix_step "$@"; REPEATS=$r; }

step_campaign() {
  local dir="$OUT/campaign/1" status
  if [ -f "$dir/.done" ]; then echo "campaign: results exist, skipped"; return 0; fi
  mkdir -p "$dir"
  if [ "$LOCAL" = 1 ]; then
    # No ssh on one machine, so it cannot be detached; the runs are the same.
    say "campaign: $CAMPAIGN_RUNS runs, attended (a local inventory cannot detach)"
    local rc=0
    ctl campaign -runs "$CAMPAIGN_RUNS" -seed "$SEED" -rate "$FAULT_RATE" -lead "$LEAD" -name "$CAMPAIGN_NAME" -out "$dir" || rc=$?
    if [ "$rc" != 0 ] && [ ! -s "$dir/runs.jsonl" ]; then stop_day "campaign: clusterctl campaign failed (exit $rc) before any run finished"; fi
    check_runs "$dir" "campaign"
    touch "$dir/.done"
    return 0
  fi
  if [ ! -f "$dir/.started" ]; then
    say "campaign: $CAMPAIGN_RUNS runs, detached on the first load generator host"
    local key=()
    if [ "$COPY_KEY" = 1 ]; then key=(-copy-key); fi
    ctl campaign -detach ${key[@]+"${key[@]}"} -name "$CAMPAIGN_NAME" -runs "$CAMPAIGN_RUNS" -seed "$SEED" -rate "$FAULT_RATE"
    date >"$dir/.started"
    echo "Check it:  $CLUSTERCTL -inventory $INVENTORY -dir $GEN campaign-status -name $CAMPAIGN_NAME"
    echo "Fetch it:  $CLUSTERCTL -inventory $INVENTORY -dir $GEN fetch -name $CAMPAIGN_NAME -to $dir"
  fi
  while true; do
    status=$(ctl campaign-status -name "$CAMPAIGN_NAME" 2>&1) || true
    if ! printf '%s\n' "$status" | grep -q 'state: RUNNING'; then break; fi
    printf '%s\n' "$status" | sed -n '1,12p'
    if [ "$CAMPAIGN_LAST" = 1 ]; then
      loud "The campaign is running on the cluster and will be for hours." \
        "DO NOT destroy the cluster yet. When campaign-status says it is not running," \
        "run scripts/aws-day.sh -campaign-last again: it fetches and checks the results."
      CAMPAIGN_PENDING=1
      return 0
    fi
    echo "campaign still running; the cluster is its own until it ends. Looking again in ${WAIT_EVERY}s (Ctrl-C leaves it running)."
    sleep "$WAIT_EVERY"
  done
  say "campaign: finished; fetching"
  ctl fetch -name "$CAMPAIGN_NAME" -to "$dir"
  check_runs "$dir" "campaign"
  touch "$dir/.done"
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
CAMPAIGN_PENDING=0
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
      smoke) redo="smoke-bench smoke-chaos" ;;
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
done

write_summary
if [ -f "$OUT/summary.md" ]; then
  echo
  cat "$OUT/summary.md"
  echo
  echo "summary: $OUT/summary.md"
fi
if [ "$CAMPAIGN_PENDING" = 1 ]; then
  loud "The detached campaign is still running: DO NOT destroy the cluster yet." \
    "Later: scripts/aws-day.sh -campaign-last   (fetches and checks it)"
else
  loud "Done. The cluster costs about \$$COST_PER_HOUR an hour while it is up:" \
    "  cd deploy/aws/terraform && terraform destroy" \
    "Copy $OUT somewhere safe first; the instances keep nothing."
fi
