#!/usr/bin/env bash
set -euo pipefail

# Regenerates the ITF trace corpus that `crates/fleet-engine/tests/spec_trace_replay.rs` replays
# against the real engine. Each trace is a random run of `sandbox_lifecycle_fixed.qnt` (both
# fixes on), recorded with `--mbt` so every state names the action taken and its nondeterministic
# picks. Only the variables the replay needs are kept, under their short names.
#
# Random runs rarely hit the races the fixes are for, so the script samples a large pool and
# keeps, besides some plain runs, runs in which (judged on the spec's own state):
#   - reconcile: the reconciler read a transitional row whose VM is running, finds it stale, and
#     loses its versioned write; it must not stop that VM (F4, ADR 0013);
#   - aba: a versioned write loses although the row is back in the state the writer expects, so
#     only the version tells them apart (ADR 0013);
#   - sweep: a VM that no row records and no request owns is stopped by a directory sweep
#     (ADR 0014).
#
# Usage: specs/traces/generate.sh [pool] [steps] [seed] [out_dir] [per_kind]
#   Defaults: at most 9000 runs of 100 steps from seed 0x5eed, keeping up to 5 runs of each kind
#   (reconcile, aba, sweep, plain) in specs/traces. Sampling stops once every kind is full.
# Requires quint (0.34+) and jq. Works with bash 3.2.

SPECS_DIR="$(cd "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
POOL="${1:-9000}"
STEPS="${2:-100}"
SEED="${3:-0x5eed}"
OUT_DIR="${4:-${SPECS_DIR}/traces}"
PER_KIND="${5:-5}"
MODULE="sandboxLifecycleFixed"
PREFIX="${MODULE}::sandboxLifecycle::"
KINDS=(reconcile aba sweep plain)
KEPT=(0 0 0 0)

command -v quint >/dev/null 2>&1 || { echo "ERROR: quint is not installed" >&2; exit 1; }
command -v jq >/dev/null 2>&1 || { echo "ERROR: jq is not installed" >&2; exit 1; }

# Prints "<file> <kind index>" for each raw quint trace (indexes into KINDS).
# shellcheck disable=SC2016 # a jq program: $names are jq variables
CLASSIFY='
  def short: with_entries(.key |= ltrimstr($prefix));
  def int: .["#bigint"] | tonumber;
  def get($m; $k): first($m["#map"][] | select(.[0] == $k) | .[1]);
  def pick($s; $n): $s["mbt::nondetPicks"][$n] | if .tag == "Some" then .value else null end;
  def expected($act; $task):
    {createPrepare: "Creating", createCommit: "Starting", startCommit: "Starting",
     stopCommit: "Stopping", snapEnd: "Snapshotting"}[$act]
    // (if $act == "reconcileAct" then $task.seen.tag else null end);
  (.states | map(short)) as $states
  | [range(1; $states | length) as $i
      | $states[$i - 1] as $b | $states[$i] as $a
      | $a["mbt::actionTaken"] as $act
      | (pick($a; "t") // {"#bigint": "0"} | int) as $t
      | get($b.tasks; {"#bigint": ($t | tostring)}) as $task
      | ($task != null and $task.kind.tag != "Idle") as $busy
      | ($b.alive["#set"] | map(int)) as $alive
      | (if $busy then get($b.rows; $task.sid) else null end) as $row
      | {
          reconcile: ($busy and $act == "reconcileAct" and (pick($a; "roll") | int) == 0
                and ($task.seen.tag | IN("Creating", "Starting", "Stopping", "Snapshotting"))
                and ($task.vm | int) != 0 and ($alive | index($task.vm | int)) != null
                and $row.present and ($row.gen | int) != ($task.gen | int)),
          aba: ($busy and expected($act; $task) != null
                and $row.present and $row.state.tag == expected($act; $task)
                and ($row.gen | int) != ($task.gen | int)),
          sweep: ($act != "vmCrash"
                and ([$b.rows["#map"][] | .[1].vm | int]) as $recorded
                | $alive - ($a.alive["#set"] | map(int))
                | map(select(. as $v | ($recorded | index($v)) == null
                                       and (($busy | not) or ($task.vm | int) != $v)))
                | length > 0)
        }]
  | (if any(.reconcile) then 0 elif any(.aba) then 1 elif any(.sweep) then 2 else 3 end)
  | "\(input_filename) \(.)"'

# shellcheck disable=SC2016 # a jq program
COMPACT='
  def short: with_entries(.key |= ltrimstr($prefix));
  {
    "#meta": (.["#meta"] | del(.description, .timestamp)
              | .source = "specs/sandbox_lifecycle_fixed.qnt"),
    vars: ["mbt::actionTaken", "mbt::nondetPicks", "rows", "disk", "alive", "nextVm", "tasks"],
    states: [.states[] | short
      | {"mbt::actionTaken", "mbt::nondetPicks", rows, disk, alive, nextVm, tasks}]
  }'

full() {
  local count
  for count in "${KEPT[@]}"; do
    [[ "${count}" -ge "${PER_KIND}" ]] || return 1
  done
}

mkdir -p "${OUT_DIR}"
raw_dir="$(mktemp -d)"
trap 'rm -rf "${raw_dir}"' EXIT
rm -f "${OUT_DIR}"/*.itf.json

# quint keeps every sampled run in memory, so the pool is sampled in batches, each with its own
# seed derived from SEED.
BATCH=500
sampled=0
batch=0
while [[ "${sampled}" -lt "${POOL}" ]] && ! full; do
  size=$((POOL - sampled < BATCH ? POOL - sampled : BATCH))
  rm -f "${raw_dir}"/*.json
  quint run "${SPECS_DIR}/sandbox_lifecycle_fixed.qnt" \
    --main="${MODULE}" \
    --mbt \
    --max-samples="${size}" \
    --max-steps="${STEPS}" \
    --n-traces="${size}" \
    --seed="$((SEED + batch))" \
    --out-itf="${raw_dir}/raw_${batch}_{seq}.itf.json" >/dev/null
  sampled=$((sampled + size))
  batch=$((batch + 1))

  while read -r raw kind; do
    [[ "${KEPT[kind]}" -lt "${PER_KIND}" ]] || continue
    KEPT[kind]=$((KEPT[kind] + 1))
    out="${OUT_DIR}/$(printf '%s_%02d.itf.json' "${KINDS[kind]}" "${KEPT[kind]}")"
    jq -c --arg prefix "${PREFIX}" "${COMPACT}" "${raw}" > "${out}"
  done < <(jq -r --arg prefix "${PREFIX}" "${CLASSIFY}" "${raw_dir}"/raw_*.itf.json)
done

summary=""
for i in "${!KINDS[@]}"; do summary+="${KEPT[i]} ${KINDS[i]}, "; done
echo "kept ${summary%, } (of ${sampled} runs sampled) in ${OUT_DIR}"
