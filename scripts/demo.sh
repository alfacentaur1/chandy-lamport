#!/usr/bin/env bash
# Short presentation scenarios (scripts/demo/NN_*.sh), each at most about
# 60 s and one thing, on one running system of five nodes.
#
#   scripts/demo.sh            list the scenarios with what they show and their time
#   scripts/demo.sh 08         run scenario 08 (also 8, 13a, 00, 99)
#   scripts/demo.sh all        run 00, then every scenario in order, then a table
#
# Start with 00 (starts the system), repair with 99. Environment: see
# scripts/demo/lib_demo.sh (DEMO_IDS, DEMO_TOPOLOGY, STEP_INTERVAL, LOG_DIR).
set -uo pipefail
dir=$(cd "$(dirname "$0")/demo" && pwd)

# meta FILE KEY prints the "# KEY: value" line of a scenario.
meta() { sed -n "s/^# $2: //p" "$1" | head -n 1; }

list() {
  local f n
  printf '%-4s %-8s %s\n' "No." "time" "what it shows"
  for f in "$dir"/[0-9]*.sh; do
    n=$(basename "$f" .sh)
    printf '%-4s %-8s %s\n' "${n%%_*}" "$(meta "$f" TIME)" "$(meta "$f" DEMO)"
  done
  printf '\nscripts/demo.sh <No.> runs one, scripts/demo.sh all runs them all.\n'
}

# find_script NO prints the scenario file of number NO (8 = 08).
find_script() {
  local no=$1
  [[ $no =~ ^[0-9]$ ]] && no=0$no
  compgen -G "$dir/${no}_*.sh" | head -n 1
}

case ${1:-} in
  "" | -h | --help) list ;;
  all)
    results=()
    for f in "$dir"/[0-9]*.sh; do
      n=$(basename "$f" .sh)
      [ "${n%%_*}" = 99 ] && continue
      start=$SECONDS
      # 00 on a fresh system: the graph of DEMO_TOPOLOGY again (an earlier
      # join or repair changes the edges, and 07 needs its triangle)
      if [ "${n%%_*}" = 00 ]; then args=(--hard); f=$dir/99_reset.sh; else args=(); fi
      if "$f" "${args[@]}"; then r=PASS; else r=FAIL; fi
      results+=("$(printf '%-18s %-5s %4ss' "$n" "$r" $((SECONDS - start)))")
      [ $r = PASS ] || "$dir/99_reset.sh" >/dev/null 2>&1
    done
    printf '\n%-18s %-5s %5s\n' scenario result time
    printf '%s\n' "${results[@]}"
    ;;
  *)
    f=$(find_script "$1")
    [ -n "$f" ] || { echo "no scenario $1" >&2; list >&2; exit 2; }
    exec "$f"
    ;;
esac
