#!/usr/bin/env bash
# Stops the presentation system on the three Multipass VMs.
#
#   scripts/vm/down.sh           nodes and collector stopped, VMs stopped
#                                (brokers and their data stay; up.sh again)
#   scripts/vm/down.sh --nodes   only the nodes and the collector
#   scripts/vm/down.sh --delete  VMs deleted for good (multipass delete --purge)
set -euo pipefail
cd "$(dirname "$0")/../.."
[ -f .vm/demo.env ] || { echo "no .vm/demo.env: nothing set up (scripts/vm/up.sh)" >&2; exit 1; }
# shellcheck disable=SC1091
. .vm/demo.env

for p in $DEMO_VMS; do
  vm=${p%%=*} ip=${p#*=}
  if multipass info "$vm" 2>/dev/null | grep -c '^State: *Running' >/dev/null; then
    $SSH -o BatchMode=yes -o ConnectTimeout=5 "$SSH_USER@$ip" "pkill -f 'bin/(node|collector) ' || true" || true
    echo "$vm: nodes stopped"
  fi
done
[ "${1:-}" = --nodes ] && exit 0

for p in $DEMO_VMS; do
  vm=${p%%=*}
  if [ "${1:-}" = --delete ]; then
    multipass delete --purge "$vm" && echo "$vm deleted"
  else
    multipass stop "$vm" && echo "$vm stopped"
  fi
done
[ "${1:-}" = --delete ] && rm -f .vm/demo.env .vm/env.* .vm/known_hosts deploy/topology.json
exit 0
