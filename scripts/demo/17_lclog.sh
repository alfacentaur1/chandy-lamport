#!/usr/bin/env bash
# DEMO: all logs merged in Lamport order, the clock condition lc(RECV) > lc(SEND) checked; the log viewer
# FAQ: How are the Lamport clocks used, how are the logs of all nodes put together?
# TIME: ~5 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "17 Lamport order and the log viewer" "How are the Lamport clocks used, how are the logs put together?"
say "go run ./cmd/lclog -check $LOG_DIR/*.log"
out=$(go run ./cmd/lclog -check "$LOG_DIR"/*.log 2>&1 || true)
info "$out" | tail -n 3
checked=$(grep -o '^[0-9]* messages checked' <<<"$out" | cut -d' ' -f1)
viol=$(grep -o '[0-9]* violations' <<<"$out" | cut -d' ' -f1)
miss=$(grep -o '[0-9]* RECV without' <<<"$out" | cut -d' ' -f1)
check "$checked messages, lc(RECV) > lc(SEND) for every one" test "${viol:-1}" -eq 0
check "every RECV paired with its SEND" test "${miss:-1}" -eq 0
say "the first lines of the merged history"
go run ./cmd/lclog -match 'msg=(COMPUTE_START|LEADER_ELECTED|SNAPSHOT_START|TERMINATION_DETECTED)' "$LOG_DIR"/*.log 2>/dev/null | head -n 6 | sed 's/^/   /' || true # head closes the pipe early
url="https://localhost:${VIEWER_PORT:-8443}/?load"
if curl -sk -o /dev/null "https://localhost:${VIEWER_PORT:-8443}/"; then
  info "log viewer: $url"
else
  info "log viewer: docker compose --profile viewer up -d viewer, then $url"
fi
