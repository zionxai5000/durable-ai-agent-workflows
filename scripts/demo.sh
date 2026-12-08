#!/usr/bin/env bash
# Scripted 5-minute demo. Assumes a Temporal dev server is already running:
#   temporal server start-dev --ui-port 8233
# Usage:  ./scripts/demo.sh            (interactive: pauses between scenes)
#         AUTO=1 ./scripts/demo.sh     (no pauses)
set -uo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python}"
[ -x .venv/bin/python ] && PY=.venv/bin/python
export PATH="$PWD/.tools/bin:$PATH"
export DEMO_STATE_DIR="${DEMO_STATE_DIR:-.demo-state}"
WF_ID="agent-$(date +%H%M%S)"
WORKER_LOG=".demo-state/worker.log"
mkdir -p "$DEMO_STATE_DIR"

say()  { printf '\n\033[1;36m== %s\033[0m\n' "$*"; }
note() { printf '   %s\n' "$*"; }
pause(){ [ "${AUTO:-0}" = "1" ] || { printf '\n   [Enter] '; read -r _; }; }
start_worker() {
  # Run in its own session so bash doesn't print "Killed" when we kill -9 it.
  setsid $PY -m durable_agent.worker >> "$WORKER_LOG" 2>&1 < /dev/null &
  WORKER_PID=$!
  disown "$WORKER_PID" 2>/dev/null
  sleep 3
}
kill_worker()  { kill -9 "$WORKER_PID" 2>/dev/null; wait "$WORKER_PID" 2>/dev/null; }
worker_alive() {
  # kill -0 succeeds on a zombie too; check the process state instead.
  local st
  st=$(ps -o stat= -p "$WORKER_PID" 2>/dev/null | tr -d ' ')
  [ -n "$st" ] && [ "${st:0:1}" != "Z" ]
}
cli() { $PY -m durable_agent.cli "$@"; }

# Clean slate: stop stray workers from earlier runs, close any workflow still
# open on the task queue, and clear the simulated downstream ledger.
pkill -9 -f "durable_agent.worker" 2>/dev/null
if command -v temporal >/dev/null; then
  temporal workflow terminate --query 'TaskQueue="durable-agent-tq" AND ExecutionStatus="Running"' \
    --reason "demo reset" --yes >/dev/null 2>&1
fi
rm -f "$DEMO_STATE_DIR"/* 2>/dev/null

wait_for_stage() {
  for _ in $(seq 1 60); do
    if cli status --id "$WF_ID" 2>/dev/null | rg -q "\"stage\": \"$1\""; then return 0; fi
    sleep 1
  done
  echo "   timed out waiting for stage $1"; return 1
}

say "Scene 1: start a worker and an AI-agent workflow ($WF_ID)"
note "The agent gathers context, asks the (mock) LLM for a plan, then waits for a human."
start_worker
cli start --id "$WF_ID" --task "checkout service 5xx spike" --crash \
  --approval-timeout 3600 --escalation-timeout 86400
wait_for_stage awaiting_approval
cli status --id "$WF_ID"
note "gather_context failed once on purpose; Temporal retried it. Attempts:"
tr '\n' ' ' < "$DEMO_STATE_DIR/attempts-gather_context.log" 2>/dev/null; echo
pause

say "Scene 2: kill the worker while the workflow waits for human approval"
kill_worker
note "Worker is dead. The workflow is NOT lost: its Event History is stored by the Temporal Service."
cli events --id "$WF_ID" | rg "EXECUTION_STARTED|ACTIVITY|TIMER"
note "(A Query needs a live worker to answer it; the stored history does not.)"
pause

say "Scene 3: restart the worker and approve via a Signal"
start_worker
cli status --id "$WF_ID"
cli approve --id "$WF_ID" --approver "alex" --note "looks right"
sleep 4
note "The approval let the execute Activity run. It recorded the change downstream,"
note "then the worker was killed ON PURPOSE before it could report completion."
if worker_alive; then note "worker still alive (unexpected)"; else note "worker process died (simulated crash)."; fi
pause

say "Scene 4: restart the worker; Temporal retries the Activity; idempotency prevents a duplicate"
start_worker
note "Waiting for the Activity start-to-close timeout (10s) and the retry..."
timeout 60 $PY -m durable_agent.cli result --id "$WF_ID" | python3 -c '
import json,sys
r=json.load(sys.stdin)
print("  outcome:            ", r["outcome"])
print("  downstream ref:     ", r["receipt"]["downstream_reference"])
print("  idempotency key:    ", r["receipt"]["idempotency_key"])
print("  execute attempts:   ", r["receipt"]["attempts"])
print("  deduplicated retry: ", r["receipt"]["deduplicated"])
'
say "Event History: the Activity that was interrupted is retried (attempt=2)"
cli events --id "$WF_ID" | rg "ACTIVITY|SIGNAL|TIMER|EXECUTION_"
say "Downstream ledger (one entry = the change was applied exactly once)"
cli ledger
kill_worker
